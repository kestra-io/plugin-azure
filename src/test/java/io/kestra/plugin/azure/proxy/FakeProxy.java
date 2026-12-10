package io.kestra.plugin.azure.proxy;

import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Behaves like Squid: answers 407 (keeping the connection open) until it receives the expected Basic Proxy-Authorization, which CONNECT requires too.
 * An authenticated CONNECT to port 80 opens a tunnel to a plain-http service; port 443 ends the tunnel since TLS is not served. Other requests get a plain-text `hello`.
 */
public final class FakeProxy implements Closeable {
    public static final String USER = "proxy-user";
    public static final String PASSWORD = "proxy-pass";

    private final ServerSocket server;
    private final String expectedHeader;
    public final List<String> allRequests = new CopyOnWriteArrayList<>();
    public final List<String> authenticatedRequests = new CopyOnWriteArrayList<>();
    public final List<String> unauthenticatedConnects = new CopyOnWriteArrayList<>();
    public final List<String> tunneledRequests = new CopyOnWriteArrayList<>();
    private final CountDownLatch authenticated = new CountDownLatch(1);
    private final CountDownLatch tunneled = new CountDownLatch(1);
    public final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
        var thread = new Thread(runnable, "fake-proxy");
        thread.setDaemon(true);
        return thread;
    });

    public FakeProxy(String user, String password) throws IOException {
        this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        this.expectedHeader = "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
        executor.submit(() -> {
            while (!server.isClosed()) {
                try {
                    var socket = server.accept();
                    executor.submit(() -> serve(socket));
                } catch (IOException e) {
                    return;
                }
            }
        });
    }

    public int port() {
        return server.getLocalPort();
    }

    public void awaitAuthenticated(Callable<?> call) throws Exception {
        var future = executor.submit(call);
        try {
            assertTrue(authenticated.await(15, TimeUnit.SECONDS), "the proxy never received the authenticated request");
        } finally {
            future.cancel(true);
        }
    }

    public void awaitTunneled() throws InterruptedException {
        assertTrue(tunneled.await(5, TimeUnit.SECONDS), "no request came through the tunnel");
    }

    public void assertPreemptive(String connect) {
        assertTrue(unauthenticatedConnects.isEmpty(), "the proxy had to answer a 407: " + unauthenticatedConnects);
        assertEquals(connect, authenticatedRequests.getFirst());
        assertTrue(allRequests.getFirst().startsWith(connect), "the first request must be the authenticated CONNECT: " + allRequests);
    }

    private void serve(Socket socket) {
        try (socket) {
            socket.setSoTimeout(10_000);
            var reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
            var out = socket.getOutputStream();
            var tunnel = false;
            String requestLine;
            while ((requestLine = reader.readLine()) != null && !requestLine.isEmpty()) {
                var authorization = "";
                String header;
                while ((header = reader.readLine()) != null && !header.isEmpty()) {
                    if (header.regionMatches(true, 0, "Proxy-Authorization:", 0, 20)) {
                        authorization = header.substring(20).trim();
                    }
                }
                if (tunnel) {
                    tunneledRequests.add(requestLine);
                    tunneled.countDown();
                    out.write("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
                    out.flush();
                    continue;
                }
                allRequests.add(requestLine);

                if (!expectedHeader.equals(authorization)) {
                    if (requestLine.startsWith("CONNECT")) {
                        unauthenticatedConnects.add(requestLine);
                    }
                    // like Squid: the connection stays open after a 407
                    out.write("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nConnection: keep-alive\r\nContent-Length: 2\r\n\r\n{}".getBytes(StandardCharsets.ISO_8859_1));
                    out.flush();
                    continue;
                }

                authenticatedRequests.add(requestLine.substring(0, requestLine.lastIndexOf(' ')));
                authenticated.countDown();
                if (requestLine.startsWith("CONNECT")) {
                    out.write("HTTP/1.1 200 Connection established\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
                    out.flush();
                    // a TLS target cannot be served by this fake: the tunnel only proves the CONNECT
                    if (requestLine.contains(":443 ")) {
                        return;
                    }
                    tunnel = true;
                    continue;
                }
                var body = "hello";
                out.write(("HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: " + body.length() + "\r\n\r\n" + body).getBytes(StandardCharsets.ISO_8859_1));
                out.flush();
            }
        } catch (IOException ignored) {
            // the client closed or timed out the connection
        }
    }

    @Override
    public void close() throws IOException {
        server.close();
        executor.shutdownNow();
    }

    public ProxyConfiguration configuration(String password) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(port()))
            .username(Property.ofValue(USER))
            .password(Property.ofValue(password))
            .build();
    }
}
