package io.kestra.plugin.azure.client;

import java.net.InetSocketAddress;
import java.net.Proxy;

import com.azure.core.amqp.ProxyAuthenticationType;
import com.azure.core.amqp.ProxyOptions;

import io.kestra.plugin.azure.shared.AzureProxyService.ResolvedProxy;

/**
 * Proxy adapters for the clients that cannot use the Netty {@code HttpClient} built by {@code AzureProxyService}
 * (Cosmos gateway, AMQP), and the documentation shared by every {@code proxy} property declared in this plugin.
 */
public final class AzureProxies {
    public static final String PROXY_TITLE = "Proxy configuration";

    public static final String PROXY_DESCRIPTION = """
        Proxy used for every client and token call this task makes. Unset by default, which means a direct connection.
        `type` must be `HTTP` or `SOCKS`: it defaults to `DIRECT`, which fails when an `address` is set.""";

    public static final String AMQP_PROXY_DESCRIPTION = """
        Proxy used for every client and token call this task makes. Unset by default, which means a direct connection.
        `type` must be `HTTP`: AMQP does not support SOCKS. The AMQP connection is then made over WebSockets, so the proxy must allow `CONNECT` to the namespace on port 443.""";

    public static final String PROXY_EXAMPLE = """
        type: HTTP
        address: proxy.example.com
        port: 3128
        username: "{{ secret('PROXY_USERNAME') }}"
        password: "{{ secret('PROXY_PASSWORD') }}"
        """;

    private AzureProxies() {
    }

    public static com.azure.core.http.ProxyOptions cosmosGatewayProxy(ResolvedProxy proxy) {
        requireHttp(proxy, "Cosmos DB");
        var options = new com.azure.core.http.ProxyOptions(com.azure.core.http.ProxyOptions.Type.HTTP, new InetSocketAddress(proxy.host(), proxy.port()));
        if (proxy.hasCredentials()) {
            options.setCredentials(proxy.username(), proxy.password());
        }
        return options;
    }

    public static ProxyOptions amqpProxyOptions(ResolvedProxy proxy) {
        requireHttp(proxy, "AMQP (Service Bus and Event Hubs)");
        var address = new Proxy(Proxy.Type.HTTP, new InetSocketAddress(proxy.host(), proxy.port()));
        return proxy.hasCredentials() ?
            new ProxyOptions(ProxyAuthenticationType.BASIC, address, proxy.username(), proxy.password()) :
            new ProxyOptions(ProxyAuthenticationType.NONE, address, null, null);
    }

    private static void requireHttp(ResolvedProxy proxy, String client) {
        if (proxy.type() != Proxy.Type.HTTP) {
            throw new IllegalArgumentException(client + " only supports an HTTP proxy, but proxy.type is " + proxy.type() + ": use `type: HTTP`");
        }
    }
}
