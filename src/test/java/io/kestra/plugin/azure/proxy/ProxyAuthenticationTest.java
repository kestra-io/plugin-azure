package io.kestra.plugin.azure.proxy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.azure.core.credential.TokenRequestContext;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.azure.auth.OauthAccessToken;
import io.kestra.plugin.azure.storage.blob.services.BlobService;

import jakarta.inject.Inject;

import static io.kestra.plugin.azure.proxy.FakeProxy.PASSWORD;
import static io.kestra.plugin.azure.proxy.FakeProxy.USER;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
public class ProxyAuthenticationTest {
    @Inject
    RunContextFactory runContextFactory;

    @ParameterizedTest
    @ValueSource(strings = {"http", "https"})
    void blobTriggerClientSendsBasicCredentialsOnTheFirstConnect(String scheme) throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var client = BlobService.client(
                Property.ofValue(scheme + "://account.blob.core.windows.net"),
                null,
                Property.ofValue("account"),
                Property.ofValue("dGVzdC1rZXk="),
                null,
                proxy.configuration(PASSWORD),
                runContextFactory.of()
            );

            if ("http".equals(scheme)) {
                assertTrue(proxy.executor.submit(() -> client.getBlobContainerClient("container").exists()).get(15, TimeUnit.SECONDS));
                proxy.awaitTunneled();
                assertTrue(proxy.tunneledRequests.getFirst().startsWith("GET /container"), proxy.tunneledRequests.toString());
            } else {
                proxy.awaitAuthenticated(() -> client.getBlobContainerClient("container").exists());
            }

            proxy.assertPreemptive("CONNECT account.blob.core.windows.net:" + ("http".equals(scheme) ? "80" : "443"));
        }
    }

    @Test
    void blobTriggerClientWithWrongPasswordFailsFastWithoutLeakingTheCredentials() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var client = BlobService.client(
                Property.ofValue("http://account.blob.core.windows.net"),
                null,
                Property.ofValue("account"),
                Property.ofValue("dGVzdC1rZXk="),
                null,
                proxy.configuration("wrong"),
                runContextFactory.of()
            );

            var start = System.nanoTime();
            var error = assertThrows(RuntimeException.class, () -> client.getBlobContainerClient("container").exists());

            assertTrue(Duration.ofNanos(System.nanoTime() - start).compareTo(Duration.ofSeconds(15)) < 0);
            assertTrue(proxy.authenticatedRequests.isEmpty());
            assertTrue(proxy.allRequests.size() <= 2, proxy.allRequests.toString());
            assertProxyAuthenticationFailure(error, proxy);
        }
    }

    @Test
    void tokenCallSendsBasicCredentialsOnTheFirstConnect() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var credential = oauthTask(proxy, PASSWORD).credentials(runContextFactory.of());

            proxy.awaitAuthenticated(() -> credential.getTokenSync(new TokenRequestContext().addScopes("https://management.azure.com/.default")));

            proxy.assertPreemptive("CONNECT login.microsoftonline.com:443");
        }
    }

    @Test
    void tokenCallWithWrongPasswordFailsFastNamingTheProxy() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var credential = oauthTask(proxy, "wrong").credentials(runContextFactory.of());

            var error = assertThrows(RuntimeException.class, () -> credential.getTokenSync(new TokenRequestContext().addScopes("https://management.azure.com/.default")));

            assertTrue(proxy.allRequests.size() <= 2, proxy.allRequests.toString());
            assertTrue(proxy.authenticatedRequests.isEmpty());
            assertProxyAuthenticationFailure(error, proxy);
        }
    }

    private OauthAccessToken oauthTask(FakeProxy proxy, String password) {
        return OauthAccessToken.builder()
            .id("token-" + IdUtils.create())
            .type(OauthAccessToken.class.getName())
            .tenantId(Property.ofValue("tenant"))
            .clientId(Property.ofValue("client"))
            .clientSecret(Property.ofValue("secret"))
            .proxy(proxy.configuration(password))
            .build();
    }

    public static void assertProxyAuthenticationFailure(Throwable error, FakeProxy proxy) {
        var expected = "Proxy authentication failed (407) at 127.0.0.1:" + proxy.port() + ": check proxy.username and proxy.password";
        var messages = new ArrayList<String>();
        for (var cause = error; cause != null; cause = cause.getCause()) {
            messages.add(String.valueOf(cause.getMessage()));
        }
        assertTrue(messages.stream().anyMatch(expected::equals), messages.toString());
        assertTrue(messages.stream().noneMatch(message -> message.contains(PASSWORD) || message.contains("wrong")), "credentials leaked: " + messages);
    }
}
