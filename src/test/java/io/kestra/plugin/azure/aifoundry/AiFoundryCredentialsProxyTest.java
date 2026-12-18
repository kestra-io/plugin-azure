package io.kestra.plugin.azure.aifoundry;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import com.azure.core.credential.TokenRequestContext;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.plugin.azure.proxy.FakeProxy;
import io.kestra.plugin.azure.proxy.ProxyAuthenticationTest;
import io.kestra.plugin.azure.shared.AzureProxyService;

import jakarta.inject.Inject;

import static io.kestra.plugin.azure.proxy.FakeProxy.PASSWORD;
import static io.kestra.plugin.azure.proxy.FakeProxy.USER;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class AiFoundryCredentialsProxyTest {
    @Inject
    RunContextFactory runContextFactory;

    @Test
    void servicePrincipalTokenCallWithWrongProxyPasswordFailsFast() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var runContext = runContextFactory.of();
            var httpClient = AzureProxyService.httpClient(runContext, proxy.configuration("wrong"));
            var credential = AiFoundryCredentials.tokenCredential(
                runContext,
                httpClient,
                Property.ofValue("fake-tenant"),
                Property.ofValue("fake-client"),
                Property.ofValue("fake-secret"),
                null
            );

            var start = System.nanoTime();
            var error = assertThrows(RuntimeException.class, () -> credential.getTokenSync(new TokenRequestContext().addScopes("https://ai.azure.com/.default")));

            assertTrue(Duration.ofNanos(System.nanoTime() - start).compareTo(Duration.ofSeconds(3)) < 0, "took too long");
            assertTrue(proxy.allRequests.size() <= 2, proxy.allRequests.toString());
            ProxyAuthenticationTest.assertProxyAuthenticationFailure(error, proxy);
        }
    }
}
