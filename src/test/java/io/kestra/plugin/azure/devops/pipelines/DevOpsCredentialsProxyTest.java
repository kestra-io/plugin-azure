package io.kestra.plugin.azure.devops.pipelines;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import com.azure.core.credential.TokenRequestContext;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.azure.proxy.FakeProxy;
import io.kestra.plugin.azure.proxy.ProxyAuthenticationTest;

import jakarta.inject.Inject;

import static io.kestra.plugin.azure.proxy.FakeProxy.PASSWORD;
import static io.kestra.plugin.azure.proxy.FakeProxy.USER;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class DevOpsCredentialsProxyTest {
    @Inject
    RunContextFactory runContextFactory;

    @Test
    void servicePrincipalTokenCallWithWrongProxyPasswordFailsFast() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var task = Get.builder()
                .id("get-" + IdUtils.create())
                .type(Get.class.getName())
                .tenantId(Property.ofValue("fake-tenant"))
                .clientId(Property.ofValue("fake-client"))
                .clientSecret(Property.ofValue("fake-secret"))
                .proxy(proxy.configuration("wrong"))
                .build();
            var credential = task.credentials(runContextFactory.of());

            var start = System.nanoTime();
            var error = assertThrows(RuntimeException.class, () -> credential.getTokenSync(new TokenRequestContext().addScopes("499b84ac-1321-427f-aa17-267ca6975798/.default")));

            assertTrue(Duration.ofNanos(System.nanoTime() - start).compareTo(Duration.ofSeconds(3)) < 0, "took too long");
            assertTrue(proxy.allRequests.size() <= 2, proxy.allRequests.toString());
            ProxyAuthenticationTest.assertProxyAuthenticationFailure(error, proxy);
        }
    }
}
