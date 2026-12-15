package io.kestra.plugin.azure.resource;

import java.time.OffsetDateTime;

import org.junit.jupiter.api.Test;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;
import com.azure.resourcemanager.resourcegraph.models.QueryRequest;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.azure.proxy.FakeProxy;

import jakarta.inject.Inject;
import reactor.core.publisher.Mono;

import static io.kestra.plugin.azure.proxy.FakeProxy.PASSWORD;
import static io.kestra.plugin.azure.proxy.FakeProxy.USER;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

@KestraTest
class FetchProxyTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void resourceGraphClientGoesThroughTheProxy() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var task = spy(
                Fetch.builder()
                    .id("fetch_%s".formatted(IdUtils.create()))
                    .type(Fetch.class.getName())
                    .tenantId(Property.ofValue("tenant"))
                    .proxy(proxy.configuration(PASSWORD))
                    .build()
            );
            TokenCredential credential = request -> Mono.just(new AccessToken("token", OffsetDateTime.now().plusHours(1)));
            doReturn(credential).when(task).credentials(any());
            var manager = task.resourceGraph(runContextFactory.of());

            proxy.awaitAuthenticated(() -> manager.resourceProviders().resources(new QueryRequest().withQuery("resources")));

            proxy.assertPreemptive("CONNECT management.azure.com:443");
        }
    }
}
