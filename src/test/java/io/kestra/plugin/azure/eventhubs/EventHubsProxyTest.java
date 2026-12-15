package io.kestra.plugin.azure.eventhubs;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.azure.eventhubs.client.EventHubClientFactory;
import io.kestra.plugin.azure.eventhubs.config.EventHubClientConfig;
import io.kestra.plugin.azure.proxy.FakeProxy;

import jakarta.inject.Inject;

import static io.kestra.plugin.azure.proxy.FakeProxy.PASSWORD;
import static io.kestra.plugin.azure.proxy.FakeProxy.USER;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class EventHubsProxyTest {
    @Inject
    RunContextFactory runContextFactory;

    @Test
    void producerConnectionGoesThroughTheProxyOverWebSockets() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var task = Produce.builder()
                .id("produce-" + IdUtils.create())
                .type(Produce.class.getName())
                .connectionString(Property.ofValue("Endpoint=sb://namespace.servicebus.windows.net/;SharedAccessKeyName=key;SharedAccessKey=dGVzdC1rZXk=;EntityPath=hub"))
                .eventHubName(Property.ofValue("hub"))
                .proxy(proxy.configuration(PASSWORD))
                .build();
            // closed before the proxy so the client's background retries cannot reach another test's proxy
            try (var producer = new EventHubClientFactory().createAsyncProducerClient(new EventHubClientConfig<>(runContextFactory.of(), task))) {
                proxy.awaitAuthenticated(() -> producer.getEventHubProperties().block());
            }

            assertTrue(proxy.authenticatedRequests.contains("CONNECT namespace.servicebus.windows.net:443"), proxy.allRequests.toString());
        }
    }
}
