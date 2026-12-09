package io.kestra.plugin.azure.servicebus;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.azure.proxy.FakeProxy;

import jakarta.inject.Inject;

import static io.kestra.plugin.azure.proxy.FakeProxy.PASSWORD;
import static io.kestra.plugin.azure.proxy.FakeProxy.USER;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class ServiceBusProxyTest {
    @Inject
    RunContextFactory runContextFactory;

    @Test
    void amqpConnectionGoesThroughTheProxyOverWebSockets() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var task = Consume.builder()
                .id("consume-" + IdUtils.create())
                .type(Consume.class.getName())
                .connectionString(Property.ofValue("Endpoint=sb://namespace.servicebus.windows.net/;SharedAccessKeyName=key;SharedAccessKey=dGVzdC1rZXk="))
                .queueName(Property.ofValue("queue"))
                .proxy(proxy.configuration(PASSWORD))
                .build();
            // closed before the proxy so the client's background retries cannot reach another test's proxy
            try (var client = task.getServiceBusReceiverClientBuilder(runContextFactory.of()).buildClient()) {
                proxy.awaitAuthenticated(() -> client.receiveMessages(1).stream().toList());
            }

            assertTrue(proxy.authenticatedRequests.contains("CONNECT namespace.servicebus.windows.net:443"), proxy.allRequests.toString());
        }
    }
}
