package io.kestra.plugin.azure.servicebus;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

import com.azure.core.util.BinaryData;
import com.azure.core.util.IterableStream;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverAsyncClient;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.models.ServiceBusReceiveMode;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.*;

@KestraTest
class ServiceBusMessageSettlementTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldCompleteConsumedMessagesWhenPeekLock() throws Exception {
        var first = message("m1", "first");
        var second = message("m2", "second");
        var client = syncClient(first, second);

        var output = spyConsume(client, ServiceBusReceiveMode.PEEK_LOCK, SerdeType.STRING).run(runContextFactory.of());

        assertThat(output.getCount()).isEqualTo(2);
        verify(client).complete(first);
        verify(client).complete(second);
        verify(client, never()).abandon(any());
    }

    @Test
    void shouldNotSettleConsumedMessagesWhenReceiveAndDelete() throws Exception {
        var client = syncClient(message("m1", "first"));

        spyConsume(client, ServiceBusReceiveMode.RECEIVE_AND_DELETE, SerdeType.STRING).run(runContextFactory.of());

        verify(client, never()).complete(any());
        verify(client, never()).abandon(any());
    }

    @Test
    void shouldAbandonConsumedMessagesWhenWritingThemFails() {
        var invalidJson = message("m1", "{not json");
        var client = syncClient(invalidJson);
        var consume = spyConsume(client, ServiceBusReceiveMode.PEEK_LOCK, SerdeType.JSON);

        assertThatThrownBy(() -> consume.run(runContextFactory.of())).isNotNull();

        verify(client).abandon(invalidJson);
        verify(client, never()).complete(any());
    }

    @Test
    void shouldCompleteEachMessageAfterItsExecutionIsEmittedWhenPeekLock() throws Exception {
        var first = message("m1", "first");
        var second = message("m2", "second");
        var client = asyncClient(first, second);
        var completions = new AtomicInteger();
        when(client.complete(any())).thenAnswer(invocation -> Mono.fromRunnable(completions::incrementAndGet));
        var completionsAtEmission = new ArrayList<Integer>();

        try (MockedConstruction<Consume> ignored = mockConsumeConstruction(client)) {
            var trigger = realTimeTrigger(ServiceBusReceiveMode.PEEK_LOCK);
            var context = TestsUtils.mockTrigger(runContextFactory, trigger);

            var executions = trigger.evaluate(context.getKey(), context.getValue().context())
                .doOnNext(execution -> completionsAtEmission.add(completions.get()))
                .collectList()
                .block();

            assertThat(executions).hasSize(2);
        }

        assertThat(completionsAtEmission).containsExactly(0, 1);
        assertThat(completions.get()).isEqualTo(2);
        verify(client).complete(first);
        verify(client).complete(second);
    }

    @Test
    void shouldNotCompleteMessagesWhenRealTimeTriggerUsesReceiveAndDelete() throws Exception {
        var client = asyncClient(message("m1", "first"));

        try (MockedConstruction<Consume> ignored = mockConsumeConstruction(client)) {
            var trigger = realTimeTrigger(ServiceBusReceiveMode.RECEIVE_AND_DELETE);
            var context = TestsUtils.mockTrigger(runContextFactory, trigger);

            var executions = trigger.evaluate(context.getKey(), context.getValue().context()).collectList().block();

            assertThat(executions).hasSize(1);
        }

        verify(client, never()).complete(any());
    }

    private static ServiceBusReceivedMessage message(String id, String body) {
        var message = mock(ServiceBusReceivedMessage.class);
        when(message.getMessageId()).thenReturn(id);
        when(message.getBody()).thenReturn(BinaryData.fromString(body));
        return message;
    }

    private static ServiceBusReceiverClient syncClient(ServiceBusReceivedMessage... messages) {
        var client = mock(ServiceBusReceiverClient.class);
        when(client.receiveMessages(anyInt(), any()))
            .thenReturn(new IterableStream<>(List.of(messages)))
            .thenReturn(new IterableStream<>(List.of()));
        return client;
    }

    private static ServiceBusReceiverAsyncClient asyncClient(ServiceBusReceivedMessage... messages) {
        var client = mock(ServiceBusReceiverAsyncClient.class);
        when(client.receiveMessages()).thenReturn(Flux.just(messages));
        when(client.complete(any())).thenReturn(Mono.empty());
        return client;
    }

    private static Consume spyConsume(ServiceBusReceiverClient client, ServiceBusReceiveMode receiveMode, SerdeType serdeType) {
        var builder = mock(ServiceBusClientBuilder.ServiceBusReceiverClientBuilder.class);
        when(builder.buildClient()).thenReturn(client);

        var consume = spy(Consume.builder()
            .queueName(Property.ofValue("queue"))
            .connectionString(Property.ofValue("Endpoint=sb://unused/"))
            .receiveMode(Property.ofValue(receiveMode))
            .serdeType(Property.ofValue(serdeType))
            .build());
        try {
            doReturn(builder).when(consume).getServiceBusReceiverClientBuilder(any());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return consume;
    }

    private static MockedConstruction<Consume> mockConsumeConstruction(ServiceBusReceiverAsyncClient client) {
        var builder = mock(ServiceBusClientBuilder.ServiceBusReceiverClientBuilder.class);
        when(builder.disableAutoComplete()).thenReturn(builder);
        when(builder.buildAsyncClient()).thenReturn(client);
        return mockConstruction(Consume.class, (consume, context) -> when(consume.getServiceBusReceiverClientBuilder(any())).thenReturn(builder));
    }

    private static RealTimeTrigger realTimeTrigger(ServiceBusReceiveMode receiveMode) {
        return RealTimeTrigger.builder()
            .id("settlement")
            .type(RealTimeTrigger.class.getName())
            .queueName(Property.ofValue("queue"))
            .connectionString(Property.ofValue("Endpoint=sb://unused/"))
            .receiveMode(Property.ofValue(receiveMode))
            .build();
    }
}
