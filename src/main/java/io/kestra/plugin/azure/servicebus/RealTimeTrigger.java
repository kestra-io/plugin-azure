package io.kestra.plugin.azure.servicebus;

import com.azure.messaging.servicebus.*;
import com.azure.messaging.servicebus.models.ServiceBusReceiveMode;
import com.azure.messaging.servicebus.models.SubQueue;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.*;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.azure.client.AzureProxies;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import static io.kestra.plugin.azure.servicebus.AbstractServiceBusTask.*;
import static io.kestra.plugin.azure.servicebus.Consume.RECEIVE_MODE_DESCRIPTION;
import static io.kestra.plugin.azure.servicebus.Consume.SUB_QUEUE_DESCRIPTION;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: service_bus_listen
                namespace: company.team

                tasks:
                  - id: log_messages
                    type: io.kestra.plugin.core.log.Log
                    message: "Trigger body: {{trigger.body}}."

                triggers:
                  - id: watch
                    type: io.kestra.plugin.azure.servicebus.RealTimeTrigger
                    queueName: your-queue-name
                    tenantId: "{{ secret('AZURE_TENANT_ID') }}"
                    clientId: "{{ secret('AZURE_CLIENT_ID') }}"
                    clientSecret: "{{ secret('AZURE_CLIENT_SECRET') }}"
                """
        )
    }
)
@Schema(
    title = "Consume messages in real time from an Azure Service Bus queue",
    description = "Fires one execution per message received from the configured Service Bus queue."
)
public class RealTimeTrigger extends AbstractTrigger implements RealtimeTriggerInterface, TriggerOutput<Message> {
    @Schema(description = QUEUE_NAME_DESCRIPTION)
    @PluginProperty(group = "advanced")
    private Property<String> queueName;

    @Schema(description = TOPIC_NAME_DESCRIPTION)
    @PluginProperty(group = "advanced")
    private Property<String> topicName;

    @Schema(description = CONNECTION_STRING_DESCRIPTION)
    @PluginProperty(group = "connection", secret = true)
    private Property<String> connectionString;

    @Schema(description = FULLY_QUALIFIED_NAMESPACE_DESCRIPTION)
    @PluginProperty(group = "connection")
    private Property<String> fullyQualifiedNamespace;

    @Schema(description = SUBSCRIPTION_NAME_DESCRIPTION)
    @PluginProperty(group = "advanced")
    private Property<String> subscriptionName;

    @Schema(description = RECEIVE_MODE_DESCRIPTION)
    @PluginProperty(group = "advanced")
    private Property<ServiceBusReceiveMode> receiveMode;

    @Schema(description = SUB_QUEUE_DESCRIPTION)
    @PluginProperty(group = "advanced")
    private Property<SubQueue> subQueue;

    @Builder.Default
    @NotNull
    @Schema(title = SERDE_TYPE_DESCRIPTION)
    @PluginProperty(group = "main")
    private Property<SerdeType> serdeType = Property.ofValue(SerdeType.STRING);

    @Schema
    @PluginProperty(group = "connection")
    private Property<String> tenantId;

    @Schema
    @PluginProperty(group = "connection")
    private Property<String> clientId;

    @Schema
    @PluginProperty(group = "connection", secret = true)
    private Property<String> clientSecret;

    @Schema(
        title = "Federated token",
        description = "OIDC token from an external identity provider, exchanged for an Entra access token (workload identity federation). Requires tenantId and clientId. Rendered again on every token refresh."
    )
    @ToString.Exclude
    @PluginProperty(group = "connection", secret = true)
    private Property<String> federatedToken;

    @Schema
    @PluginProperty(group = "advanced")
    private Property<String> pemCertificate;

    @Schema(
        title = AzureProxies.PROXY_TITLE,
        description = AzureProxies.AMQP_PROXY_DESCRIPTION,
        example = AzureProxies.PROXY_EXAMPLE
    )
    @PluginProperty(group = "connection")
    private ProxyConfiguration proxy;

    private static final ServiceBusReceiveMode DEFAULT_RECEIVE_MODE = ServiceBusReceiveMode.PEEK_LOCK;

    @Override
    public Flux<Execution> evaluate(ConditionContext conditionContext, TriggerContext context) throws Exception {
        RunContext runContext = conditionContext.getRunContext();
        SerdeType rSerdeType = runContext.render(this.serdeType).as(SerdeType.class).orElse(SerdeType.STRING);

        Consume consume = Consume.builder()
            .topicName(topicName)
            .queueName(queueName)
            .connectionString(connectionString)
            .fullyQualifiedNamespace(fullyQualifiedNamespace)
            .subscriptionName(subscriptionName)
            .clientId(clientId)
            .receiveMode(receiveMode)
            .subQueue(subQueue)
            .pemCertificate(pemCertificate)
            .clientSecret(clientSecret)
            .federatedToken(federatedToken)
            .tenantId(tenantId)
            .proxy(proxy)
            .build();

        var isPeekLock = consume.isPeekLock(runContext);

        var client = consume.getServiceBusReceiverClientBuilder(runContext).disableAutoComplete().buildAsyncClient();
        return client.receiveMessages().concatMap(serviceBusMessage ->
        {
            Execution execution;
            try {
                execution = TriggerService.generateRealtimeExecution(
                    this,
                    conditionContext,
                    context,
                    Message.builder()
                        .body(rSerdeType.deserialize(serviceBusMessage.getBody()))
                        .messageId(serviceBusMessage.getMessageId())
                        .subject(serviceBusMessage.getSubject())
                        .build()
                );
            } catch (RuntimeException e) {
                if (!isPeekLock) {
                    return Flux.error(e);
                }
                return Consume.Settlement.ABANDON.apply(client, serviceBusMessage, runContext).thenMany(Flux.<Execution> error(e));
            }

            if (!isPeekLock) {
                return Flux.just(execution);
            }

            return Mono.just(execution).concatWith(Consume.Settlement.COMPLETE.apply(client, serviceBusMessage, runContext).then(Mono.<Execution> empty()));
        }).doFinally(signalType -> client.close());
    }
}
