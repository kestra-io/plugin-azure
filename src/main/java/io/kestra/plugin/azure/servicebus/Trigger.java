package io.kestra.plugin.azure.servicebus;

import java.time.Duration;
import java.util.Optional;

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

import static io.kestra.plugin.azure.servicebus.AbstractServiceBusTask.*;
import static io.kestra.plugin.azure.servicebus.Consume.*;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Poll Azure Service Bus for messages",
    description = "Polling trigger that reads from a queue or topic subscription using connection string or Azure AD credentials. Polls every 60 seconds and stops each cycle when maxReceiveDuration elapses or no messages are returned."
)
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
                    message: "Received {{ trigger.count }} messages, stored at {{ trigger.uri }}."

                triggers:
                  - id: watch
                    type: io.kestra.plugin.azure.servicebus.Trigger
                    maxReceiveDuration: PT30S
                    maxMessages: 100
                    queueName: your-queue-name
                    tenantId: "{{ secret('AZURE_TENANT_ID') }}"
                    clientId: "{{ secret('AZURE_CLIENT_ID') }}"
                    clientSecret: "{{ secret('AZURE_CLIENT_SECRET') }}"
                """
        )
    }
)
public class Trigger extends AbstractTrigger implements PollingTriggerInterface, TriggerOutput<Consume.Output> {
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
    @Schema(description = SERDE_TYPE_DESCRIPTION)
    @PluginProperty(group = "main")
    private Property<SerdeType> serdeType = Property.ofValue(SerdeType.STRING);

    @Schema(description = "Azure Active Directory tenant ID used when authenticating without a connection string")
    @PluginProperty(group = "connection")
    private Property<String> tenantId;

    @Schema(description = "Client ID for the Azure app registration used with tenantId")
    @PluginProperty(group = "connection")
    private Property<String> clientId;

    @Schema(description = "Client secret for the Azure app registration; not needed when using pemCertificate")
    @PluginProperty(group = "connection", secret = true)
    private Property<String> clientSecret;

    @Schema(
        title = "Federated token",
        description = "OIDC token from an external identity provider, exchanged for an Entra access token (workload identity federation). Requires tenantId and clientId. Rendered again on every token refresh."
    )
    @ToString.Exclude
    @PluginProperty(group = "connection", secret = true)
    private Property<String> federatedToken;

    @Schema(description = "PEM certificate content for certificate-based authentication")
    @PluginProperty(group = "advanced")
    private Property<String> pemCertificate;

    @Schema(
        title = AzureProxies.PROXY_TITLE,
        description = AzureProxies.AMQP_PROXY_DESCRIPTION,
        example = AzureProxies.PROXY_EXAMPLE
    )
    @PluginProperty(group = "connection")
    private ProxyConfiguration proxy;

    @Schema(description = MAX_MESSAGES_DESCRIPTION)
    @PluginProperty(group = "execution")
    protected Property<Integer> maxMessages;

    @NotNull
    @Schema(description = MAX_RECEIVE_DURATION_DESCRIPTION)
    @PluginProperty(group = "main")
    protected Property<Duration> maxReceiveDuration;

    @Builder.Default
    private final Duration interval = Duration.ofSeconds(60);

    @Override
    public Optional<Execution> evaluate(ConditionContext conditionContext, TriggerContext context) throws Exception {
        RunContext runContext = conditionContext.getRunContext();

        Consume consume = Consume.builder()
            .topicName(topicName)
            .queueName(queueName)
            .connectionString(connectionString)
            .fullyQualifiedNamespace(fullyQualifiedNamespace)
            .subscriptionName(subscriptionName)
            .clientId(clientId)
            .clientSecret(clientSecret)
            .federatedToken(federatedToken)
            .tenantId(tenantId)
            .pemCertificate(pemCertificate)
            .subQueue(subQueue)
            .receiveMode(receiveMode)
            .maxMessages(maxMessages)
            .maxReceiveDuration(maxReceiveDuration)
            .serdeType(serdeType)
            .proxy(proxy)
            .build();

        Consume.Output run = consume.run(runContext);

        if (run.getCount() == 0) {
            return Optional.empty();
        }

        return Optional.ofNullable(
            TriggerService.generateExecution(this, conditionContext, context, run)
        );
    }
}
