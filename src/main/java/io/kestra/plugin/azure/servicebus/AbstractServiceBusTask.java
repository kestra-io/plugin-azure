package io.kestra.plugin.azure.servicebus;

import java.util.Optional;

import com.azure.core.amqp.AmqpTransportType;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.plugin.azure.client.AzureProxies;
import io.kestra.plugin.azure.shared.AbstractAzureIdentityConnection;
import io.kestra.plugin.azure.shared.AzureProxyService;
import io.kestra.plugin.azure.shared.FederatedCredentialService;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractServiceBusTask extends AbstractAzureIdentityConnection {
    @Schema(description = QUEUE_NAME_DESCRIPTION)
    @PluginProperty(group = "advanced")
    protected Property<String> queueName;

    @Schema(description = TOPIC_NAME_DESCRIPTION)
    @PluginProperty(group = "advanced")
    protected Property<String> topicName;

    @Schema(description = CONNECTION_STRING_DESCRIPTION)
    @PluginProperty(secret = true, group = "connection")
    protected Property<String> connectionString;

    @Schema(description = FULLY_QUALIFIED_NAMESPACE_DESCRIPTION)
    @PluginProperty(group = "connection")
    protected Property<String> fullyQualifiedNamespace;

    @Schema(description = SUBSCRIPTION_NAME_DESCRIPTION)
    @PluginProperty(group = "advanced")
    protected Property<String> subscriptionName;

    @Builder.Default
    @NotNull
    @Schema(title = "Payload serializer", description = SERDE_TYPE_DESCRIPTION)
    @PluginProperty(group = "main")
    protected Property<SerdeType> serdeType = Property.ofValue(DEFAULT_SERDE_TYPE);

    protected static final SerdeType DEFAULT_SERDE_TYPE = SerdeType.STRING;

    protected static final ObjectMapper OBJECT_MAPPER = JacksonMapper.ofJson(false);

    public static final String QUEUE_NAME_DESCRIPTION = """
        Name of the Service Bus queue to connect to; queueName and topicName are mutually exclusive
        """;

    public static final String TOPIC_NAME_DESCRIPTION = """
        Name of the Service Bus topic to connect to; queueName and topicName are mutually exclusive
        """;

    public static final String CONNECTION_STRING_DESCRIPTION = """
        Connection string for the Service Bus namespace or entity; overrides client credential authentication
        """;
    public static final String FULLY_QUALIFIED_NAMESPACE_DESCRIPTION = """
        Fully qualified Service Bus namespace, such as my-namespace.servicebus.windows.net; required when authenticating with client credentials instead of a connection string
        """;

    public static final String SUBSCRIPTION_NAME_DESCRIPTION = "Subscription name when connecting to a topic";

    public static final String SERDE_TYPE_DESCRIPTION = "Serializer/deserializer for the message body; defaults to STRING";

    protected ServiceBusClientBuilder applyAuth(RunContext runContext, ServiceBusClientBuilder serviceBusClientBuilder) throws IllegalVariableEvaluationException {
        Optional<String> rConnectionString = runContext.render(this.connectionString).as(String.class);
        if (rConnectionString.isPresent()) {
            FederatedCredentialService.warnIfIgnored(runContext, this.federatedToken, "connectionString");
            serviceBusClientBuilder.connectionString(rConnectionString.get());
        } else {
            String rNamespace = runContext.render(this.fullyQualifiedNamespace).as(String.class)
                .orElseThrow(() -> new IllegalArgumentException("Set connectionString or fullyQualifiedNamespace to connect to Service Bus."));
            serviceBusClientBuilder.credential(rNamespace, credentials(runContext));
        }

        var rProxy = AzureProxyService.resolve(runContext, this.proxy);
        if (rProxy.isPresent()) {
            serviceBusClientBuilder.proxyOptions(AzureProxies.amqpProxyOptions(rProxy.get())).transportType(AmqpTransportType.AMQP_WEB_SOCKETS);
        }

        return serviceBusClientBuilder;
    }
}
