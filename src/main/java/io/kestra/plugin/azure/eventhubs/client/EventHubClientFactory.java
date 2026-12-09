package io.kestra.plugin.azure.eventhubs.client;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.azure.core.amqp.AmqpRetryMode;
import com.azure.core.amqp.AmqpRetryOptions;
import com.azure.core.amqp.AmqpTransportType;
import com.azure.core.credential.AzureNamedKeyCredential;
import com.azure.core.credential.AzureSasCredential;
import com.azure.core.credential.TokenCredential;
import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.messaging.eventhubs.EventHubClientBuilder;
import com.azure.messaging.eventhubs.EventHubProducerAsyncClient;
import com.azure.messaging.eventhubs.EventProcessorClientBuilder;
import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobContainerClientBuilder;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.plugin.azure.client.AzureClientConfig;
import io.kestra.plugin.azure.client.AzureProxies;
import io.kestra.plugin.azure.eventhubs.config.BlobContainerClientConfig;
import io.kestra.plugin.azure.eventhubs.config.EventHubClientConfig;
import io.kestra.plugin.azure.eventhubs.config.EventHubConsumerConfig;
import io.kestra.plugin.azure.shared.AzureProxyService.ResolvedProxy;
import io.kestra.plugin.azure.shared.AzureProxyService;

public class EventHubClientFactory {
    private static final Logger log = LoggerFactory.getLogger(EventHubClientFactory.class);

    /**
     * Factory method for constructing a new {@link EventHubClientBuilder} for the given config.
     *
     * @param config The configuration. Cannot be {@code null}.
     * @return a new {@link EventHubClientBuilder} object.
     */
    public EventHubProducerAsyncClient createAsyncProducerClient(final EventHubClientConfig<?> config) throws IllegalVariableEvaluationException {
        Objects.requireNonNull(config, "config should not be null");
        return createBuilder(config).buildAsyncProducerClient();
    }

    private Optional<String> fullyQualifiedNamespace(final EventHubClientConfig<?> config) throws IllegalVariableEvaluationException {
        return config.namespace().map(ns -> ns + ".servicebus.windows.net");
    }

    /**
     * Factory method for constructing a new {@link EventProcessorClientBuilder} for the given config.
     *
     * @param config The configuration. Cannot be {@code null}.
     * @return a new {@link EventProcessorClientBuilder} object.
     */
    public EventProcessorClientBuilder createEventProcessorClientBuilder(final EventHubConsumerConfig config) throws IllegalVariableEvaluationException {
        Objects.requireNonNull(config, "config should not be null");
        EventProcessorClientBuilder builder = new EventProcessorClientBuilder()
            .eventHubName(config.eventHubName())
            .consumerGroup(config.consumerGroup())
            .retryOptions(getRetryOptions(config));

        config.customEndpointAddress().ifPresent(builder::customEndpointAddress);
        fullyQualifiedNamespace(config).ifPresent(builder::fullyQualifiedNamespace);

        var rProxy = config.proxy();
        rProxy.ifPresent(p -> builder.proxyOptions(AzureProxies.amqpProxyOptions(p)).transportType(AmqpTransportType.AMQP_WEB_SOCKETS));

        Optional<String> connectionString = connectionString(config, "EventHubClient");

        if (connectionString.isPresent()) {
            return builder.connectionString(connectionString.get());
        }

        Optional<AzureNamedKeyCredential> azureNamedKeyCredential = namedKeyCredential(config, "EventHubClient");
        if (azureNamedKeyCredential.isPresent()) {
            return builder.credential(azureNamedKeyCredential.get());
        }

        Optional<AzureSasCredential> azureSasCredential = sasCredential(config, "EventHubClient");
        if (azureSasCredential.isPresent()) {
            return builder.credential(azureSasCredential.get());
        }

        return builder.credential(defaultCredential(rProxy));
    }

    /**
     * Factory method for constructing a new {@link EventHubClientBuilder} for the given config.
     *
     * @param config The configuration.
     * @return a new {@link EventHubClientBuilder} object.
     */
    private EventHubClientBuilder createBuilder(EventHubClientConfig<?> config) throws IllegalVariableEvaluationException {

        EventHubClientBuilder builder = new EventHubClientBuilder()
            .eventHubName(config.eventHubName())
            .retryOptions(getRetryOptions(config));

        config.customEndpointAddress().ifPresent(builder::customEndpointAddress);
        fullyQualifiedNamespace(config).ifPresent(builder::fullyQualifiedNamespace);

        var rProxy = config.proxy();
        rProxy.ifPresent(p -> builder.proxyOptions(AzureProxies.amqpProxyOptions(p)).transportType(AmqpTransportType.AMQP_WEB_SOCKETS));

        Optional<String> connectionString = connectionString(config, "EventHubClient");
        if (connectionString.isPresent()) {
            return builder.connectionString(connectionString.get());
        }

        Optional<AzureNamedKeyCredential> azureNamedKeyCredential = namedKeyCredential(config, "EventHubClient");
        if (azureNamedKeyCredential.isPresent()) {
            return builder.credential(azureNamedKeyCredential.get());
        }

        Optional<AzureSasCredential> azureSasCredential = sasCredential(config, "EventHubClient");
        if (azureSasCredential.isPresent()) {
            return builder.credential(azureSasCredential.get());
        }

        return builder.credential(defaultCredential(rProxy));
    }

    private static TokenCredential defaultCredential(Optional<ResolvedProxy> proxy) {
        var credentialBuilder = new DefaultAzureCredentialBuilder();
        proxy.map(AzureProxyService::httpClient).ifPresent(credentialBuilder::httpClient);
        return credentialBuilder.build();
    }

    private static AmqpRetryOptions getRetryOptions(EventHubClientConfig<?> config) throws IllegalVariableEvaluationException {
        return new AmqpRetryOptions()
            .setMode(AmqpRetryMode.EXPONENTIAL)
            .setDelay(config.clientRetryDelay().map(Duration::ofMillis).orElse(Duration.ofMillis(500)))
            .setMaxRetries(config.clientMaxRetries().orElse(5))
            .setMaxDelay(Duration.ofMinutes(1));
    }

    /**
     * Factory method for constructing a new {@link BlobContainerAsyncClient} for the given config.
     *
     * @param config The configuration. Cannot be {@code null}.
     * @return a new {@link BlobContainerAsyncClient} object.
     */
    public BlobContainerAsyncClient createBlobContainerAsyncClient(BlobContainerClientConfig config) throws IllegalVariableEvaluationException {
        BlobContainerClientBuilder builder = new BlobContainerClientBuilder()
            .containerName(config.containerName());

        var rProxy = config.proxy();
        rProxy.map(AzureProxyService::httpClient).ifPresent(builder::httpClient);

        Optional<String> connectionString = connectionString(config, "BlobContainerClient");
        if (connectionString.isPresent()) {
            return builder.connectionString(connectionString.get())
                .buildAsyncClient();
        }

        Optional<AzureNamedKeyCredential> azureNamedKeyCredential = namedKeyCredential(config, "BlobContainerClient");
        if (azureNamedKeyCredential.isPresent()) {
            return builder.credential(azureNamedKeyCredential.get())
                .buildAsyncClient();
        }

        Optional<AzureSasCredential> azureSasCredential = sasCredential(config, "BlobContainerClient");
        if (azureSasCredential.isPresent()) {
            return builder.credential(azureSasCredential.get())
                .buildAsyncClient();
        }

        return builder.credential(defaultCredential(rProxy)).buildAsyncClient();
    }

    private Optional<String> connectionString(final AzureClientConfig<?> config,
        final String clientName) throws IllegalVariableEvaluationException {
        Optional<String> optionalConnectionString = config.connectionString();
        if (optionalConnectionString.isPresent()) {
            log.debug(
                "Creating new {} using the `connectionString` that was passed "
                    + "through the task's configuration",
                clientName
            );
        }
        return optionalConnectionString;
    }

    private Optional<AzureSasCredential> sasCredential(final AzureClientConfig<?> config,
        final String clientName) throws IllegalVariableEvaluationException {
        if (config.sasToken().isPresent()) {
            log.debug(
                "Creating new {} using the `sasToken`" +
                    " that was passed through the task's configuration",
                clientName
            );
            AzureSasCredential credential = new AzureSasCredential(config.sasToken().get());
            return Optional.of(credential);
        }
        return Optional.empty();
    }

    private Optional<AzureNamedKeyCredential> namedKeyCredential(final AzureClientConfig<?> config,
        final String clientName) throws IllegalVariableEvaluationException {
        if (config.sharedKeyAccountAccessKey().isPresent() && config.sharedKeyAccountName().isPresent()) {
            log.debug(
                "Creating new {} using the `sharedKeyAccountName` and `sharedKeyAccountAccessKey`" +
                    " that was passed through the task's configuration",
                clientName
            );
            AzureNamedKeyCredential credential = new AzureNamedKeyCredential(
                config.sharedKeyAccountName().get(),
                config.sharedKeyAccountAccessKey().get()
            );
            return Optional.of(credential);
        }
        return Optional.empty();
    }
}
