package io.kestra.plugin.azure.eventhubs.config;

import java.util.Optional;
import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.azure.client.AzureClientConfig;
import io.kestra.plugin.azure.eventhubs.BlobContainerClientInterface;
import io.kestra.plugin.azure.shared.AzureProxyService.ResolvedProxy;
import io.kestra.plugin.azure.shared.AzureProxyService;

/**
 * Configuration that uses the {@link RunContext} to render configuration.
 */
public class BlobContainerClientConfig extends AzureClientConfig<BlobContainerClientInterface> {

    /**
     * Creates a new {@link BlobContainerClientConfig} instance.
     *
     * @param runContext The context. Cannot be null.
     * @param plugin The plugin. Cannot be null.
     */
    public BlobContainerClientConfig(final RunContext runContext,
        final BlobContainerClientInterface plugin) {
        super(runContext, plugin);
    }

    public Optional<ResolvedProxy> proxy() throws IllegalVariableEvaluationException {
        return AzureProxyService.resolve(runContext, plugin.getProxy());
    }

    public String containerName() throws IllegalVariableEvaluationException {
        return runContext.render(plugin.getContainerName()).as(String.class).orElse(null);
    }
}
