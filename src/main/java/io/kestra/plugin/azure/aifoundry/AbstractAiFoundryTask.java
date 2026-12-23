package io.kestra.plugin.azure.aifoundry;

import java.util.Optional;

import com.azure.core.credential.KeyCredential;
import com.azure.core.credential.TokenCredential;
import com.azure.core.http.HttpClient;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.azure.client.AzureProxies;
import io.kestra.plugin.azure.shared.AzureProxyService;
import io.kestra.plugin.azure.shared.FederatedCredentialService;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractAiFoundryTask extends Task {

    @Schema(
        title = "Azure AI Foundry endpoint",
        description = "The Azure AI Foundry project or model endpoint URL."
    )
    @NotNull
    @PluginProperty(group = "connection")
    private Property<String> endpoint;

    @Schema(
        title = "Azure AI Foundry API key",
        description = "API key for API-key authentication. When omitted, DefaultAzureCredential (Entra ID) is used instead."
    )
    @ToString.Exclude
    @PluginProperty(group = "connection", secret = true)
    private Property<String> apiKey;

    @Schema(title = "Azure tenant ID", description = "Azure Entra tenant ID used with clientId and clientSecret for service principal authentication.")
    @PluginProperty(group = "connection")
    protected Property<String> tenantId;

    @Schema(title = "Azure client ID", description = "Client ID of the Azure app registration used with tenantId and clientSecret.")
    @PluginProperty(group = "connection")
    protected Property<String> clientId;

    @Schema(title = "Azure client secret", description = "Client secret of the Azure app registration used with tenantId and clientId.")
    @ToString.Exclude
    @PluginProperty(group = "connection", secret = true)
    protected Property<String> clientSecret;

    @Schema(title = FederatedCredentialService.FEDERATED_TOKEN_TITLE, description = FederatedCredentialService.FEDERATED_TOKEN_DESCRIPTION)
    @ToString.Exclude
    @PluginProperty(group = "connection", secret = true)
    protected Property<String> federatedToken;

    @Schema(
        title = AzureProxies.PROXY_TITLE,
        description = AzureProxies.PROXY_DESCRIPTION,
        example = AzureProxies.PROXY_EXAMPLE
    )
    @PluginProperty(group = "connection")
    protected ProxyConfiguration proxy;

    protected Optional<HttpClient> proxyHttpClient(RunContext runContext)
        throws IllegalVariableEvaluationException {

        return AzureProxyService.httpClient(runContext, this.proxy);
    }

    protected String getEndpoint(RunContext runContext)
        throws IllegalVariableEvaluationException {

        return runContext.render(this.endpoint)
            .as(String.class)
            .orElseThrow(
                () -> new IllegalArgumentException(
                    "endpoint is required. Set it to your Azure AI Foundry project endpoint."
                )
            );
    }

    protected String getApiKey(RunContext runContext)
        throws IllegalVariableEvaluationException {

        return runContext.render(this.apiKey)
            .as(String.class)
            .orElse(null);
    }

    protected KeyCredential getKeyCredential(RunContext runContext)
        throws IllegalVariableEvaluationException {

        String key = getApiKey(runContext);
        if (key == null || key.isBlank()) {
            return null;
        }
        FederatedCredentialService.warnIfIgnored(runContext, federatedToken, "apiKey");
        return new KeyCredential(key);
    }

    protected TokenCredential getTokenCredential(RunContext runContext)
        throws IllegalVariableEvaluationException {

        return AiFoundryCredentials.tokenCredential(runContext, proxyHttpClient(runContext), tenantId, clientId, clientSecret, federatedToken);
    }
}
