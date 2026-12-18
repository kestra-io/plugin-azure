package io.kestra.plugin.azure.aifoundry;

import java.util.Optional;

import com.azure.core.credential.TokenCredential;
import com.azure.core.http.HttpClient;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.identity.DefaultAzureCredentialBuilder;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.azure.shared.AzureProxyService;
import io.kestra.plugin.azure.shared.FederatedCredentialService;

final class AiFoundryCredentials {
    private AiFoundryCredentials() {
    }

    static TokenCredential tokenCredential(
        RunContext runContext,
        Optional<HttpClient> httpClient,
        Property<String> tenantId,
        Property<String> clientId,
        Property<String> clientSecret,
        Property<String> federatedToken) throws IllegalVariableEvaluationException {
        var rTenantId = render(runContext, tenantId);
        var rClientId = render(runContext, clientId);
        var rClientSecret = render(runContext, clientSecret);

        var hasTenantId = hasText(rTenantId);
        var hasClientId = hasText(rClientId);
        var hasClientSecret = hasText(rClientSecret);
        // A set but blank federatedToken is rejected by the credential service, never a silent fallback.
        var hasFederatedToken = federatedToken != null;

        if (hasTenantId || hasClientId || hasClientSecret || hasFederatedToken) {
            if (!hasTenantId || !hasClientId || (!hasClientSecret && !hasFederatedToken)) {
                throw new IllegalArgumentException(
                    "Set tenantId, clientId, and clientSecret or federatedToken to use service principal authentication."
                );
            }

            if (!hasClientSecret) {
                return FederatedCredentialService.credential(runContext, federatedToken, rTenantId, rClientId, httpClient);
            }

            FederatedCredentialService.warnIfIgnored(runContext, federatedToken, "clientSecret");
            var secretBuilder = new ClientSecretCredentialBuilder()
                .tenantId(rTenantId)
                .clientId(rClientId)
                .clientSecret(rClientSecret);
            httpClient.ifPresent(client -> secretBuilder.httpClient(client).retryPolicy(AzureProxyService.credentialRetryPolicy()));
            return secretBuilder.build();
        }

        var defaultBuilder = new DefaultAzureCredentialBuilder();
        httpClient.ifPresent(defaultBuilder::httpClient);
        return defaultBuilder.build();
    }

    private static String render(RunContext runContext, Property<String> property)
        throws IllegalVariableEvaluationException {

        return runContext.render(property).as(String.class).orElse(null);
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}
