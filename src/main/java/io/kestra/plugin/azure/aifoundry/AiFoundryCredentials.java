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
        String renderedTenantId = render(runContext, tenantId);
        String renderedClientId = render(runContext, clientId);
        String renderedClientSecret = render(runContext, clientSecret);
        String renderedFederatedToken = render(runContext, federatedToken);

        boolean hasTenantId = hasText(renderedTenantId);
        boolean hasClientId = hasText(renderedClientId);
        boolean hasClientSecret = hasText(renderedClientSecret);
        boolean hasFederatedToken = hasText(renderedFederatedToken);

        if (hasTenantId || hasClientId || hasClientSecret || hasFederatedToken) {
            if (!hasTenantId || !hasClientId || (!hasClientSecret && !hasFederatedToken)) {
                throw new IllegalArgumentException(
                    "tenantId, clientId, and either clientSecret or federatedToken must all be set to use service principal authentication."
                );
            }

            if (!hasClientSecret) {
                return FederatedCredentialService.credential(runContext, federatedToken, renderedTenantId, renderedClientId, httpClient);
            }

            var secretBuilder = new ClientSecretCredentialBuilder()
                .tenantId(renderedTenantId)
                .clientId(renderedClientId)
                .clientSecret(renderedClientSecret);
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
