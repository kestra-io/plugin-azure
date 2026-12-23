package io.kestra.plugin.azure.auth;

import java.time.OffsetDateTime;
import java.util.Collections;
import java.util.List;

import com.azure.core.credential.*;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.common.EncryptedString;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.azure.shared.AbstractAzureIdentityConnection;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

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
                id: azure_get_token
                namespace: company.team

                tasks:
                  - id: get_access_token
                    type: io.kestra.plugin.azure.auth.OauthAccessToken
                    tenantId: "{{ secret('SERVICE_PRINCIPAL_TENANT_ID') }}"
                    clientId: "{{ secret('SERVICE_PRINCIPAL_CLIENT_ID') }}"
                    clientSecret: "{{ secret('SERVICE_PRINCIPAL_CLIENT_SECRET') }}"
                """
        ),
        @Example(
            title = "Authenticate with a Kestra Enterprise OIDC token (workload identity federation, Kestra Enterprise 2.1+), no stored client secret.",
            full = true,
            code = """
                id: azure_get_token_federated
                namespace: company.team

                tasks:
                  - id: get_access_token
                    type: io.kestra.plugin.azure.auth.OauthAccessToken
                    tenantId: "{{ secret('SERVICE_PRINCIPAL_TENANT_ID') }}"
                    clientId: "{{ secret('SERVICE_PRINCIPAL_CLIENT_ID') }}"
                    federatedToken: "{{ oidcToken(audience='api://AzureADTokenExchange') }}"
                """
        )
    }
)
@Schema(
    title = "Request Azure AD access token",
    description = "Fetches an access token using the configured tenant/client credentials. Defaults scopes to https://management.azure.com/.default and returns the token encrypted in outputs."
)
public class OauthAccessToken extends AbstractAzureIdentityConnection implements RunnableTask<OauthAccessToken.Output> {
    @Schema(title = "OAuth scopes", description = "Space-separated scopes sent to Azure AD; defaults to https://management.azure.com/.default")
    @Builder.Default
    Property<List<String>> scopes = Property.ofValue(Collections.singletonList("https://management.azure.com/.default"));

    @Override
    public Output run(RunContext runContext) throws Exception {
        TokenCredential credential = this.credentials(runContext);

        TokenRequestContext requestContext = new TokenRequestContext();
        requestContext.setScopes(runContext.render(scopes).asList(String.class));

        runContext.logger().info("Retrieve access token.");
        AccessToken accessToken = credential.getTokenSync(requestContext);

        runContext.logger().info("Successfully retrieved access token.");

        var output = AccessTokenOutput.builder()
            .expirationTime(accessToken.getExpiresAt())
            .scopes(requestContext.getScopes())
            .tokenValue(EncryptedString.from(accessToken.getToken(), runContext));

        return Output
            .builder()
            .accessToken(output.build())
            .build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @NotNull
        @Schema(title = "OAuth access token payload")
        private final AccessTokenOutput accessToken;
    }

    @Builder
    @Getter
    public static class AccessTokenOutput {
        List<String> scopes;

        @Schema(
            title = "OAuth access token value",
            description = "Will be automatically encrypted and decrypted in the outputs if encryption is configured"
        )
        EncryptedString tokenValue;

        OffsetDateTime expirationTime;
    }
}
