package io.kestra.plugin.azure.synapse;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Properties;
import java.util.regex.Pattern;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;
import com.azure.core.credential.TokenRequestContext;
import com.azure.identity.ClientCertificateCredentialBuilder;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.identity.DefaultAzureCredentialBuilder;

final class SynapseConnection {
    static final String ENTRA_SCOPE = "https://database.windows.net/.default";

    private static final int PORT = 1433;
    private static final int MAX_HOST_LENGTH = 253;
    private static final Duration TOKEN_TIMEOUT = Duration.ofSeconds(60);
    private static final Pattern HOST = Pattern.compile("[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?(\\.[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?)*");

    enum Authentication {
        SQL,
        ENTRA_ID
    }

    private SynapseConnection() {
    }

    static String buildJdbcUrl(String endpoint) {
        if (endpoint == null || endpoint.length() > MAX_HOST_LENGTH || !HOST.matcher(endpoint).matches()) {
            throw new IllegalArgumentException(
                "Invalid endpoint '" + endpoint + "': provide only the host name, for example `myworkspace.sql.azuresynapse.net` "
                    + "(dedicated pool) or `myworkspace-ondemand.sql.azuresynapse.net` (serverless pool), without scheme, port or path."
            );
        }

        return "jdbc:sqlserver://" + endpoint + ":" + PORT;
    }

    static Authentication resolveAuthentication(
        String username,
        String password,
        String tenantId,
        String clientId,
        String clientSecret,
        String pemCertificate) {
        var sql = isSet(username) || isSet(password);
        var entra = isSet(tenantId) || isSet(clientId) || isSet(clientSecret) || isSet(pemCertificate);

        if (sql && entra) {
            throw new IllegalArgumentException(
                "Both SQL authentication (username, password) and Microsoft Entra ID (tenantId, clientId, clientSecret, pemCertificate) "
                    + "properties are set. Keep only one of the two sets of properties."
            );
        }

        if (sql) {
            if (!isSet(username) || !isSet(password)) {
                throw new IllegalArgumentException("SQL authentication requires both `username` and `password`.");
            }
            return Authentication.SQL;
        }

        if ((isSet(clientSecret) || isSet(pemCertificate)) && (!isSet(tenantId) || !isSet(clientId))) {
            throw new IllegalArgumentException(
                "Service principal authentication requires `tenantId` and `clientId` together with `clientSecret` or `pemCertificate`."
            );
        }

        return Authentication.ENTRA_ID;
    }

    static Properties buildConnectionProperties(String database, String username, String password, String accessToken) {
        var properties = new Properties();
        properties.setProperty("databaseName", database);
        properties.setProperty("encrypt", "true");
        properties.setProperty("trustServerCertificate", "false");
        properties.setProperty("loginTimeout", "30");

        if (accessToken != null) {
            properties.setProperty("accessToken", accessToken);
        } else {
            properties.setProperty("user", username);
            properties.setProperty("password", password);
        }

        return properties;
    }

    static TokenCredential tokenCredential(String tenantId, String clientId, String clientSecret, String pemCertificate) {
        if (isSet(clientSecret)) {
            return new ClientSecretCredentialBuilder()
                .tenantId(tenantId)
                .clientId(clientId)
                .clientSecret(clientSecret)
                .build();
        }

        if (isSet(pemCertificate)) {
            return new ClientCertificateCredentialBuilder()
                .tenantId(tenantId)
                .clientId(clientId)
                .pemCertificate(new ByteArrayInputStream(pemCertificate.getBytes(StandardCharsets.UTF_8)))
                .build();
        }

        var builder = new DefaultAzureCredentialBuilder();
        if (isSet(tenantId)) {
            builder.tenantId(tenantId);
        }
        return builder.build();
    }

    static String accessToken(TokenCredential credential) {
        AccessToken token;
        try {
            token = credential.getToken(new TokenRequestContext().addScopes(ENTRA_SCOPE)).block(TOKEN_TIMEOUT);
        } catch (RuntimeException e) {
            throw new IllegalStateException(
                "Could not get a Microsoft Entra ID access token for Synapse SQL: " + e.getMessage()
                    + ". Check the service principal credentials, or that a managed identity or Azure CLI login is available on the worker.",
                e
            );
        }

        if (token == null || token.getToken() == null) {
            throw new IllegalStateException(
                "Microsoft Entra ID returned no access token for scope " + ENTRA_SCOPE
                    + ". Check that the identity is allowed to sign in to Azure SQL / Synapse SQL."
            );
        }
        return token.getToken();
    }

    private static boolean isSet(String value) {
        return value != null && !value.isBlank();
    }
}