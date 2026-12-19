package io.kestra.plugin.azure.synapse;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.microsoft.sqlserver.jdbc.SQLServerDriver;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Output;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.AccessLevel;
import lombok.Builder;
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
public abstract class AbstractSynapse<T extends Output> extends Task implements RunnableTask<T>, SynapseConnectionInterface {
    @Schema(
        title = "Synapse SQL endpoint",
        description = "Host name of the Synapse SQL endpoint, without scheme, port or path: `<workspace>.sql.azuresynapse.net` for a dedicated SQL pool "
            + "or `<workspace>-ondemand.sql.azuresynapse.net` for a serverless SQL pool. The connection always uses port 1433 with TLS enabled."
    )
    @NotNull
    @PluginProperty(group = "connection")
    private Property<String> endpoint;

    @Schema(
        title = "Database name",
        description = "Name of the dedicated SQL pool, or of the database to query on a serverless SQL pool."
    )
    @NotNull
    @PluginProperty(group = "connection")
    private Property<String> database;

    @Schema(
        title = "SQL authentication username",
        description = "Used together with `password` for SQL authentication. Leave `username` and `password` unset to authenticate with Microsoft Entra ID."
    )
    @PluginProperty(group = "connection")
    private Property<String> username;

    @Schema(
        title = "SQL authentication password",
        description = "Used together with `username` for SQL authentication."
    )
    @PluginProperty(secret = true, group = "connection")
    @ToString.Exclude
    private Property<String> password;

    @Schema(
        title = "Azure AD tenant ID (GUID)",
        description = "Used with `clientId` and `clientSecret` or `pemCertificate` for service principal authentication. "
            + "When set alone, restricts the default Azure credential chain to this tenant."
    )
    @PluginProperty(group = "connection")
    private Property<String> tenantId;

    @Schema(
        title = "Client ID of the Azure AD application",
        description = "Application (client) ID used for service principal authentication."
    )
    @PluginProperty(group = "connection")
    private Property<String> clientId;

    @Schema(
        title = "Client secret for the Azure AD application",
        description = "Secret value associated with the client ID; store it in a Kestra secret."
    )
    @PluginProperty(secret = true, group = "connection")
    @ToString.Exclude
    private Property<String> clientSecret;

    @Schema(
        title = "PEM-encoded certificate content for client authentication",
        description = "PEM text for certificate-based service principal authentication; alternative to `clientSecret`."
    )
    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    private Property<String> pemCertificate;

    @JsonIgnore
    @Builder.Default
    @Getter(AccessLevel.NONE)
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private final AtomicReference<Runnable> killable = new AtomicReference<>();

    @JsonIgnore
    @Builder.Default
    @Getter(AccessLevel.NONE)
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private final AtomicBoolean isKilled = new AtomicBoolean(false);

    @JsonIgnore
    @Builder.Default
    @Getter(AccessLevel.NONE)
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private final AtomicReference<Statement> runningStatement = new AtomicReference<>();

    @Override
    public T run(RunContext runContext) throws Exception {
        var logger = runContext.logger();

        var rEndpoint = runContext.render(endpoint).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("`endpoint` is required, for example `myworkspace.sql.azuresynapse.net`"));
        var rDatabase = runContext.render(database).as(String.class)
            .filter(value -> !value.isBlank())
            .orElseThrow(() -> new IllegalArgumentException("`database` is required: set the dedicated SQL pool name or the serverless database name"));
        var rUsername = runContext.render(username).as(String.class).orElse(null);
        var rPassword = runContext.render(password).as(String.class).orElse(null);
        var rTenantId = runContext.render(tenantId).as(String.class).orElse(null);
        var rClientId = runContext.render(clientId).as(String.class).orElse(null);
        var rClientSecret = runContext.render(clientSecret).as(String.class).orElse(null);
        var rPemCertificate = runContext.render(pemCertificate).as(String.class).orElse(null);

        var rUrl = SynapseConnection.buildJdbcUrl(rEndpoint);
        var authentication = SynapseConnection.resolveAuthentication(rUsername, rPassword, rTenantId, rClientId, rClientSecret, rPemCertificate);

        String rAccessToken = null;
        if (authentication == SynapseConnection.Authentication.ENTRA_ID) {
            logger.info("Authenticating to Synapse SQL with Microsoft Entra ID");
            rAccessToken = entraAccessToken(rTenantId, rClientId, rClientSecret, rPemCertificate);
        } else {
            logger.info("Authenticating to Synapse SQL with SQL authentication");
        }

        var properties = SynapseConnection.buildConnectionProperties(rDatabase, rUsername, rPassword, rAccessToken);

        try (var connection = openConnection(rUrl, properties)) {
            killable.set(() -> cancelAndClose(logger, connection));
            if (isKilled.get()) {
                throw new IllegalStateException("The task was killed before the Synapse SQL connection was ready");
            }

            return run(runContext, connection);
        } finally {
            killable.set(null);
            runningStatement.set(null);
        }
    }

    protected abstract T run(RunContext runContext, Connection connection) throws Exception;

    protected void trackStatement(Statement statement) {
        runningStatement.set(statement);
    }

    @Override
    public void kill() {
        if (isKilled.compareAndSet(false, true)) {
            var runnable = killable.get();
            if (runnable != null) {
                runnable.run();
            }
        }
    }

    Connection openConnection(String url, Properties properties) throws SQLException {
        var connection = new SQLServerDriver().connect(url, properties);
        if (connection == null) {
            throw new SQLException("The Microsoft JDBC driver did not accept the connection URL " + url);
        }
        return connection;
    }

    String entraAccessToken(String tenantId, String clientId, String clientSecret, String pemCertificate) {
        return SynapseConnection.accessToken(SynapseConnection.tokenCredential(tenantId, clientId, clientSecret, pemCertificate));
    }

    private void cancelAndClose(Logger logger, Connection connection) {
        try {
            var statement = runningStatement.get();
            if (statement != null && !statement.isClosed()) {
                statement.cancel();
            }
        } catch (Exception e) {
            logger.warn("Failed to cancel the running Synapse SQL statement: {}", e.getMessage());
        }

        try {
            if (!connection.isClosed()) {
                connection.close();
            }
        } catch (Exception e) {
            logger.warn("Failed to close the Synapse SQL connection: {}", e.getMessage());
        }
    }
}