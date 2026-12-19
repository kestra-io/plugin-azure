package io.kestra.plugin.azure.synapse;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import com.fasterxml.jackson.annotation.JsonIgnore;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.models.triggers.AbstractTrigger;
import io.kestra.core.models.triggers.PollingTriggerInterface;
import io.kestra.core.models.triggers.TriggerContext;
import io.kestra.core.models.triggers.TriggerEvaluationResult;
import io.kestra.core.models.triggers.TriggerOutput;
import io.kestra.core.models.triggers.TriggerService;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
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
@Schema(
    title = "Trigger a flow when an Azure Synapse SQL query returns rows",
    description = "Polls a T-SQL query on a Synapse dedicated or serverless SQL pool at the configured `interval` and starts an execution when it returns at least one row. "
        + "Each poll opens and closes its own connection, so avoid very short intervals. "
        + "The trigger keeps no state: while the query keeps returning rows, every poll starts an execution once the previous execution has finished. "
        + "Make the query exclude rows that were already handled, for example with a status column that the flow updates, or a timestamp condition."
)
@Plugin(
    examples = {
        @Example(
            title = "Start a flow when a query returns rows.",
            full = true,
            code = """
                id: synapse_trigger
                namespace: company.team

                triggers:
                  - id: new_orders
                    type: io.kestra.plugin.azure.synapse.Trigger
                    interval: PT5M
                    endpoint: "myworkspace.sql.azuresynapse.net"
                    database: sales
                    tenantId: "{{ secret('AZURE_TENANT_ID') }}"
                    clientId: "{{ secret('AZURE_CLIENT_ID') }}"
                    clientSecret: "{{ secret('AZURE_CLIENT_SECRET') }}"
                    sql: SELECT * FROM dbo.orders WHERE status = 'new'
                    fetchType: FETCH

                tasks:
                  - id: log
                    type: io.kestra.plugin.core.log.Log
                    message: "{{ trigger.size }} new orders"
                """
        )
    }
)
public class Trigger extends AbstractTrigger implements PollingTriggerInterface, TriggerOutput<Query.Output>, SynapseConnectionInterface {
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

    @Schema(
        title = "SQL query to poll",
        description = "A single T-SQL statement, rendered with flow variables before each poll."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> sql;

    @Schema(
        title = "Result fetching mode",
        description = "`FETCH` exposes all rows as `trigger.rows`, `FETCH_ONE` exposes the first row as `trigger.row`, `STORE` streams rows to internal storage and exposes `trigger.uri`. `NONE` is not allowed for a trigger."
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "main")
    private Property<FetchType> fetchType = Property.ofValue(FetchType.FETCH);

    @Schema(
        title = "JDBC fetch size",
        description = "Hint for the number of rows fetched per database round trip, only applied in `STORE` mode."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<@Min(1) @Max(100000) Integer> fetchSize = Property.ofValue(10000);

    @Schema(
        title = "Polling interval",
        description = "How often to run the query. Defaults to 60 seconds."
    )
    @Builder.Default
    @PluginProperty(group = "main")
    private final Duration interval = Duration.ofSeconds(60);

    @JsonIgnore
    @Builder.Default
    @Getter(AccessLevel.NONE)
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private final AtomicReference<Query> runningQuery = new AtomicReference<>();

    @JsonIgnore
    @Builder.Default
    @Getter(AccessLevel.NONE)
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private final AtomicBoolean isKilled = new AtomicBoolean(false);

    @Override
    public Optional<TriggerEvaluationResult> eval(ConditionContext conditionContext, TriggerContext context) throws Exception {
        var runContext = conditionContext.getRunContext();

        var rFetchType = runContext.render(fetchType).as(FetchType.class).orElse(FetchType.FETCH);
        if (rFetchType == FetchType.NONE) {
            throw new IllegalArgumentException("`fetchType` cannot be NONE for a trigger: use FETCH, FETCH_ONE or STORE");
        }

        var query = buildQuery();
        runningQuery.set(query);

        try {
            if (isKilled.get()) {
                return Optional.empty();
            }

            var output = query.run(runContext);

            if (output.getSize() == null || output.getSize() == 0L) {
                runContext.logger().info("The query returned no row, no execution is started");
                return Optional.empty();
            }

            runContext.logger().info("The query returned {} row(s), starting an execution", output.getSize());
            return Optional.of(TriggerService.generateEvaluationResult(this, conditionContext, output));
        } finally {
            runningQuery.set(null);
        }
    }

    @Override
    public void kill() {
        isKilled.set(true);
        var query = runningQuery.get();
        if (query != null) {
            query.kill();
        }
    }

    protected Query buildQuery() {
        return Query.builder()
            .id(getId())
            .type(Query.class.getName())
            .endpoint(endpoint)
            .database(database)
            .username(username)
            .password(password)
            .tenantId(tenantId)
            .clientId(clientId)
            .clientSecret(clientSecret)
            .pemCertificate(pemCertificate)
            .sql(sql)
            .fetchType(fetchType)
            .fetchSize(fetchSize)
            .build();
    }
}