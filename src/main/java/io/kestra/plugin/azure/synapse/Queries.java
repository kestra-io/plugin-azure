package io.kestra.plugin.azure.synapse;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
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
    title = "Execute multiple SQL statements against Azure Synapse Analytics",
    description = "Runs several T-SQL statements one after the other on a single connection to a Synapse dedicated or serverless SQL pool. "
        + "Statements are separated by semicolons; semicolons inside strings, comments, bracketed identifiers and `BEGIN ... END` or `TRY ... CATCH` blocks do not split a statement. "
        + "Each statement returns its own result according to `fetchType`, in execution order. Execution stops at the first failing statement. "
        + "`GO` is a client tool separator and is not supported."
)
@Plugin(
    examples = {
        @Example(
            title = "Run several statements on a serverless SQL pool and store each result.",
            full = true,
            code = """
                id: synapse_queries
                namespace: company.team

                tasks:
                  - id: queries
                    type: io.kestra.plugin.azure.synapse.Queries
                    endpoint: "myworkspace-ondemand.sql.azuresynapse.net"
                    database: lake
                    tenantId: "{{ secret('AZURE_TENANT_ID') }}"
                    clientId: "{{ secret('AZURE_CLIENT_ID') }}"
                    clientSecret: "{{ secret('AZURE_CLIENT_SECRET') }}"
                    sql: |
                      SELECT COUNT(*) AS n FROM OPENROWSET(BULK 'https://acct.dfs.core.windows.net/data/*.parquet', FORMAT = 'PARQUET') AS r;
                      SELECT 1;
                    fetchType: STORE
                """
        ),
        @Example(
            title = "Update rows and read the result back on a dedicated SQL pool with SQL authentication.",
            full = true,
            code = """
                id: synapse_queries_sql_auth
                namespace: company.team

                tasks:
                  - id: queries
                    type: io.kestra.plugin.azure.synapse.Queries
                    endpoint: "myworkspace.sql.azuresynapse.net"
                    database: sales
                    username: "{{ secret('SYNAPSE_USERNAME') }}"
                    password: "{{ secret('SYNAPSE_PASSWORD') }}"
                    sql: |
                      UPDATE dbo.orders SET status = 'processed' WHERE status = 'new';
                      SELECT COUNT(*) AS processed FROM dbo.orders WHERE status = 'processed';
                    fetchType: FETCH
                """
        )
    },
    metrics = {
        @Metric(name = "fetch.size", type = Counter.TYPE, unit = "rows", description = "The number of fetched or stored rows, summed over all statements.")
    }
)
public class Queries extends AbstractSynapse<Queries.Output> {
    @Schema(
        title = "SQL statements to execute",
        description = "One or more T-SQL statements separated by semicolons, rendered with flow variables before execution."
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> sql;

    @Schema(
        title = "Result fetching mode",
        description = "Applied to every statement: `FETCH` returns all rows, `FETCH_ONE` returns the first row only, `STORE` streams rows to internal storage in ION format, `NONE` returns no rows."
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "main")
    protected Property<FetchType> fetchType = Property.ofValue(FetchType.NONE);

    @Schema(
        title = "JDBC fetch size",
        description = "Hint for the number of rows fetched per database round trip, only applied in `STORE` mode."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    protected Property<@Min(1) @Max(100000) Integer> fetchSize = Property.ofValue(10000);

    @Override
    protected Output run(RunContext runContext, Connection connection) throws Exception {
        var rSql = runContext.render(sql).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("`sql` is required"));
        var rFetchType = runContext.render(fetchType).as(FetchType.class).orElse(FetchType.NONE);
        var rFetchSize = runContext.render(fetchSize).as(Integer.class).orElse(10000);

        var statements = SqlSplitter.split(rSql);
        if (statements.isEmpty()) {
            throw new IllegalArgumentException("`sql` must contain at least one statement");
        }

        var outputs = new ArrayList<Query.Output>(statements.size());
        for (var i = 0; i < statements.size(); i++) {
            runContext.logger().info("Executing statement {}/{}", i + 1, statements.size());

            try (var statement = connection.createStatement()) {
                trackStatement(statement);
                outputs.add(Query.execute(runContext, statement, statements.get(i), rFetchType, rFetchSize));
            } catch (SQLException e) {
                throw new SQLException(
                    "Statement " + (i + 1) + " of " + statements.size() + " failed: " + e.getMessage(),
                    e.getSQLState(),
                    e.getErrorCode(),
                    e
                );
            }
        }

        return Output.builder().outputs(outputs).build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Result of each statement",
            description = "One entry per executed statement, in execution order, with the same fields as the `Query` task output."
        )
        private final List<Query.Output> outputs;
    }
}