package io.kestra.plugin.azure.synapse;

import java.io.BufferedOutputStream;
import java.net.URI;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;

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
    title = "Execute a single SQL query against Azure Synapse Analytics",
    description = "Runs one T-SQL statement on a Synapse dedicated or serverless SQL pool over JDBC and returns results according to `fetchType` "
        + "(`FETCH`, `FETCH_ONE`, `STORE`, or `NONE`). Authenticate with Microsoft Entra ID or with a SQL username and password. "
        + "If the statement produces several result sets, only the first one is read."
)
@Plugin(
    examples = {
        @Example(
            title = "Run a query on a dedicated SQL pool with a Microsoft Entra ID service principal.",
            full = true,
            code = """
                id: synapse_query
                namespace: company.team

                tasks:
                  - id: query
                    type: io.kestra.plugin.azure.synapse.Query
                    endpoint: "myworkspace.sql.azuresynapse.net"
                    database: sales
                    tenantId: "{{ secret('AZURE_TENANT_ID') }}"
                    clientId: "{{ secret('AZURE_CLIENT_ID') }}"
                    clientSecret: "{{ secret('AZURE_CLIENT_SECRET') }}"
                    sql: SELECT TOP 100 * FROM dbo.orders
                    fetchType: FETCH
                """
        ),
        @Example(
            title = "Fetch a single row with SQL authentication.",
            full = true,
            code = """
                id: synapse_query_sql_auth
                namespace: company.team

                tasks:
                  - id: query
                    type: io.kestra.plugin.azure.synapse.Query
                    endpoint: "myworkspace.sql.azuresynapse.net"
                    database: sales
                    username: "{{ secret('SYNAPSE_USERNAME') }}"
                    password: "{{ secret('SYNAPSE_PASSWORD') }}"
                    sql: SELECT MAX(order_date) AS last_order FROM dbo.orders
                    fetchType: FETCH_ONE
                """
        )
    },
    metrics = {
        @Metric(name = "fetch.size", type = Counter.TYPE, unit = "rows", description = "The number of fetched or stored rows.")
    }
)
public class Query extends AbstractSynapse<Query.Output> {
    @Schema(
        title = "SQL statement to execute",
        description = "A single T-SQL statement, rendered with flow variables before execution."
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> sql;

    @Schema(
        title = "Result fetching mode",
        description = "`FETCH` returns all rows, `FETCH_ONE` returns the first row only, `STORE` streams rows to internal storage in ION format, `NONE` returns no rows."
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

        try (var statement = connection.createStatement()) {
            trackStatement(statement);
            return execute(runContext, statement, rSql, rFetchType, rFetchSize);
        }
    }

    static Output execute(RunContext runContext, Statement statement, String sql, FetchType fetchType, int fetchSize) throws Exception {
        if (fetchType == FetchType.STORE) {
            statement.setFetchSize(fetchSize);
        }

        var hasResultSet = statement.execute(sql);
        var updateCount = 0L;

        while (!hasResultSet) {
            var count = statement.getUpdateCount();
            if (count == -1) {
                break;
            }
            updateCount += count;
            hasResultSet = statement.getMoreResults();
        }

        if (!hasResultSet) {
            runContext.logger().info("Executed statement, {} row(s) affected", updateCount);
            return Output.builder().updateCount(updateCount).build();
        }

        Output output;
        try (var rs = statement.getResultSet()) {
            output = fetch(runContext, rs, fetchType);
        }

        if (output.getSize() != null) {
            runContext.metric(Counter.of("fetch.size", output.getSize()));
        }

        return output;
    }

    private static Output fetch(RunContext runContext, ResultSet rs, FetchType fetchType) throws Exception {
        return switch (fetchType) {
            case FETCH_ONE -> fetchOne(rs);
            case FETCH -> fetchAll(rs);
            case STORE -> store(runContext, rs);
            case NONE -> Output.builder().build();
        };
    }

    private static Output fetchOne(ResultSet rs) throws Exception {
        if (rs.next()) {
            return Output.builder().row(SynapseCellConverter.mapRow(rs)).size(1L).build();
        }
        return Output.builder().size(0L).build();
    }

    private static Output fetchAll(ResultSet rs) throws Exception {
        var rows = new ArrayList<Map<String, Object>>();
        while (rs.next()) {
            rows.add(SynapseCellConverter.mapRow(rs));
        }
        return Output.builder().rows(rows).size((long) rows.size()).build();
    }

    private static Output store(RunContext runContext, ResultSet rs) throws Exception {
        var file = runContext.workingDir().createTempFile(".ion");
        var count = 0L;

        try (var output = new BufferedOutputStream(Files.newOutputStream(file))) {
            while (rs.next()) {
                FileSerde.write(output, SynapseCellConverter.mapRow(rs));
                count++;
            }
        }

        return Output.builder().uri(runContext.storage().putFile(file.toFile())).size(count).build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "First row of fetched data", description = "Only populated when `fetchType` is `FETCH_ONE`.")
        private final Map<String, Object> row;

        @Schema(title = "All fetched rows", description = "Only populated when `fetchType` is `FETCH`.")
        private final List<Map<String, Object>> rows;

        @Schema(title = "URI of the stored results in internal storage", description = "Only populated when `fetchType` is `STORE`; rows are stored in ION format.")
        private final URI uri;

        @Schema(title = "Number of rows fetched or stored", description = "Populated when `fetchType` is `FETCH`, `FETCH_ONE` or `STORE`.")
        private final Long size;

        @Schema(title = "Rows affected", description = "Populated when the statement did not return a result set, for example INSERT, UPDATE, DELETE or DDL.")
        private final Long updateCount;
    }
}