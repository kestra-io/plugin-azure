package io.kestra.plugin.azure.synapse;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;

import jakarta.inject.Inject;
import lombok.AccessLevel;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@KestraTest
class QueryTest {
    private static final String SQL = "SELECT id, name FROM dbo.orders";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldReturnNoRowsAndReadNothingForNone() throws Exception {
        var rs = resultSet(new String[] { "id", "name" }, new Object[] { 1, "alice" });
        var connection = connectionReturning(statementWithResultSet(SQL, rs));

        var output = query(FetchType.NONE).run(runContextFactory.of(), connection);

        assertThat(output.getSize(), is(nullValue()));
        assertThat(output.getRows(), is(nullValue()));
        assertThat(output.getRow(), is(nullValue()));
        verify(rs, never()).next();
    }

    @Test
    void shouldReturnTheFirstRowForFetchOne() throws Exception {
        var rs = resultSet(new String[] { "id", "name" }, new Object[] { 1, "alice" }, new Object[] { 2, "bob" });
        var connection = connectionReturning(statementWithResultSet(SQL, rs));

        var output = query(FetchType.FETCH_ONE).run(runContextFactory.of(), connection);

        assertThat(output.getRow(), is(Map.of("id", 1, "name", "alice")));
        assertThat(output.getSize(), is(1L));
    }

    @Test
    void shouldReturnSizeZeroForFetchOneWithoutRows() throws Exception {
        var rs = resultSet(new String[] { "id", "name" });
        var connection = connectionReturning(statementWithResultSet(SQL, rs));

        var output = query(FetchType.FETCH_ONE).run(runContextFactory.of(), connection);

        assertThat(output.getRow(), is(nullValue()));
        assertThat(output.getSize(), is(0L));
    }

    @Test
    void shouldReturnAllRowsForFetch() throws Exception {
        var rs = resultSet(new String[] { "id", "name" }, new Object[] { 1, "alice" }, new Object[] { 2, null });
        var connection = connectionReturning(statementWithResultSet(SQL, rs));

        var output = query(FetchType.FETCH).run(runContextFactory.of(), connection);

        assertThat(output.getSize(), is(2L));
        assertThat(output.getRows().get(0).get("name"), is("alice"));
        assertThat(output.getRows().get(1).get("name"), is(nullValue()));
        assertThat(output.getRows().get(1).keySet(), contains("id", "name"));
    }

    @Test
    void shouldStoreRowsInInternalStorageAsIon() throws Exception {
        var rs = resultSet(new String[] { "id", "name" }, new Object[] { 1, "alice" }, new Object[] { 2, "bob" });
        var connection = connectionReturning(statementWithResultSet(SQL, rs));
        var runContext = runContextFactory.of();

        var output = query(FetchType.STORE).run(runContext, connection);

        assertThat(output.getUri(), is(notNullValue()));
        assertThat(output.getSize(), is(2L));

        try (var input = runContext.storage().getFile(output.getUri())) {
            var stored = FileSerde.readAll(input).collectList().block();

            assertThat(stored.size(), is(2));
            assertThat(((Map<?, ?>) stored.get(0)).get("name"), is("alice"));
            assertThat(((Map<?, ?>) stored.get(1)).get("name"), is("bob"));
        }
    }

    @Test
    void shouldApplyFetchSizeOnlyWhenStoring() throws Exception {
        var storeStatement = statementWithResultSet(SQL, resultSet(new String[] { "id", "name" }));
        query(FetchType.STORE, 500).run(runContextFactory.of(), connectionReturning(storeStatement));
        verify(storeStatement).setFetchSize(500);

        var fetchStatement = statementWithResultSet(SQL, resultSet(new String[] { "id", "name" }));
        query(FetchType.FETCH, 500).run(runContextFactory.of(), connectionReturning(fetchStatement));
        verify(fetchStatement, never()).setFetchSize(anyInt());
    }

    @Test
    void shouldReturnTheUpdateCountWhenThereIsNoResultSet() throws Exception {
        var statement = mock(Statement.class);
        when(statement.execute(SQL)).thenReturn(false);
        when(statement.getUpdateCount()).thenReturn(3, -1);

        var output = query(FetchType.FETCH).run(runContextFactory.of(), connectionReturning(statement));

        assertThat(output.getUpdateCount(), is(3L));
        assertThat(output.getRows(), is(nullValue()));
    }

    @Test
    void shouldSkipLeadingUpdateCountsToReachTheResultSet() throws Exception {
        var rs = resultSet(new String[] { "id", "name" }, new Object[] { 1, "alice" });
        var statement = mock(Statement.class);
        when(statement.execute(SQL)).thenReturn(false);
        when(statement.getUpdateCount()).thenReturn(2);
        when(statement.getMoreResults()).thenReturn(true);
        when(statement.getResultSet()).thenReturn(rs);

        var output = query(FetchType.FETCH).run(runContextFactory.of(), connectionReturning(statement));

        assertThat(output.getRows().size(), is(1));
        assertThat(output.getUpdateCount(), is(nullValue()));
    }

    @Test
    void shouldCloseTheStatementAndTheResultSet() throws Exception {
        var rs = resultSet(new String[] { "id", "name" }, new Object[] { 1, "alice" });
        var statement = statementWithResultSet(SQL, rs);

        query(FetchType.FETCH).run(runContextFactory.of(), connectionReturning(statement));

        verify(rs).close();
        verify(statement).close();
    }

    @Test
    void shouldCloseTheStatementWhenExecutionFails() throws Exception {
        var statement = mock(Statement.class);
        when(statement.execute(SQL)).thenThrow(new java.sql.SQLException("Invalid object name 'dbo.orders'"));

        var exception = assertThrows(
            java.sql.SQLException.class,
            () -> query(FetchType.FETCH).run(runContextFactory.of(), connectionReturning(statement))
        );

        assertThat(exception.getMessage(), containsString("Invalid object name"));
        verify(statement).close();
    }

    @Test
    void shouldFailWhenSqlIsMissing() {
        var task = Query.builder().id("query").type(Query.class.getName()).build();

        var exception = assertThrows(
            IllegalArgumentException.class,
            () -> task.run(runContextFactory.of(), mock(Connection.class))
        );

        assertThat(exception.getMessage(), containsString("`sql` is required"));
    }

    @Test
    void shouldRenderSqlAndRunEndToEndOverAFakeConnection() throws Exception {
        var statement = mock(Statement.class);
        when(statement.execute("SELECT 2 AS n")).thenReturn(false);
        when(statement.getUpdateCount()).thenReturn(-1);
        var task = fakeQuery("SELECT {{ 1 + 1 }} AS n");
        when(task.connection.createStatement()).thenReturn(statement);

        task.run(runContextFactory.of());

        verify(statement).execute("SELECT 2 AS n");
        verify(task.connection).close();
    }

    @Test
    void shouldCancelTheRunningStatementWhenKilled() throws Exception {
        var statement = mock(Statement.class);
        var task = fakeQuery("{{ 'SELECT 1' }}");
        when(task.connection.createStatement()).thenReturn(statement);
        when(statement.getUpdateCount()).thenReturn(-1);
        when(statement.execute("SELECT 1")).thenAnswer(invocation ->
        {
            task.kill();
            return false;
        });

        task.run(runContextFactory.of());

        verify(statement).cancel();
    }

    private Query query(FetchType fetchType) {
        return query(fetchType, 10000);
    }

    private Query query(FetchType fetchType, int fetchSize) {
        return Query.builder()
            .id("query")
            .type(Query.class.getName())
            .sql(Property.ofValue(SQL))
            .fetchType(Property.ofValue(fetchType))
            .fetchSize(Property.ofValue(fetchSize))
            .build();
    }

    private FakeQuery fakeQuery(String sql) {
        return FakeQuery.builder()
            .id("fake-query")
            .type(FakeQuery.class.getName())
            .endpoint(Property.ofValue("myworkspace.sql.azuresynapse.net"))
            .database(Property.ofValue("sales"))
            .username(Property.ofValue("alice"))
            .password(Property.ofValue("s3cret"))
            .sql(Property.ofExpression(sql))
            .fetchType(Property.ofValue(FetchType.NONE))
            .build();
    }

    private static Connection connectionReturning(Statement statement) throws Exception {
        var connection = mock(Connection.class);
        when(connection.createStatement()).thenReturn(statement);
        return connection;
    }

    private static Statement statementWithResultSet(String sql, ResultSet rs) throws Exception {
        var statement = mock(Statement.class);
        when(statement.execute(sql)).thenReturn(true);
        when(statement.getResultSet()).thenReturn(rs);
        return statement;
    }

    private static ResultSet resultSet(String[] columns, Object[]... rows) throws Exception {
        var rs = mock(ResultSet.class);
        var metaData = mock(ResultSetMetaData.class);
        var cursor = new AtomicInteger(-1);

        when(rs.getMetaData()).thenReturn(metaData);
        when(metaData.getColumnCount()).thenReturn(columns.length);
        for (var i = 0; i < columns.length; i++) {
            when(metaData.getColumnLabel(i + 1)).thenReturn(columns[i]);
        }
        when(rs.next()).thenAnswer(invocation -> cursor.incrementAndGet() < rows.length);
        when(rs.getObject(anyInt())).thenAnswer(invocation -> rows[cursor.get()][(int) invocation.getArgument(0) - 1]);

        return rs;
    }

    @SuperBuilder
    @ToString
    @EqualsAndHashCode
    @Getter
    @NoArgsConstructor
    public static class FakeQuery extends Query {
        @Getter(AccessLevel.NONE)
        @ToString.Exclude
        @EqualsAndHashCode.Exclude
        private final Connection connection = mock(Connection.class);

        @Override
        Connection openConnection(String url, Properties properties) {
            return connection;
        }
    }
}