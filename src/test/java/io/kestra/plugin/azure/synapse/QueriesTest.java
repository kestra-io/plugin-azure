package io.kestra.plugin.azure.synapse;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;
import lombok.AccessLevel;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@KestraTest
class QueriesTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldExecuteEachStatementInOrderOnTheSameConnection() throws Exception {
        var first = JdbcMocks.statementWithResultSet("SELECT 42 AS n", JdbcMocks.resultSet(new String[] { "n" }, new Object[] { 42 }));
        var second = JdbcMocks.statementWithResultSet("SELECT 1", JdbcMocks.resultSet(new String[] { "one" }, new Object[] { 1 }));
        var connection = JdbcMocks.connectionReturning(first, second);

        var output = queries("SELECT 42 AS n; SELECT 1;", FetchType.FETCH).run(runContextFactory.of(), connection);

        InOrder order = inOrder(first, second);
        order.verify(first).execute("SELECT 42 AS n");
        order.verify(second).execute("SELECT 1");
        verify(connection, times(2)).createStatement();
        assertThat(output.getOutputs().size(), is(2));
        assertThat(output.getOutputs().get(0).getRows().get(0).get("n"), is(42));
        assertThat(output.getOutputs().get(1).getRows().get(0).get("one"), is(1));
    }

    @Test
    void shouldReturnUpdateCountsForStatementsWithoutResultSet() throws Exception {
        var update = JdbcMocks.statementWithUpdateCount("UPDATE dbo.orders SET status = 'done'", 5);
        var select = JdbcMocks.statementWithResultSet("SELECT COUNT(*) AS n FROM dbo.orders", JdbcMocks.resultSet(new String[] { "n" }, new Object[] { 5 }));
        var connection = JdbcMocks.connectionReturning(update, select);

        var output = queries("UPDATE dbo.orders SET status = 'done'; SELECT COUNT(*) AS n FROM dbo.orders", FetchType.FETCH)
            .run(runContextFactory.of(), connection);

        assertThat(output.getOutputs().get(0).getUpdateCount(), is(5L));
        assertThat(output.getOutputs().get(0).getRows(), is(nullValue()));
        assertThat(output.getOutputs().get(1).getSize(), is(1L));
    }

    @Test
    void shouldNotSplitOnSemicolonsInsideStrings() throws Exception {
        var statement = JdbcMocks.statementWithResultSet("SELECT 'a;b' AS v", JdbcMocks.resultSet(new String[] { "v" }, new Object[] { "a;b" }));
        var connection = JdbcMocks.connectionReturning(statement);

        var output = queries("SELECT 'a;b' AS v;", FetchType.FETCH).run(runContextFactory.of(), connection);

        verify(statement).execute("SELECT 'a;b' AS v");
        assertThat(output.getOutputs().size(), is(1));
    }

    @Test
    void shouldStoreEachStatementResultInItsOwnFile() throws Exception {
        var first = JdbcMocks.statementWithResultSet("SELECT 1 AS a", JdbcMocks.resultSet(new String[] { "a" }, new Object[] { 1 }));
        var second = JdbcMocks.statementWithResultSet("SELECT 2 AS b", JdbcMocks.resultSet(new String[] { "b" }, new Object[] { 2 }, new Object[] { 3 }));
        var connection = JdbcMocks.connectionReturning(first, second);

        var output = queries("SELECT 1 AS a; SELECT 2 AS b", FetchType.STORE).run(runContextFactory.of(), connection);

        assertThat(output.getOutputs().get(0).getUri(), is(notNullValue()));
        assertThat(output.getOutputs().get(1).getUri(), is(notNullValue()));
        assertThat(output.getOutputs().get(0).getUri(), is(not(output.getOutputs().get(1).getUri())));
        assertThat(output.getOutputs().get(0).getSize(), is(1L));
        assertThat(output.getOutputs().get(1).getSize(), is(2L));
    }

    @Test
    void shouldStopAtTheFirstFailingStatementAndReportItsPosition() throws Exception {
        var first = JdbcMocks.statementWithResultSet("SELECT 1", JdbcMocks.resultSet(new String[] { "a" }, new Object[] { 1 }));
        var failing = mock(Statement.class);
        when(failing.execute("SELECT * FROM dbo.missing")).thenThrow(new SQLException("Invalid object name 'dbo.missing'", "42S02", 208));
        var third = JdbcMocks.statementWithResultSet("SELECT 3", JdbcMocks.resultSet(new String[] { "c" }, new Object[] { 3 }));
        var connection = JdbcMocks.connectionReturning(first, failing, third);

        var exception = assertThrows(
            SQLException.class,
            () -> queries("SELECT 1; SELECT * FROM dbo.missing; SELECT 3", FetchType.FETCH).run(runContextFactory.of(), connection)
        );

        assertThat(exception.getMessage(), containsString("Statement 2 of 3 failed"));
        assertThat(exception.getMessage(), containsString("Invalid object name"));
        assertThat(exception.getSQLState(), is("42S02"));
        assertThat(exception.getErrorCode(), is(208));
        verify(third, never()).execute("SELECT 3");
        verify(first).close();
        verify(failing).close();
    }

    @Test
    void shouldCloseEveryStatement() throws Exception {
        var first = JdbcMocks.statementWithResultSet("SELECT 1", JdbcMocks.resultSet(new String[] { "a" }, new Object[] { 1 }));
        var second = JdbcMocks.statementWithResultSet("SELECT 2", JdbcMocks.resultSet(new String[] { "b" }, new Object[] { 2 }));
        var connection = JdbcMocks.connectionReturning(first, second);

        queries("SELECT 1; SELECT 2", FetchType.FETCH).run(runContextFactory.of(), connection);

        verify(first).close();
        verify(second).close();
    }

    @Test
    void shouldFailWhenSqlIsMissing() {
        var task = Queries.builder().id("queries").type(Queries.class.getName()).build();

        var exception = assertThrows(
            IllegalArgumentException.class,
            () -> task.run(runContextFactory.of(), mock(Connection.class))
        );

        assertThat(exception.getMessage(), containsString("`sql` is required"));
    }

    @Test
    void shouldFailWhenSqlContainsNoStatement() {
        var exception = assertThrows(
            IllegalArgumentException.class,
            () -> queries("  ; -- nothing here\n ;", FetchType.NONE).run(runContextFactory.of(), mock(Connection.class))
        );

        assertThat(exception.getMessage(), containsString("at least one statement"));
    }

    @Test
    void shouldRunEndToEndAndCloseTheConnection() throws Exception {
        var first = mock(Statement.class);
        var second = mock(Statement.class);
        when(first.execute("SELECT 1")).thenReturn(false);
        when(first.getUpdateCount()).thenReturn(-1);
        when(second.execute("SELECT 2")).thenReturn(false);
        when(second.getUpdateCount()).thenReturn(-1);
        var task = fakeQueries("{{ 'SELECT 1; SELECT 2' }}");
        when(task.connection.createStatement()).thenReturn(first, second);

        var output = task.run(runContextFactory.of());

        assertThat(output.getOutputs().size(), is(2));
        verify(first).execute("SELECT 1");
        verify(second).execute("SELECT 2");
        verify(task.connection).close();
    }

    @Test
    void shouldCancelOnlyTheStatementRunningWhenKilled() throws Exception {
        var first = mock(Statement.class);
        var second = mock(Statement.class);
        when(first.execute("SELECT 1")).thenReturn(false);
        when(first.getUpdateCount()).thenReturn(-1);
        when(second.getUpdateCount()).thenReturn(-1);
        var task = fakeQueries("{{ 'SELECT 1; SELECT 2' }}");
        when(task.connection.createStatement()).thenReturn(first, second);
        when(second.execute("SELECT 2")).thenAnswer(invocation ->
        {
            task.kill();
            return false;
        });

        task.run(runContextFactory.of());

        verify(second).cancel();
        verify(first, never()).cancel();
    }

    private Queries queries(String sql, FetchType fetchType) {
        return Queries.builder()
            .id("queries")
            .type(Queries.class.getName())
            .sql(Property.ofValue(sql))
            .fetchType(Property.ofValue(fetchType))
            .build();
    }

    private FakeQueries fakeQueries(String sql) {
        return FakeQueries.builder()
            .id("fake-queries")
            .type(FakeQueries.class.getName())
            .endpoint(Property.ofValue("myworkspace.sql.azuresynapse.net"))
            .database(Property.ofValue("sales"))
            .username(Property.ofValue("alice"))
            .password(Property.ofValue("s3cret"))
            .sql(Property.ofExpression(sql))
            .fetchType(Property.ofValue(FetchType.NONE))
            .build();
    }

    @SuperBuilder
    @ToString
    @EqualsAndHashCode
    @Getter
    @NoArgsConstructor
    public static class FakeQueries extends Queries {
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