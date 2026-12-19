package io.kestra.plugin.azure.synapse;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

final class JdbcMocks {
    private JdbcMocks() {
    }

    static Connection connectionReturning(Statement... statements) throws Exception {
        var connection = mock(Connection.class);
        var stubbing = when(connection.createStatement());
        for (var statement : statements) {
            stubbing = stubbing.thenReturn(statement);
        }
        return connection;
    }

    static Statement statementWithResultSet(String sql, ResultSet rs) throws Exception {
        var statement = mock(Statement.class);
        when(statement.execute(sql)).thenReturn(true);
        when(statement.getResultSet()).thenReturn(rs);
        return statement;
    }

    static Statement statementWithUpdateCount(String sql, int updateCount) throws Exception {
        var statement = mock(Statement.class);
        when(statement.execute(sql)).thenReturn(false);
        when(statement.getUpdateCount()).thenReturn(updateCount, -1);
        return statement;
    }

    static ResultSet resultSet(String[] columns, Object[]... rows) throws Exception {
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
}