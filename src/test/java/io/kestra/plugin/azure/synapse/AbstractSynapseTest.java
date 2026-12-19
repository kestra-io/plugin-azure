package io.kestra.plugin.azure.synapse;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.VoidOutput;
import io.kestra.core.runners.RunContext;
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
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@KestraTest
class AbstractSynapseTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldConnectWithSqlAuthentication() throws Exception {
        var task = baseTask().username(Property.ofValue("alice")).password(Property.ofValue("s3cret")).build();

        task.run(runContextFactory.of());

        assertThat(task.hooks.openedUrl, is("jdbc:sqlserver://myworkspace.sql.azuresynapse.net:1433"));
        assertThat(task.hooks.openedProperties.getProperty("databaseName"), is("sales"));
        assertThat(task.hooks.openedProperties.getProperty("user"), is("alice"));
        assertThat(task.hooks.openedProperties.getProperty("password"), is("s3cret"));
        assertThat(task.hooks.openedProperties.getProperty("accessToken"), nullValue());
        assertThat(task.hooks.tokenRequested, is(false));
    }

    @Test
    void shouldConnectWithEntraIdServicePrincipal() throws Exception {
        var task = baseTask()
            .tenantId(Property.ofValue("tenant"))
            .clientId(Property.ofValue("client"))
            .clientSecret(Property.ofValue("secret"))
            .build();

        task.run(runContextFactory.of());

        assertThat(task.hooks.tokenRequested, is(true));
        assertThat(task.hooks.tokenArguments, is("tenant|client|secret|null"));
        assertThat(task.hooks.openedProperties.getProperty("accessToken"), is("fake-token"));
        assertThat(task.hooks.openedProperties.getProperty("user"), nullValue());
        assertThat(task.hooks.openedProperties.getProperty("password"), nullValue());
    }

    @Test
    void shouldUseTheDefaultCredentialChainWhenNoCredentialIsSet() throws Exception {
        var task = baseTask().build();

        task.run(runContextFactory.of());

        assertThat(task.hooks.tokenArguments, is("null|null|null|null"));
        assertThat(task.hooks.openedProperties.getProperty("accessToken"), is("fake-token"));
    }

    @Test
    void shouldFailWhenEndpointIsMissing() {
        var task = TestSynapse.builder()
            .id(id())
            .type(TestSynapse.class.getName())
            .database(Property.ofValue("sales"))
            .build();

        var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

        assertThat(exception.getMessage(), containsString("`endpoint` is required"));
        assertThat(task.hooks.openedUrl, nullValue());
    }

    @Test
    void shouldFailWhenDatabaseIsBlank() {
        var task = baseTask().database(Property.ofValue(" ")).build();

        var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

        assertThat(exception.getMessage(), containsString("`database` is required"));
        assertThat(task.hooks.openedUrl, nullValue());
    }

    @Test
    void shouldFailBeforeConnectingWhenAuthenticationIsAmbiguous() {
        var task = baseTask()
            .username(Property.ofValue("alice"))
            .password(Property.ofValue("s3cret"))
            .clientId(Property.ofValue("client"))
            .build();

        assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

        assertThat(task.hooks.openedUrl, nullValue());
    }

    @Test
    void shouldFailBeforeConnectingWhenEndpointIsNotAHostName() {
        var task = baseTask().endpoint(Property.ofValue("https://myworkspace.sql.azuresynapse.net")).build();

        assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

        assertThat(task.hooks.openedUrl, nullValue());
    }

    @Test
    void shouldCloseTheConnectionAfterARun() throws Exception {
        var task = sqlTask();

        task.run(runContextFactory.of());

        verify(task.hooks.connection).close();
    }

    @Test
    void shouldCloseTheConnectionWhenTheTaskBodyFails() throws Exception {
        var task = sqlTask();
        task.hooks.body = (self, connection) ->
        {
            throw new IllegalStateException("boom");
        };

        assertThrows(IllegalStateException.class, () -> task.run(runContextFactory.of()));

        verify(task.hooks.connection).close();
    }

    @Test
    void killShouldCancelTheTrackedStatementAndCloseTheConnection() throws Exception {
        var task = sqlTask();
        task.hooks.body = (self, connection) ->
        {
            self.trackStatement(self.hooks.statement);
            self.kill();
        };

        task.run(runContextFactory.of());

        verify(task.hooks.statement).cancel();
        verify(task.hooks.connection, atLeastOnce()).close();
    }

    @Test
    void killShouldOnlyActOnce() throws Exception {
        var task = sqlTask();
        task.hooks.body = (self, connection) ->
        {
            self.trackStatement(self.hooks.statement);
            self.kill();
            self.kill();
        };

        task.run(runContextFactory.of());

        verify(task.hooks.statement, times(1)).cancel();
    }

    @Test
    void killShouldNotThrowWhenCancelFailsAndStillCloseTheConnection() throws Exception {
        var task = sqlTask();
        doThrow(new SQLException("cancel failed")).when(task.hooks.statement).cancel();
        task.hooks.body = (self, connection) ->
        {
            self.trackStatement(self.hooks.statement);
            assertDoesNotThrow(self::kill);
        };

        task.run(runContextFactory.of());

        verify(task.hooks.connection, atLeastOnce()).close();
    }

    @Test
    void killShouldBeANoOpWhenNothingIsRunning() {
        var task = sqlTask();

        assertDoesNotThrow(task::kill);

        assertThat(task.hooks.openedUrl, nullValue());
    }

    @Test
    void killShouldNotTouchAStatementOfAFinishedRun() throws Exception {
        var task = sqlTask();
        task.hooks.body = (self, connection) -> self.trackStatement(self.hooks.statement);

        task.run(runContextFactory.of());
        task.kill();

        verify(task.hooks.statement, never()).cancel();
    }

    @Test
    void shouldStopWhenKilledBeforeTheConnectionIsReady() throws Exception {
        var task = sqlTask();
        task.hooks.beforeOpen = task::kill;

        var exception = assertThrows(IllegalStateException.class, () -> task.run(runContextFactory.of()));

        assertThat(exception.getMessage(), containsString("killed"));
        verify(task.hooks.connection).close();
    }

    @Test
    void shouldExposeTheConnectionToTheTaskBody() throws Exception {
        var task = sqlTask();
        task.hooks.body = (self, connection) -> self.hooks.receivedConnection = connection;

        task.run(runContextFactory.of());

        assertThat(task.hooks.receivedConnection, is(notNullValue()));
        assertThat(task.hooks.receivedConnection, is(task.hooks.connection));
    }

    private TestSynapse sqlTask() {
        return baseTask().username(Property.ofValue("alice")).password(Property.ofValue("s3cret")).build();
    }

    private TestSynapse.TestSynapseBuilder<?, ?> baseTask() {
        return TestSynapse.builder()
            .id(id())
            .type(TestSynapse.class.getName())
            .endpoint(Property.ofValue("myworkspace.sql.azuresynapse.net"))
            .database(Property.ofValue("sales"));
    }

    private String id() {
        return AbstractSynapseTest.class.getSimpleName() + "_" + System.nanoTime();
    }

    @FunctionalInterface
    interface Body {
        void run(TestSynapse task, Connection connection) throws Exception;
    }

    static class Hooks {
        final Connection connection = mock(Connection.class);
        final Statement statement = mock(Statement.class);

        String openedUrl;
        Properties openedProperties;
        boolean tokenRequested;
        String tokenArguments;
        Connection receivedConnection;
        Runnable beforeOpen = () ->
        {
        };
        Body body = (task, connection) ->
        {
        };
    }

    @SuperBuilder
    @ToString
    @EqualsAndHashCode
    @Getter
    @NoArgsConstructor
    public static class TestSynapse extends AbstractSynapse<VoidOutput> {
        @Getter(AccessLevel.NONE)
        @ToString.Exclude
        @EqualsAndHashCode.Exclude
        private final Hooks hooks = new Hooks();

        @Override
        Connection openConnection(String url, Properties properties) {
            hooks.beforeOpen.run();
            hooks.openedUrl = url;
            hooks.openedProperties = properties;
            return hooks.connection;
        }

        @Override
        String entraAccessToken(String tenantId, String clientId, String clientSecret, String pemCertificate) {
            hooks.tokenRequested = true;
            hooks.tokenArguments = tenantId + "|" + clientId + "|" + clientSecret + "|" + pemCertificate;
            return "fake-token";
        }

        @Override
        protected VoidOutput run(RunContext runContext, Connection connection) throws Exception {
            hooks.body.run(this, connection);
            return null;
        }
    }
}