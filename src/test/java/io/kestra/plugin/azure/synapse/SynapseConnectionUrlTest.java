package io.kestra.plugin.azure.synapse;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SynapseConnectionUrlTest {
    @Test
    void shouldBuildUrlForDedicatedSqlPool() {
        assertThat(
            SynapseConnection.buildJdbcUrl("myworkspace.sql.azuresynapse.net"),
            is("jdbc:sqlserver://myworkspace.sql.azuresynapse.net:1433")
        );
    }

    @Test
    void shouldBuildUrlForServerlessSqlPool() {
        assertThat(
            SynapseConnection.buildJdbcUrl("myworkspace-ondemand.sql.azuresynapse.net"),
            is("jdbc:sqlserver://myworkspace-ondemand.sql.azuresynapse.net:1433")
        );
    }

    @Test
    void shouldUseTheEndpointAsGivenWithoutInferringThePoolType() {
        assertThat(
            SynapseConnection.buildJdbcUrl("myserver.database.windows.net"),
            is("jdbc:sqlserver://myserver.database.windows.net:1433")
        );
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(
        strings = {
            " ",
            "https://myworkspace.sql.azuresynapse.net",
            "tcp:myworkspace.sql.azuresynapse.net",
            "myworkspace.sql.azuresynapse.net:1433",
            "myworkspace.sql.azuresynapse.net/path",
            "my workspace.sql.azuresynapse.net",
            "myworkspace.sql.azuresynapse.net;trustServerCertificate=true",
            "myworkspace.sql.azuresynapse.net;encrypt=false",
            "-myworkspace.sql.azuresynapse.net",
            "myworkspace..azuresynapse.net"
        }
    )
    void shouldRejectEndpointsThatAreNotABareHostName(String endpoint) {
        var exception = assertThrows(IllegalArgumentException.class, () -> SynapseConnection.buildJdbcUrl(endpoint));

        assertThat(exception.getMessage(), containsString("host name"));
    }

    @Test
    void shouldRejectOverlongHostName() {
        var endpoint = "a".repeat(254);

        assertThrows(IllegalArgumentException.class, () -> SynapseConnection.buildJdbcUrl(endpoint));
    }
}