package io.kestra.plugin.azure.synapse;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.TestsUtils;

import io.micronaut.context.annotation.Value;
import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Requires a live Azure Synapse workspace: a dedicated SQL pool, the built-in serverless SQL pool,
 * a SQL login, and a Microsoft Entra ID service principal allowed to sign in to both pools.
 * Provide the values under {@code kestra.variables.globals.azure.synapse} in the test configuration to run these tests.
 * There is no Synapse emulator, so these tests are never run in CI.
 */
@KestraTest
@Disabled("To run this test provide a live Azure Synapse workspace with a dedicated and a serverless SQL pool")
class SynapseIntegrationTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Value("${kestra.variables.globals.azure.synapse.dedicated.endpoint}")
    protected String dedicatedEndpoint;

    @Value("${kestra.variables.globals.azure.synapse.dedicated.database}")
    protected String dedicatedDatabase;

    @Value("${kestra.variables.globals.azure.synapse.dedicated.username}")
    protected String username;

    @Value("${kestra.variables.globals.azure.synapse.dedicated.password}")
    protected String password;

    @Value("${kestra.variables.globals.azure.synapse.serverless.endpoint}")
    protected String serverlessEndpoint;

    @Value("${kestra.variables.globals.azure.synapse.serverless.database}")
    protected String serverlessDatabase;

    @Value("${kestra.variables.globals.azure.synapse.entra.tenant-id}")
    protected String tenantId;

    @Value("${kestra.variables.globals.azure.synapse.entra.client-id}")
    protected String clientId;

    @Value("${kestra.variables.globals.azure.synapse.entra.client-secret}")
    protected String clientSecret;

    @Test
    void shouldQueryADedicatedPoolWithSqlAuthentication() throws Exception {
        var task = Query.builder()
            .id(SynapseIntegrationTest.class.getSimpleName())
            .type(Query.class.getName())
            .endpoint(Property.ofValue(dedicatedEndpoint))
            .database(Property.ofValue(dedicatedDatabase))
            .username(Property.ofValue(username))
            .password(Property.ofValue(password))
            .sql(Property.ofValue("SELECT 1 AS one"))
            .fetchType(Property.ofValue(FetchType.FETCH_ONE))
            .build();

        var output = task.run(runContextFactory.of());

        assertThat(output, is(notNullValue()));
        assertThat(output.getRow(), hasEntry("one", 1));
    }

    @Test
    void shouldQueryADedicatedPoolWithEntraId() throws Exception {
        var task = Query.builder()
            .id(SynapseIntegrationTest.class.getSimpleName())
            .type(Query.class.getName())
            .endpoint(Property.ofValue(dedicatedEndpoint))
            .database(Property.ofValue(dedicatedDatabase))
            .tenantId(Property.ofValue(tenantId))
            .clientId(Property.ofValue(clientId))
            .clientSecret(Property.ofValue(clientSecret))
            .sql(Property.ofValue("SELECT 1 AS one"))
            .fetchType(Property.ofValue(FetchType.FETCH_ONE))
            .build();

        var output = task.run(runContextFactory.of());

        assertThat(output.getRow(), hasEntry("one", 1));
    }

    @Test
    void shouldRunSeveralStatementsOnAServerlessPool() throws Exception {
        var task = Queries.builder()
            .id(SynapseIntegrationTest.class.getSimpleName())
            .type(Queries.class.getName())
            .endpoint(Property.ofValue(serverlessEndpoint))
            .database(Property.ofValue(serverlessDatabase))
            .tenantId(Property.ofValue(tenantId))
            .clientId(Property.ofValue(clientId))
            .clientSecret(Property.ofValue(clientSecret))
            .sql(Property.ofValue("SELECT 1 AS a; SELECT 2 AS b;"))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build();

        var output = task.run(runContextFactory.of());

        assertThat(output.getOutputs().size(), is(2));
        assertThat(output.getOutputs().get(0).getRows().get(0), hasEntry("a", 1));
        assertThat(output.getOutputs().get(1).getRows().get(0), hasEntry("b", 2));
    }

    @Test
    void shouldStartAnExecutionWhenTheTriggerQueryReturnsRows() throws Exception {
        var trigger = Trigger.builder()
            .id(SynapseIntegrationTest.class.getSimpleName())
            .type(Trigger.class.getName())
            .endpoint(Property.ofValue(dedicatedEndpoint))
            .database(Property.ofValue(dedicatedDatabase))
            .username(Property.ofValue(username))
            .password(Property.ofValue(password))
            .sql(Property.ofValue("SELECT 1 AS one"))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        var result = trigger.eval(context.getKey(), context.getValue().context());

        assertThat(result.isPresent(), is(true));
    }
}