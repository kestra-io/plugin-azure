package io.kestra.plugin.azure.synapse;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.models.triggers.TriggerEvaluationResult;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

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
import static org.hamcrest.Matchers.sameInstance;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@KestraTest
class TriggerTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldStartAnExecutionWhenRowsAreReturned() throws Exception {
        var trigger = trigger();
        var rows = List.<Map<String, Object>> of(Map.of("id", 1), Map.of("id", 2));
        when(trigger.query.run(any())).thenReturn(Query.Output.builder().rows(rows).size(2L).build());
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        var result = trigger.eval(context.getKey(), context.getValue().context());

        assertThat(result.isPresent(), is(true));
        assertThat(size(result.get()), is(2L));
        assertThat(result.get().trigger().getVariables().get("rows"), is(rows));
    }

    @Test
    void shouldExposeTheFirstRowForFetchOne() throws Exception {
        var trigger = trigger();
        var row = Map.<String, Object> of("id", 1);
        when(trigger.query.run(any())).thenReturn(Query.Output.builder().row(row).size(1L).build());
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        var result = trigger.eval(context.getKey(), context.getValue().context());

        assertThat(result.get().trigger().getVariables().get("row"), is(row));
        assertThat(size(result.get()), is(1L));
    }

    @Test
    void shouldExposeTheStoredFileForStore() throws Exception {
        var trigger = trigger();
        var uri = java.net.URI.create("kestra:///company/team/synapse/orders.ion");
        when(trigger.query.run(any())).thenReturn(Query.Output.builder().uri(uri).size(10L).build());
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        var result = trigger.eval(context.getKey(), context.getValue().context());

        assertThat(result.get().trigger().getVariables().get("uri").toString(), is(uri.toString()));
        assertThat(size(result.get()), is(10L));
    }

    @Test
    void shouldNotStartAnExecutionWhenNoRowIsReturned() throws Exception {
        var trigger = trigger();
        when(trigger.query.run(any())).thenReturn(Query.Output.builder().rows(List.of()).size(0L).build());
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        var result = trigger.eval(context.getKey(), context.getValue().context());

        assertThat(result.isPresent(), is(false));
    }

    @Test
    void shouldNotStartAnExecutionWhenTheStatementReturnsNoResultSet() throws Exception {
        var trigger = trigger();
        when(trigger.query.run(any())).thenReturn(Query.Output.builder().updateCount(3L).build());
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        var result = trigger.eval(context.getKey(), context.getValue().context());

        assertThat(result.isPresent(), is(false));
    }

    @Test
    void shouldRejectFetchTypeNone() throws Exception {
        var trigger = triggerBuilder().fetchType(Property.ofValue(FetchType.NONE)).build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        var exception = assertThrows(
            IllegalArgumentException.class,
            () -> trigger.eval(context.getKey(), context.getValue().context())
        );

        assertThat(exception.getMessage(), containsString("cannot be NONE"));
        verify(trigger.query, never()).run(any());
    }

    @Test
    void shouldForwardKillToTheQueryThatIsRunning() throws Exception {
        var trigger = trigger();
        when(trigger.query.run(any())).thenAnswer(invocation ->
        {
            trigger.kill();
            return Query.Output.builder().size(0L).build();
        });
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        trigger.eval(context.getKey(), context.getValue().context());

        verify(trigger.query).kill();
    }

    @Test
    void shouldNotRunTheQueryWhenKilledBeforeThePoll() throws Exception {
        var trigger = trigger();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        trigger.kill();
        var result = trigger.eval(context.getKey(), context.getValue().context());

        assertThat(result.isPresent(), is(false));
        verify(trigger.query, never()).run(any());
    }

    @Test
    void shouldNotTouchTheQueryOfAFinishedPollWhenKilledLater() throws Exception {
        var trigger = trigger();
        when(trigger.query.run(any())).thenReturn(Query.Output.builder().size(0L).build());
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        trigger.eval(context.getKey(), context.getValue().context());
        trigger.kill();

        verify(trigger.query, never()).kill();
    }

    @Test
    void shouldBuildTheQueryWithTheSameConnectionAndFetchProperties() {
        var endpoint = Property.ofValue("myworkspace.sql.azuresynapse.net");
        var database = Property.ofValue("sales");
        var username = Property.ofValue("alice");
        var password = Property.ofValue("s3cret");
        var tenantId = Property.ofValue("tenant");
        var clientId = Property.ofValue("client");
        var clientSecret = Property.ofValue("secret");
        var pemCertificate = Property.ofValue("pem");
        var sql = Property.ofValue("SELECT * FROM dbo.orders");
        var fetchType = Property.ofValue(FetchType.STORE);
        var fetchSize = Property.ofValue(250);
        var trigger = Trigger.builder()
            .id("new_orders")
            .type(Trigger.class.getName())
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

        var query = trigger.buildQuery();

        assertThat(query.getEndpoint(), is(sameInstance(endpoint)));
        assertThat(query.getDatabase(), is(sameInstance(database)));
        assertThat(query.getUsername(), is(sameInstance(username)));
        assertThat(query.getPassword(), is(sameInstance(password)));
        assertThat(query.getTenantId(), is(sameInstance(tenantId)));
        assertThat(query.getClientId(), is(sameInstance(clientId)));
        assertThat(query.getClientSecret(), is(sameInstance(clientSecret)));
        assertThat(query.getPemCertificate(), is(sameInstance(pemCertificate)));
        assertThat(query.getSql(), is(sameInstance(sql)));
        assertThat(query.getFetchType(), is(sameInstance(fetchType)));
        assertThat(query.getFetchSize(), is(sameInstance(fetchSize)));
    }

    @Test
    void shouldDefaultToFetchEverySixtySeconds() throws Exception {
        var trigger = Trigger.builder().id("new_orders").type(Trigger.class.getName()).build();

        assertThat(trigger.getInterval(), is(Duration.ofSeconds(60)));
        assertThat(runContextFactory.of().render(trigger.getFetchType()).as(FetchType.class).orElseThrow(), is(FetchType.FETCH));
    }

    @Test
    void shouldAcceptACustomInterval() {
        var trigger = Trigger.builder().id("new_orders").type(Trigger.class.getName()).interval(Duration.ofMinutes(5)).build();

        assertThat(trigger.getInterval(), is(Duration.ofMinutes(5)));
    }

    private static long size(TriggerEvaluationResult result) {
        return ((Number) result.trigger().getVariables().get("size")).longValue();
    }

    private TestTrigger trigger() {
        return triggerBuilder().build();
    }

    private TestTrigger.TestTriggerBuilder<?, ?> triggerBuilder() {
        return TestTrigger.builder()
            .id("trg-" + IdUtils.create())
            .type(TestTrigger.class.getName())
            .endpoint(Property.ofValue("myworkspace.sql.azuresynapse.net"))
            .database(Property.ofValue("sales"))
            .sql(Property.ofValue("SELECT * FROM dbo.orders"));
    }

    @SuperBuilder
    @ToString
    @EqualsAndHashCode
    @Getter
    @NoArgsConstructor
    public static class TestTrigger extends Trigger {
        @Getter(AccessLevel.NONE)
        @ToString.Exclude
        @EqualsAndHashCode.Exclude
        private final Query query = mock(Query.class);

        @Override
        protected Query buildQuery() {
            return query;
        }
    }
}