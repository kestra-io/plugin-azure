package io.kestra.plugin.azure.horizondb;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.azure.horizondb.durable.Trigger;

import jakarta.inject.Inject;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class AbstractHorizonDbFederatedTokenTest {
    @Inject
    RunContextFactory runContextFactory;

    // Both failures happen before any JDBC connection: federatedToken wins over useEntraId with no fallback.
    @Test
    void blankFederatedTokenFailsInsteadOfFallingBackToEntraId() {
        var task = Query.builder()
            .id("query-%s".formatted(IdUtils.create()))
            .type(Query.class.getName())
            .host(Property.ofValue("localhost"))
            .database(Property.ofValue("db"))
            .username(Property.ofValue("principal"))
            .useEntraId(Property.ofValue(true))
            .tenantId(Property.ofValue("tenant"))
            .clientId(Property.ofValue("client"))
            .federatedToken(Property.ofValue(" "))
            .sql(Property.ofValue("SELECT 1"))
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

        assertTrue(e.getMessage().contains("empty value"), e.getMessage());
    }

    @Test
    void federatedTokenRequiresUsername() {
        var task = Query.builder()
            .id("query-%s".formatted(IdUtils.create()))
            .type(Query.class.getName())
            .host(Property.ofValue("localhost"))
            .database(Property.ofValue("db"))
            .tenantId(Property.ofValue("tenant"))
            .clientId(Property.ofValue("client"))
            .federatedToken(Property.ofValue("token"))
            .sql(Property.ofValue("SELECT 1"))
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

        assertTrue(e.getMessage().contains("username"), e.getMessage());
    }

    @Test
    void triggerForwardsFederatedTokenToItsInnerTask() throws Exception {
        var trigger = Trigger.builder()
            .id("trigger-%s".formatted(IdUtils.create()))
            .type(Trigger.class.getName())
            .host(Property.ofValue("localhost"))
            .database(Property.ofValue("db"))
            .username(Property.ofValue("principal"))
            .tenantId(Property.ofValue("tenant"))
            .clientId(Property.ofValue("client"))
            .federatedToken(Property.ofValue(" "))
            .targetStatus(Property.ofValue("Completed"))
            .interval(Duration.ofSeconds(60))
            .build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        var e = assertThrows(IllegalArgumentException.class, () -> trigger.evaluate(context.getKey(), context.getValue().context()));

        assertTrue(e.getMessage().contains("empty value"), e.getMessage());
    }
}
