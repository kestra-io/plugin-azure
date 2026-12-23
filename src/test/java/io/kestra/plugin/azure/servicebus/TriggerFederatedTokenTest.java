package io.kestra.plugin.azure.servicebus;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class TriggerFederatedTokenTest {
    @Inject
    RunContextFactory runContextFactory;

    // A blank token is only rejected by the federated credential path: reaching it proves the trigger forwards federatedToken.
    @Test
    void shouldForwardFederatedToken() throws Exception {
        var trigger = Trigger.builder()
            .id("trigger-%s".formatted(IdUtils.create()))
            .type(Trigger.class.getName())
            .tenantId(Property.ofValue("tenant"))
            .clientId(Property.ofValue("client"))
            .fullyQualifiedNamespace(Property.ofValue("ns.servicebus.windows.net"))
            .queueName(Property.ofValue("queue"))
            .maxReceiveDuration(Property.ofValue(Duration.ofSeconds(1)))
            .interval(Duration.ofSeconds(60))
            .federatedToken(Property.ofValue(" "))
            .build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        var e = assertThrows(IllegalArgumentException.class, () -> trigger.evaluate(context.getKey(), context.getValue().context()));

        assertTrue(e.getMessage().contains("federatedToken"), e.getMessage());
    }
}
