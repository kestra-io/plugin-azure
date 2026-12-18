package io.kestra.plugin.azure.monitoring;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class TriggerFederatedTokenTest {
    @Inject
    RunContextFactory runContextFactory;

    // A blank token is only rejected by the federated credential path: reaching it proves the trigger forwards federatedToken to its inner task.
    @Test
    void shouldForwardFederatedTokenToInnerTask() throws Exception {
        var trigger = Trigger.builder()
            .id("trigger-%s".formatted(IdUtils.create()))
            .type(Trigger.class.getName())
            .tenantId(Property.ofValue("tenant"))
            .clientId(Property.ofValue("client"))
            .federatedToken(Property.ofValue(" "))
            .endpoint(Property.ofValue("https://management.azure.com"))
            .resourceIds(Property.ofValue(java.util.List.of("res")))
            .metricNames(Property.ofValue(java.util.List.of("Percentage CPU")))
            .metricsNamespace(Property.ofValue("Microsoft.Compute/virtualMachines"))
            .aggregations(Property.ofValue(java.util.List.of("Average")))
            .interval(Duration.ofSeconds(60))
            .build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        assertThrows(IllegalArgumentException.class, () -> trigger.evaluate(context.getKey(), context.getValue().context()));
    }
}
