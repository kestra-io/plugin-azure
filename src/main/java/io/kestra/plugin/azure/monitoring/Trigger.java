package io.kestra.plugin.azure.monitoring;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

import org.slf4j.Logger;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.*;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.*;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.azure.client.AzureProxies;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Trigger flows from Azure Monitor metrics",
    description = "Polls Azure Monitor metrics on a schedule and starts an execution when the query returns datapoints. Interval defaults to 60s. Requires regional endpoint."
)
@Plugin(
    examples = {
        @Example(
            title = "Trigger when Azure Monitor metric query returns non-empty results",
            full = true,
            code = """
                id: azure_monitor_trigger
                namespace: company.team

                tasks:
                  - id: each
                    type: io.kestra.plugin.core.flow.Loop
                    values: "{{ trigger.results }}"
                    tasks:
                      - id: log
                        type: io.kestra.plugin.core.log.Log
                        message: "Datapoint: {{ fromJson(item.value) }}"

                triggers:
                  - id: watch
                    type: io.kestra.plugin.azure.monitoring.Trigger
                    interval: "PT1M"
                    tenantId: "{{ secret('AZURE_TENANT_ID') }}"
                    clientId: "{{ secret('AZURE_CLIENT_ID') }}"
                    clientSecret: "{{ secret('AZURE_CLIENT_SECRET') }}"
                    endpoint: "https://westeurope.metrics.monitor.azure.com"
                    resourceIds:
                      - "/subscriptions/xxx/resourceGroups/rg/providers/Microsoft.Compute/virtualMachines/vm1"
                    metricNames:
                      - "Percentage CPU"
                    metricsNamespace: "Microsoft.Compute/virtualMachines"
                    window: PT5M
                    aggregations:
                      - "Average"
                """
        ),
        @Example(
            title = "Trigger when CPU exceeds threshold with filter",
            full = true,
            code = """
                id: azure_monitor_cpu_alert
                namespace: company.team

                tasks:
                  - id: alert
                    type: io.kestra.plugin.core.log.Log
                    message: "High CPU detected: {{ trigger.datapoints }} datapoints"

                triggers:
                  - id: watch_cpu
                    type: io.kestra.plugin.azure.monitoring.Trigger
                    interval: "PT5M"
                    tenantId: "{{ secret('AZURE_TENANT_ID') }}"
                    clientId: "{{ secret('AZURE_CLIENT_ID') }}"
                    clientSecret: "{{ secret('AZURE_CLIENT_SECRET') }}"
                    endpoint: "https://westeurope.metrics.monitor.azure.com"
                    resourceIds:
                      - "/subscriptions/xxx/resourceGroups/rg/providers/Microsoft.Compute/virtualMachines/vm1"
                      - "/subscriptions/xxx/resourceGroups/rg/providers/Microsoft.Compute/virtualMachines/vm2"
                    metricNames:
                      - "Percentage CPU"
                    metricsNamespace: "Microsoft.Compute/virtualMachines"
                    window: PT5M
                    aggregations:
                      - "Average"
                    filter: "Average gt 80"
                """
        )
    }
)
public class Trigger extends AbstractTrigger implements PollingTriggerInterface, TriggerOutput<Query.Output> {
    @Schema(title = "Azure tenant id")
    protected Property<String> tenantId;

    @Schema(title = "Azure client id")
    protected Property<String> clientId;

    @Schema(title = "Azure client secret")
    @PluginProperty(secret = true, group = "connection")
    protected Property<String> clientSecret;

    @Schema(
        title = "Federated token",
        description = "OIDC token from an external identity provider, exchanged for an Entra access token (workload identity federation). Requires tenantId and clientId. Rendered again on every token refresh."
    )
    @ToString.Exclude
    @PluginProperty(group = "connection", secret = true)
    protected Property<String> federatedToken;

    @Schema(title = "Azure subscription id")
    protected Property<String> subscriptionId;

    @Schema(title = "Azure Monitor endpoint")
    @NotNull
    protected Property<String> endpoint;

    @Schema(
        title = AzureProxies.PROXY_TITLE,
        description = AzureProxies.PROXY_DESCRIPTION,
        example = AzureProxies.PROXY_EXAMPLE
    )
    @PluginProperty(group = "connection")
    protected ProxyConfiguration proxy;

    @Builder.Default
    private final Duration interval = Duration.ofSeconds(60);

    @Schema(title = "Resource ids to query metrics for")
    private Property<List<String>> resourceIds;

    @Schema(title = "Metric names to query")
    private Property<List<String>> metricNames;

    @Schema(title = "Metrics namespace")
    private Property<String> metricsNamespace;

    @Schema(title = "Time window to query over")
    @Builder.Default
    private Property<Duration> window = Property.ofValue(Duration.ofMinutes(5));

    @Schema(title = "Aggregations to apply")
    private Property<List<String>> aggregations;

    @Schema(title = "Granularity of the returned metrics")
    private Property<Duration> granularity;

    @Schema(title = "Filter expression")
    private Property<String> filter;

    @Schema(title = "Maximum number of records to return")
    private Property<Integer> top;

    @Schema(title = "Order by expression")
    private Property<String> orderBy;

    @Schema(title = "Dimension to roll up by")
    private Property<String> rollupBy;

    @Override
    public Optional<Execution> evaluate(ConditionContext conditionContext, TriggerContext context) throws Exception {
        RunContext runContext = conditionContext.getRunContext();
        Logger logger = runContext.logger();

        Query.Output output = Query.builder()
            .id(this.id)
            .type(Query.class.getName())
            .tenantId(this.tenantId)
            .clientId(this.clientId)
            .clientSecret(this.clientSecret)
            .federatedToken(this.federatedToken)
            .proxy(this.proxy)
            .resourceIds(this.resourceIds)
            .metricNames(this.metricNames)
            .metricsNamespace(this.metricsNamespace)
            .window(this.window)
            .aggregations(this.aggregations)
            .interval(this.granularity)
            .filter(this.filter)
            .top(this.top)
            .orderBy(this.orderBy)
            .rollupBy(this.rollupBy)
            .endpoint(this.endpoint)
            .build()
            .run(runContext);

        runContext.logger().info("Fetched {} datapoints across {} metrics from {} resources", output.getDatapoints(), output.getMetrics(), output.getResults().size());

        if (output.getDatapoints() == 0) {
            return Optional.empty();
        }

        return Optional.of(
            TriggerService.generateExecution(this, conditionContext, context, output)
        );
    }
}
