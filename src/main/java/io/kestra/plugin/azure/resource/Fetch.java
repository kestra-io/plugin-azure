package io.kestra.plugin.azure.resource;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import com.azure.core.exception.ClientAuthenticationException;
import com.azure.core.exception.HttpResponseException;
import com.azure.core.management.AzureEnvironment;
import com.azure.core.management.profile.AzureProfile;
import com.azure.resourcemanager.resourcegraph.ResourceGraphManager;
import com.azure.resourcemanager.resourcegraph.models.QueryRequest;
import com.azure.resourcemanager.resourcegraph.models.QueryRequestOptions;
import com.azure.resourcemanager.resourcegraph.models.QueryResponse;
import com.azure.resourcemanager.resourcegraph.models.ResourceProviders;
import com.azure.resourcemanager.resourcegraph.models.ResultFormat;
import com.azure.resourcemanager.resourcegraph.models.ResultTruncated;
import com.google.common.annotations.VisibleForTesting;
import com.microsoft.aad.msal4j.MsalServiceException;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.azure.shared.AbstractAzureIdentityConnection;
import io.kestra.plugin.cloudproviders.shared.CloudProvider;
import io.kestra.plugin.cloudproviders.shared.CloudResource;
import io.kestra.plugin.cloudproviders.shared.CloudResourceService;
import io.kestra.plugin.cloudproviders.shared.ResourceFetchOutput;
import io.kestra.plugin.cloudproviders.shared.ResourceFilter;
import io.kestra.plugin.cloudproviders.shared.ResourceFilterInterface;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Fetch Azure resources with Azure Resource Graph",
    description = """
        Lists the resources and resource groups of one or more subscriptions with a KQL query on the Azure Resource Graph `resources` and `resourcecontainers` tables, and writes one Ion record per resource to internal storage.

        The identity needs the `Reader` role on every subscription to fetch. Resources of a subscription the identity cannot read are not returned by Azure, so the output reports a status per subscription: when `complete` is `false`, a resource missing from the file may still exist.

        Azure Resource Graph throttles requests per user. The Azure SDK retries throttled requests up to 3 times with exponential backoff, using the `Retry-After` header when Azure sends it. For large tenants, set `subscriptionIds` so each subscription is queried and reported separately.

        Only the top-level `id` and `type` are lowercased. Resource IDs inside `properties` keep Azure's casing. Databases of PostgreSQL and MySQL flexible servers are not part of the `resources` table."""
)
@Plugin(
    metrics = {
        @Metric(name = "records", type = Counter.TYPE, unit = "records", description = "Number of resources written, including ID-only rows of excluded resources.")
    },
    examples = {
        @Example(
            title = "Fetch the resources of two subscriptions",
            full = true,
            code = """
                id: azure_resource_fetch
                namespace: company.team

                tasks:
                  - id: fetch
                    type: io.kestra.plugin.azure.resource.Fetch
                    tenantId: "{{ secret('AZURE_TENANT_ID') }}"
                    clientId: "{{ secret('AZURE_CLIENT_ID') }}"
                    clientSecret: "{{ secret('AZURE_CLIENT_SECRET') }}"
                    subscriptionIds:
                      - "00000000-0000-0000-0000-000000000000"
                      - "11111111-1111-1111-1111-111111111111"
                """
        ),
        @Example(
            title = "Fetch only storage accounts and virtual machines tagged for production, across every visible subscription",
            full = true,
            code = """
                id: azure_resource_fetch_filtered
                namespace: company.team

                tasks:
                  - id: fetch
                    type: io.kestra.plugin.azure.resource.Fetch
                    tenantId: "{{ secret('AZURE_TENANT_ID') }}"
                    clientId: "{{ secret('AZURE_CLIENT_ID') }}"
                    clientSecret: "{{ secret('AZURE_CLIENT_SECRET') }}"
                    includeTypes:
                      - Microsoft.Storage/storageAccounts
                      - Microsoft.Compute/virtualMachines
                    labels:
                      env: production
                    maxResults: 5000
                """
        )
    }
)
public class Fetch extends AbstractAzureIdentityConnection implements RunnableTask<ResourceFetchOutput>, ResourceFilterInterface {
    private static final int PAGE_SIZE = 1000;
    private static final String ALL_SUBSCRIPTIONS_SCOPE = "all";
    private static final Pattern EXACT_TYPE = Pattern.compile("^[A-Za-z0-9./-]+$");
    private static final String RESOURCE_GROUP_TYPE = "microsoft.resources/subscriptions/resourcegroups";
    private static final Set<String> PROMOTED_COLUMNS = Set.of("id", "name", "type", "subscriptionId", "location", "tags");

    @Schema(
        title = "Subscription IDs",
        description = """
            Subscriptions to fetch, each reported as its own scope in the output.
            When empty, a single scope named `all` covers every subscription the identity can read."""
    )
    @PluginProperty(group = "source")
    private Property<List<String>> subscriptionIds;

    private Property<List<String>> includeTypes;

    private Property<List<String>> excludeTypes;

    private Property<Boolean> includeDefaults;

    private Property<Map<String, String>> labels;

    private Property<Map<String, String>> excludeLabels;

    private Property<Integer> maxResults;

    @Override
    public ResourceFetchOutput run(RunContext runContext) throws Exception {
        var rSubscriptionIds = runContext.render(subscriptionIds).asList(String.class).stream().distinct().toList();
        var filter = ResourceFilter.of(runContext, this);
        var query = query(filter.includeTypes());
        var providers = resourceGraph(runContext).resourceProviders();

        var scopes = rSubscriptionIds.isEmpty()
            ? List.of(new CloudResourceService.Scope(ALL_SUBSCRIPTIONS_SCOPE, resources(providers, query, List.of(), ALL_SUBSCRIPTIONS_SCOPE)))
            : rSubscriptionIds.stream()
                .map(subscription -> new CloudResourceService.Scope(subscription, resources(providers, query, List.of(subscription), subscription)))
                .toList();

        return CloudResourceService.write(runContext, filter, Fetch::isDefault, scopes);
    }

    @VisibleForTesting
    ResourceGraphManager resourceGraph(RunContext runContext) throws IllegalVariableEvaluationException {
        var rTenantId = runContext.render(tenantId).as(String.class).orElse(null);
        return ResourceGraphManager.authenticate(credentials(runContext), new AzureProfile(rTenantId, null, AzureEnvironment.AZURE));
    }

    // Only exact types are pushed to the query, after a strict character check, so no input can alter it.
    static String query(List<String> includeTypes) {
        var canPushTypes = !includeTypes.isEmpty() && includeTypes.stream().allMatch(type -> EXACT_TYPE.matcher(type).matches());
        var typeFilter = canPushTypes
            ? " | where type in~ (%s)".formatted(
                includeTypes.stream()
                    .map(type -> "'%s'".formatted(type.toLowerCase(Locale.ROOT)))
                    .distinct()
                    .collect(Collectors.joining(", "))
            )
            : "";
        return "resources | union (resourcecontainers | where type =~ '%s')%s | order by id asc".formatted(RESOURCE_GROUP_TYPE, typeFilter);
    }

    private static Flux<CloudResource> resources(ResourceProviders providers, String query, List<String> subscriptions, String scopeName) {
        return Flux.<List<CloudResource>, String> generate(() -> null, (skipToken, sink) ->
        {
            var request = new QueryRequest()
                .withQuery(query)
                .withSubscriptions(subscriptions.isEmpty() ? null : subscriptions)
                .withOptions(new QueryRequestOptions().withTop(PAGE_SIZE).withSkipToken(skipToken).withResultFormat(ResultFormat.OBJECT_ARRAY));

            QueryResponse response;
            try {
                response = providers.resources(request);
            } catch (ClientAuthenticationException | MsalServiceException e) {
                throw credentialsRejected(scopeName, e);
            } catch (HttpResponseException e) {
                throw requestFailed(scopeName, e);
            }

            var nextSkipToken = response.skipToken();
            var hasNextPage = nextSkipToken != null && !nextSkipToken.isBlank();
            if (!hasNextPage && ResultTruncated.TRUE.equals(response.resultTruncated())) {
                throw new IllegalStateException(
                    "Azure Resource Graph truncated the results of '%s' without a skip token, so the remaining resources cannot be fetched. Narrow the query with includeTypes or split the fetch by subscription."
                        .formatted(scopeName)
                );
            }

            sink.next(toResources(response.data()));
            if (!hasNextPage) {
                sink.complete();
            }
            return nextSkipToken;
        }).concatMapIterable(Function.identity(), 1);
    }

    private static IllegalStateException credentialsRejected(String scopeName, RuntimeException e) {
        return new IllegalStateException(
            "Azure rejected the credentials while querying '%s'. Check the tenantId, clientId and clientSecret or the environment credentials. Details: %s"
                .formatted(scopeName, e.getMessage()),
            e
        );
    }

    private static IllegalStateException requestFailed(String scopeName, HttpResponseException e) {
        if (e.getResponse() == null) {
            return new IllegalStateException("Azure Resource Graph failed for '%s' without an HTTP response. Details: %s".formatted(scopeName, e.getMessage()), e);
        }
        var status = e.getResponse().getStatusCode();
        var advice = switch (status) {
            case 401 -> "Check the tenantId, clientId and clientSecret or the environment credentials.";
            case 403 -> "Check that the identity has the Reader role on the subscription.";
            case 400 -> "Check the subscription IDs and the includeTypes values.";
            case 404 -> "Check the subscription IDs and the tenantId.";
            case 429 -> "Azure Resource Graph is still throttling the identity after the SDK retries, so retry later or fetch fewer subscriptions per task.";
            default -> "Retry later.";
        };
        return new IllegalStateException("Azure Resource Graph returned HTTP %d for '%s'. %s Details: %s".formatted(status, scopeName, advice, e.getMessage()), e);
    }

    private static List<CloudResource> toResources(Object data) {
        if (data == null) {
            return List.of();
        }
        if (!(data instanceof List<?> rows)) {
            throw new IllegalStateException("Azure Resource Graph returned an unexpected result format, expected an array of objects.");
        }
        return rows.stream().map(Fetch::toResource).toList();
    }

    private static CloudResource toResource(Object row) {
        if (!(row instanceof Map<?, ?> columns)) {
            throw new IllegalStateException("Azure Resource Graph returned a row that is not an object.");
        }
        var id = text(columns.get("id"));
        if (id == null) {
            throw new IllegalStateException("Azure Resource Graph returned a resource without an id.");
        }
        var location = text(columns.get("location"));
        var properties = new LinkedHashMap<String, Object>();
        columns.forEach((key, value) ->
        {
            if (value != null && !PROMOTED_COLUMNS.contains(String.valueOf(key))) {
                properties.put(String.valueOf(key), value);
            }
        });

        return CloudResource.builder()
            .provider(CloudProvider.AZURE)
            .id(id.toLowerCase(Locale.ROOT))
            .type(lowerCase(text(columns.get("type"))))
            .name(text(columns.get("name")))
            .account(text(columns.get("subscriptionId")))
            .region("global".equalsIgnoreCase(location) ? null : location)
            .labels(tags(columns.get("tags")))
            .createdAt(createdAt(columns.get("systemData")))
            .properties(properties)
            .build();
    }

    static boolean isDefault(CloudResource resource) {
        var resourceGroup = lowerCase(text(resource.getProperties().get("resourceGroup")));
        var name = lowerCase(resource.getName());
        return "networkwatcherrg".equals(resourceGroup)
            || ("microsoft.network/networkwatchers".equals(resource.getType()) && name != null && name.startsWith("networkwatcher_"))
            || (resourceGroup != null && resourceGroup.startsWith("defaultresourcegroup-"))
            || (RESOURCE_GROUP_TYPE.equals(resource.getType()) && text(resource.getProperties().get("managedBy")) != null);
    }

    private static Map<String, String> tags(Object tags) {
        if (!(tags instanceof Map<?, ?> map)) {
            return Map.of();
        }
        var result = new LinkedHashMap<String, String>();
        map.forEach((key, value) ->
        {
            if (value != null) {
                result.put(String.valueOf(key), String.valueOf(value));
            }
        });
        return result;
    }

    private static Instant createdAt(Object systemData) {
        if (!(systemData instanceof Map<?, ?> map)) {
            return null;
        }
        var createdAt = text(map.get("createdAt"));
        if (createdAt == null) {
            return null;
        }
        try {
            return OffsetDateTime.parse(createdAt).toInstant();
        } catch (DateTimeException e) {
            return null;
        }
    }

    private static String text(Object value) {
        return value instanceof String string && !string.isBlank() ? string : null;
    }

    private static String lowerCase(String value) {
        return value == null ? null : value.toLowerCase(Locale.ROOT);
    }
}
