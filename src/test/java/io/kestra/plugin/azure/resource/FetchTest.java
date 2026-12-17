package io.kestra.plugin.azure.resource;

import java.io.IOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import com.azure.core.credential.TokenCredential;
import com.azure.core.exception.ClientAuthenticationException;
import com.azure.core.exception.HttpResponseException;
import com.azure.core.http.HttpResponse;
import com.azure.core.management.profile.AzureProfile;
import com.azure.resourcemanager.resourcegraph.ResourceGraphManager;
import com.azure.resourcemanager.resourcegraph.models.QueryRequest;
import com.azure.resourcemanager.resourcegraph.models.QueryResponse;
import com.azure.resourcemanager.resourcegraph.models.ResourceProviders;
import com.azure.resourcemanager.resourcegraph.models.ResultTruncated;
import com.microsoft.aad.msal4j.MsalServiceException;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.flows.Flow;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.validations.ModelValidator;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.serializers.YamlParser;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.cloudproviders.shared.CloudProvider;
import io.kestra.plugin.cloudproviders.shared.CloudResource;
import io.kestra.plugin.cloudproviders.shared.ResourceFetchOutput;
import io.kestra.plugin.cloudproviders.shared.ResourceFetchOutput.Status;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@KestraTest
class FetchTest {
    private static final String BASE_QUERY = "resources | union (resourcecontainers | where type =~ 'microsoft.resources/subscriptions/resourcegroups')";

    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private ModelValidator modelValidator;

    private static Map<String, Object> row(String id, String type, String subscriptionId, String resourceGroup) {
        var name = id.substring(id.lastIndexOf('/') + 1);
        return Map.of(
            "id", id,
            "name", name,
            "type", type,
            "subscriptionId", subscriptionId,
            "resourceGroup", resourceGroup,
            "location", "westeurope"
        );
    }

    @SafeVarargs
    private static QueryResponse page(String skipToken, Map<String, Object>... rows) {
        var response = mock(QueryResponse.class);
        when(response.data()).thenReturn(List.of(rows));
        when(response.skipToken()).thenReturn(skipToken);
        when(response.resultTruncated()).thenReturn(ResultTruncated.FALSE);
        return response;
    }

    private static HttpResponseException status(int code) {
        var httpResponse = mock(HttpResponse.class);
        when(httpResponse.getStatusCode()).thenReturn(code);
        return new HttpResponseException("HTTP %d".formatted(code), httpResponse);
    }

    private static Fetch.FetchBuilder<?, ?> task() {
        return Fetch.builder()
            .id(IdUtils.create())
            .type(Fetch.class.getName())
            .tenantId(Property.ofValue("tenant"))
            .clientId(Property.ofValue("client"))
            .clientSecret(Property.ofValue("secret"))
            .subscriptionIds(Property.ofValue(List.of("s1")));
    }

    private static ResourceFetchOutput run(Fetch task, RunContext runContext, ResourceProviders providers) throws Exception {
        var manager = mock(ResourceGraphManager.class);
        when(manager.resourceProviders()).thenReturn(providers);
        try (MockedStatic<ResourceGraphManager> mocked = mockStatic(ResourceGraphManager.class)) {
            mocked.when(() -> ResourceGraphManager.authenticate(any(TokenCredential.class), any(AzureProfile.class))).thenReturn(manager);
            return task.run(runContext);
        }
    }

    private static List<CloudResource> read(RunContext runContext, ResourceFetchOutput output) throws IOException {
        try (var input = runContext.storage().getFile(output.getUri())) {
            return FileSerde.readAll(input, CloudResource.class).collectList().block();
        }
    }

    @Test
    void mapsRowsToCloudResources() throws Exception {
        var runContext = runContextFactory.of();
        var storage = new HashMap<String, Object>(
            row("/subscriptions/S1/resourceGroups/Rg/providers/Microsoft.Storage/storageAccounts/MyStore", "microsoft.storage/storageaccounts", "s1", "Rg")
        );
        storage.put("tags", Map.of("env", "prod"));
        storage.put("sku", Map.of("name", "Standard_LRS"));
        storage.put("properties", Map.of("primaryEndpoints", Map.of("blob", "https://mystore.blob.core.windows.net/")));
        storage.put("systemData", Map.of("createdAt", "2026-01-02T03:04:05Z"));
        storage.put("managedBy", null);
        var global = new HashMap<String, Object>(row("/subscriptions/s1/resourceGroups/rg/providers/Microsoft.Network/dnszones/z", "microsoft.network/dnszones", "s1", "rg"));
        global.put("location", "global");
        var providers = mock(ResourceProviders.class);
        var response = page(null, storage, global);
        when(providers.resources(any(QueryRequest.class))).thenReturn(response);

        var output = run(task().build(), runContext, providers);

        var rows = read(runContext, output);
        assertThat(rows, hasSize(2));
        var resource = rows.getFirst();
        assertThat(resource.getProvider(), is(CloudProvider.AZURE));
        assertThat(resource.getId(), is("/subscriptions/s1/resourcegroups/rg/providers/microsoft.storage/storageaccounts/mystore"));
        assertThat(resource.getType(), is("microsoft.storage/storageaccounts"));
        assertThat(resource.getName(), is("MyStore"));
        assertThat(resource.getAccount(), is("s1"));
        assertThat(resource.getRegion(), is("westeurope"));
        assertThat(resource.getLabels(), is(Map.of("env", "prod")));
        assertThat(resource.getCreatedAt(), is(Instant.parse("2026-01-02T03:04:05Z")));
        assertThat(resource.getProperties().get("resourceGroup"), is("Rg"));
        assertThat(resource.getProperties().get("sku"), is(Map.of("name", "Standard_LRS")));
        assertThat(resource.getProperties().containsKey("id"), is(false));
        assertThat(resource.getProperties().containsKey("managedBy"), is(false));
        assertThat(rows.get(1).getRegion(), nullValue());
        assertThat(rows.get(1).getCreatedAt(), nullValue());
        assertThat(output.getComplete(), is(true));
        assertThat(output.getScopes().getFirst().getScope(), is("s1"));
    }

    @Test
    void followsSkipTokenUntilTheLastPage() throws Exception {
        var runContext = runContextFactory.of();
        var requests = new CopyOnWriteArrayList<QueryRequest>();
        var providers = mock(ResourceProviders.class);
        when(providers.resources(any(QueryRequest.class))).thenAnswer(invocation ->
        {
            var request = invocation.<QueryRequest> getArgument(0);
            requests.add(request);
            var token = request.options().skipToken();
            if (token == null) {
                return page("t1", row("/subscriptions/s1/a", "microsoft.a/b", "s1", "rg"));
            }
            return page(null, row("/subscriptions/s1/c", "microsoft.a/b", "s1", "rg"));
        });

        var output = run(task().build(), runContext, providers);

        assertThat(read(runContext, output), hasSize(2));
        assertThat(requests, hasSize(2));
        assertThat(requests.get(1).options().skipToken(), is("t1"));
        assertThat(requests.getFirst().options().top(), is(1000));
        assertThat(requests.getFirst().subscriptions(), contains("s1"));
    }

    @Test
    void maxResultsStopsPaging() throws Exception {
        var runContext = runContextFactory.of();
        var providers = mock(ResourceProviders.class);
        var response = page("t1", row("/subscriptions/s1/a", "microsoft.a/b", "s1", "rg"), row("/subscriptions/s1/b", "microsoft.a/b", "s1", "rg"));
        when(providers.resources(any(QueryRequest.class))).thenReturn(response);

        var output = run(task().maxResults(Property.ofValue(1)).build(), runContext, providers);

        assertThat(output.getSize(), is(1L));
        assertThat(output.getTruncated(), is(true));
        verify(providers, times(1)).resources(any(QueryRequest.class));
    }

    @Test
    void queriesEachSubscriptionAsItsOwnScope() throws Exception {
        var runContext = runContextFactory.of();
        var providers = mock(ResourceProviders.class);
        when(providers.resources(any(QueryRequest.class))).thenAnswer(invocation ->
        {
            var request = invocation.<QueryRequest> getArgument(0);
            var subscription = request.subscriptions().getFirst();
            if (subscription.equals("denied")) {
                throw status(403);
            }
            return page(null, row("/subscriptions/%s/a".formatted(subscription), "microsoft.a/b", subscription, "rg"));
        });

        var output = run(task().subscriptionIds(Property.ofValue(List.of("s1", "denied", "s2"))).build(), runContext, providers);

        assertThat(output.getScopes().stream().map(ResourceFetchOutput.ScopeResult::getScope).toList(), contains("s1", "denied", "s2"));
        assertThat(output.getScopes().stream().map(ResourceFetchOutput.ScopeResult::getStatus).toList(), contains(Status.COMPLETE, Status.FAILED, Status.COMPLETE));
        assertThat(
            output.getScopes().get(1).getError(), is("Azure Resource Graph returned HTTP 403 for 'denied'. Check that the identity has the Reader role on the subscription. Details: HTTP 403")
        );
        assertThat(output.getComplete(), is(false));
        assertThat(read(runContext, output).stream().map(CloudResource::getAccount).toList(), contains("s1", "s2"));
    }

    @Test
    void fetchesEachVisibleSubscriptionWhenNoneIsSet() throws Exception {
        var runContext = runContextFactory.of();
        var requests = new CopyOnWriteArrayList<QueryRequest>();
        var providers = mock(ResourceProviders.class);
        when(providers.resources(any(QueryRequest.class))).thenAnswer(invocation ->
        {
            var request = invocation.<QueryRequest> getArgument(0);
            requests.add(request);
            if (request.query().equals(Fetch.SUBSCRIPTIONS_QUERY)) {
                return page(null, Map.of("subscriptionId", "s1"), Map.of("subscriptionId", "s2"));
            }
            var subscription = request.subscriptions().getFirst();
            return page(null, row("/subscriptions/%s/a".formatted(subscription), "microsoft.a/b", subscription, "rg"));
        });

        var output = run(task().subscriptionIds(null).build(), runContext, providers);

        assertThat(requests.getFirst().subscriptions(), nullValue());
        assertThat(output.getScopes().stream().map(ResourceFetchOutput.ScopeResult::getScope).toList(), contains("s1", "s2"));
        assertThat(read(runContext, output).stream().map(CloudResource::getAccount).toList(), contains("s1", "s2"));
    }

    @Test
    void failsWhenNoSubscriptionIsVisible() {
        var providers = mock(ResourceProviders.class);
        var empty = page(null);
        when(providers.resources(any(QueryRequest.class))).thenReturn(empty);

        var error = assertThrows(IllegalStateException.class, () -> run(task().subscriptionIds(null).build(), runContextFactory.of(), providers));

        assertThat(error.getMessage(), is("The identity cannot read any subscription. Grant it the Reader role on the subscriptions to fetch, or set subscriptionIds."));
    }

    @Test
    void failsWhenEveryScopeFails() {
        var providers = mock(ResourceProviders.class);
        var throttled = status(429);
        when(providers.resources(any(QueryRequest.class))).thenThrow(throttled);

        var error = assertThrows(IllegalStateException.class, () -> run(task().build(), runContextFactory.of(), providers));

        assertThat(error.getMessage().contains("throttling"), is(true));
    }

    @Test
    void explainsBadRequestsAndRejectedCredentials() {
        var providers = mock(ResourceProviders.class);
        var invalid = status(400);
        when(providers.resources(any(QueryRequest.class))).thenThrow(invalid);
        var badRequest = assertThrows(IllegalStateException.class, () -> run(task().build(), runContextFactory.of(), providers));
        assertThat(badRequest.getMessage().contains("Check the subscription IDs and the includeTypes values."), is(true));
        assertThat(badRequest.getMessage().contains("Details: HTTP 400"), is(true));

        var rejected = status(401);
        when(providers.resources(any(QueryRequest.class))).thenThrow(rejected);
        var unauthorized = assertThrows(IllegalStateException.class, () -> run(task().build(), runContextFactory.of(), providers));
        assertThat(unauthorized.getMessage().contains("clientSecret"), is(true));
    }

    @Test
    void reportsCredentialFailureWithoutAResponse() {
        var providers = mock(ResourceProviders.class);
        when(providers.resources(any(QueryRequest.class))).thenThrow(new ClientAuthenticationException("bad", null));

        var error = assertThrows(IllegalStateException.class, () -> run(task().build(), runContextFactory.of(), providers));

        assertThat(error.getMessage().contains("Check the tenantId, clientId and clientSecret"), is(true));
        assertThat(error.getMessage().contains("Details: bad"), is(true));
    }

    @Test
    void reportsRejectedClientSecret() {
        var providers = mock(ResourceProviders.class);
        var rejected = new MsalServiceException("AADSTS700038: not a valid application identifier", "unauthorized_client");
        when(providers.resources(any(QueryRequest.class))).thenThrow(rejected);

        var error = assertThrows(IllegalStateException.class, () -> run(task().build(), runContextFactory.of(), providers));

        assertThat(error.getMessage().contains("Azure rejected the credentials while querying 's1'"), is(true));
        assertThat(error.getMessage().contains("AADSTS700038"), is(true));
    }

    @Test
    void failsInsteadOfCompletingWhenResultsAreTruncatedWithoutSkipToken() throws Exception {
        var truncated = page(null, row("/subscriptions/s1/a", "microsoft.a/b", "s1", "rg"));
        when(truncated.resultTruncated()).thenReturn(ResultTruncated.TRUE);
        var providers = mock(ResourceProviders.class);
        when(providers.resources(any(QueryRequest.class))).thenReturn(truncated);

        var error = assertThrows(IllegalStateException.class, () -> run(task().build(), runContextFactory.of(), providers));

        assertThat(error.getMessage().contains("truncated"), is(true));
    }

    @Test
    void marksPlatformManagedResourcesAsExcludedUnlessIncludeDefaults() throws Exception {
        var managedGroup = new HashMap<String, Object>(row("/subscriptions/s1/resourceGroups/MC_rg", "microsoft.resources/subscriptions/resourcegroups", "s1", "MC_rg"));
        managedGroup.put("managedBy", "/subscriptions/s1/resourceGroups/rg/providers/Microsoft.ContainerService/managedClusters/aks");
        var vmDisk = new HashMap<String, Object>(row("/subscriptions/s1/disk", "microsoft.compute/disks", "s1", "rg"));
        vmDisk.put("managedBy", "/subscriptions/s1/vm");
        var rows = List.of(
            row("/subscriptions/s1/resourceGroups/NetworkWatcherRG", "microsoft.resources/subscriptions/resourcegroups", "s1", "NetworkWatcherRG"),
            row("/subscriptions/s1/NetworkWatcher_westeurope", "microsoft.network/networkwatchers", "s1", "custom"),
            row("/subscriptions/s1/resourceGroups/DefaultResourceGroup-WEU", "microsoft.resources/subscriptions/resourcegroups", "s1", "DefaultResourceGroup-WEU"),
            managedGroup,
            row("/subscriptions/s1/ws", "microsoft.operationalinsights/workspaces", "s1", "DefaultResourceGroup-WEU"),
            row("/subscriptions/s1/aks-node", "microsoft.compute/virtualmachinescalesets", "s1", "MC_rg"),
            row("/subscriptions/s1/watcher", "microsoft.network/networkwatchers", "s1", "NetworkWatcherRG"),
            vmDisk,
            row("/subscriptions/s1/real", "microsoft.storage/storageaccounts", "s1", "rg")
        );
        var providers = mock(ResourceProviders.class);
        var response = page(null);
        when(response.data()).thenReturn(rows);
        when(providers.resources(any(QueryRequest.class))).thenReturn(response);

        var runContext = runContextFactory.of();
        var withoutDefaults = read(runContext, run(task().build(), runContext, providers));
        var withDefaults = read(runContext, run(task().includeDefaults(Property.ofValue(true)).build(), runContext, providers));

        assertThat(withoutDefaults.stream().map(CloudResource::isExcluded).toList(), contains(true, true, true, true, false, false, false, false, false));
        assertThat(withDefaults.stream().noneMatch(CloudResource::isExcluded), is(true));
    }

    @Test
    void pushesOnlyExactTypesToTheQuery() {
        assertThat(Fetch.query(List.of()), is("%s | order by id asc".formatted(BASE_QUERY)));
        assertThat(
            Fetch.query(List.of("Microsoft.Storage/storageAccounts", "microsoft.compute/virtualMachines", "microsoft.storage/storageaccounts")),
            is("%s | where type in~ ('microsoft.storage/storageaccounts', 'microsoft.compute/virtualmachines') | order by id asc".formatted(BASE_QUERY))
        );
        assertThat(Fetch.query(List.of("microsoft.storage/storageaccounts", "microsoft.compute/*")), is("%s | order by id asc".formatted(BASE_QUERY)));
    }

    @Test
    void neverEmbedsAMaliciousTypeInTheQuery() throws Exception {
        var malicious = "microsoft.storage/storageaccounts') | where 1 == 1 //";
        assertThat(Fetch.query(List.of(malicious)), is("%s | order by id asc".formatted(BASE_QUERY)));

        var queries = new CopyOnWriteArrayList<String>();
        var providers = mock(ResourceProviders.class);
        when(providers.resources(any(QueryRequest.class))).thenAnswer(invocation ->
        {
            queries.add(((QueryRequest) invocation.getArgument(0)).query());
            return page(null, row("/subscriptions/s1/a", "microsoft.storage/storageaccounts", "s1", "rg"));
        });

        var runContext = runContextFactory.of();
        var output = run(task().includeTypes(Property.ofValue(List.of(malicious))).build(), runContext, providers);

        assertThat(queries, contains("%s | order by id asc".formatted(BASE_QUERY)));
        assertThat(read(runContext, output).stream().filter(resource -> !resource.isExcluded()).toList(), hasSize(0));
    }

    @Test
    void flowUsingTheTaskParsesAndValidates() {
        var flow = YamlParser.parse("""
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
                includeTypes:
                  - Microsoft.Storage/storageAccounts
                labels:
                  env: production
                maxResults: 100
            """, Flow.class);

        assertThat(modelValidator.isValid(flow).isPresent(), is(false));
    }
}
