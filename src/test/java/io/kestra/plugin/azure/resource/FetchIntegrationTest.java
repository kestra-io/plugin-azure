package io.kestra.plugin.azure.resource;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;
import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import com.azure.core.management.AzureEnvironment;
import com.azure.core.management.profile.AzureProfile;
import com.azure.resourcemanager.resourcegraph.ResourceGraphManager;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.azure.AbstractFlociTest;
import io.kestra.plugin.cloudproviders.shared.CloudResource;
import io.kestra.plugin.cloudproviders.shared.ResourceFetchOutput;

import io.netty.handler.ssl.SslContextBuilder;
import jakarta.inject.Inject;
import reactor.core.publisher.Mono;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

@KestraTest
class FetchIntegrationTest extends AbstractFlociTest {
    private static final String GROUP = "kestra-it-%s".formatted(IdUtils.create().toLowerCase());
    private static final String STORAGE = "kestrait%s".formatted(IdUtils.create().toLowerCase().substring(0, 10));

    @Inject
    private RunContextFactory runContextFactory;

    @BeforeAll
    static void createResources() throws Exception {
        put("resourcegroups/%s?api-version=2021-04-01".formatted(GROUP), """
            {"location":"westeurope","tags":{"env":"prod"}}""");
        put("resourceGroups/%s/providers/Microsoft.Storage/storageAccounts/%s?api-version=2023-01-01".formatted(GROUP, STORAGE), """
            {"location":"westeurope","kind":"StorageV2","sku":{"name":"Standard_LRS"},"tags":{"env":"prod","team":"data"}}""");
        put("resourcegroups/NetworkWatcherRG?api-version=2021-04-01", """
            {"location":"westeurope"}""");
        put("resourceGroups/NetworkWatcherRG/providers/Microsoft.Network/networkWatchers/NetworkWatcher_westeurope?api-version=2023-09-01", """
            {"location":"westeurope"}""");
    }

    @Test
    void fetchesResourcesAndResourceGroupsFromResourceGraph() throws Exception {
        var runContext = runContextFactory.of();

        var output = run(runContext, task().build());

        assertThat(output.getComplete(), is(true));
        var byName = byName(runContext, output);
        assertThat(byName.get(GROUP).getType(), is("microsoft.resources/subscriptions/resourcegroups"));
        assertThat(byName.get(GROUP).getLabels(), is(Map.of("env", "prod")));
        assertThat(byName.get(STORAGE).getType(), is("microsoft.storage/storageaccounts"));
        assertThat(byName.get(STORAGE).getLabels(), is(Map.of("env", "prod", "team", "data")));
        assertThat(byName.get(STORAGE).getRegion(), is("westeurope"));
        assertThat(byName.get(STORAGE).getAccount(), is(floci.getSubscriptionId()));
        var watcherExcluded = records(runContext, output).stream()
            .filter(resource -> resource.getId().endsWith("/networkwatcher_westeurope"))
            .map(CloudResource::isExcluded)
            .toList();
        assertThat(watcherExcluded, contains(true));
    }

    @Test
    void fetchesOnlyTheRequestedTypeFromOneSubscription() throws Exception {
        var runContext = runContextFactory.of();
        var task = task()
            .subscriptionIds(Property.ofValue(List.of(floci.getSubscriptionId())))
            .includeTypes(Property.ofValue(List.of("Microsoft.Storage/storageAccounts")))
            .build();

        var output = run(runContext, task);

        assertThat(output.getScopes().getFirst().getScope(), is(floci.getSubscriptionId()));
        assertThat(records(runContext, output).stream().map(CloudResource::getType).distinct().toList(), contains("microsoft.storage/storageaccounts"));
        assertThat(byName(runContext, output), hasKey(STORAGE));
    }

    private static Fetch.FetchBuilder<?, ?> task() {
        return Fetch.builder()
            .id("fetch_%s".formatted(IdUtils.create()))
            .type(Fetch.class.getName())
            .tenantId(Property.ofValue(floci.getTenantId()));
    }

    // The task always targets public Azure, so the test hook hands it a client for Floci's Resource Manager endpoint.
    private static ResourceFetchOutput run(RunContext runContext, Fetch task) throws Exception {
        var environment = new AzureEnvironment(Map.of("resourceManagerEndpointUrl", "%s/".formatted(floci.getHttpsEndpoint())));
        TokenCredential credential = request -> Mono.just(new AccessToken("floci", OffsetDateTime.now().plusHours(1)));
        // An own trusted client: Reactor Netty caches its default TLS context, so the JVM trust properties set by AbstractFlociTest come too late when an earlier test made an HTTPS call.
        var sslContext = SslContextBuilder.forClient()
            .trustManager(new ByteArrayInputStream(floci.getTlsCertificate().getBytes(StandardCharsets.UTF_8)))
            .build();
        var httpClient = new NettyAsyncHttpClientBuilder(reactor.netty.http.client.HttpClient.create().secure(spec -> spec.sslContext(sslContext))).build();
        var spied = spy(task);
        doReturn(
            ResourceGraphManager.configure()
                .withHttpClient(httpClient)
                .authenticate(credential, new AzureProfile(floci.getTenantId(), floci.getSubscriptionId(), environment))
        )
            .when(spied)
            .resourceGraph(any());
        return spied.run(runContext);
    }

    private static List<CloudResource> records(RunContext runContext, ResourceFetchOutput output) throws Exception {
        try (var input = runContext.storage().getFile(output.getUri())) {
            return FileSerde.readAll(input, CloudResource.class).collectList().block();
        }
    }

    private static Map<String, CloudResource> byName(RunContext runContext, ResourceFetchOutput output) throws Exception {
        return records(runContext, output).stream()
            .filter(resource -> resource.getName() != null)
            .collect(Collectors.toMap(CloudResource::getName, Function.identity(), (first, second) -> first));
    }

    private static void put(String path, String body) throws Exception {
        var uri = URI.create("%s/subscriptions/%s/%s".formatted(floci.getEndpoint(), floci.getSubscriptionId(), path));
        var response = HttpClient.newHttpClient().send(
            HttpRequest.newBuilder(uri).header("Content-Type", "application/json").PUT(HttpRequest.BodyPublishers.ofString(body)).build(),
            HttpResponse.BodyHandlers.ofString()
        );
        if (response.statusCode() >= 300) {
            throw new IllegalStateException("Floci rejected PUT %s: HTTP %d %s".formatted(path, response.statusCode(), response.body()));
        }
    }
}
