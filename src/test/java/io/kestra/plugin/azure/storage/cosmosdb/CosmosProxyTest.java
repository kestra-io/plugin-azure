package io.kestra.plugin.azure.storage.cosmosdb;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.azure.proxy.FakeProxy;

import jakarta.inject.Inject;

import static io.kestra.plugin.azure.proxy.FakeProxy.PASSWORD;
import static io.kestra.plugin.azure.proxy.FakeProxy.USER;

@KestraTest
class CosmosProxyTest {
    @Inject
    RunContextFactory runContextFactory;

    @Test
    void gatewayModeSendsBasicCredentialsToTheProxy() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var task = Query.builder()
                .id("cosmos-" + IdUtils.create())
                .type(Query.class.getName())
                .connectionString(Property.ofValue("AccountEndpoint=https://account.documents.azure.com:443/;AccountKey=dGVzdC1rZXk=;"))
                .databaseId(Property.ofValue("db"))
                .containerId(Property.ofValue("container"))
                .query(Property.ofValue("SELECT * FROM c"))
                .proxy(proxy.configuration(PASSWORD))
                .build();

            proxy.awaitAuthenticated(() -> task.run(runContextFactory.of()));

            proxy.assertPreemptive("CONNECT account.documents.azure.com:443");
        }
    }
}
