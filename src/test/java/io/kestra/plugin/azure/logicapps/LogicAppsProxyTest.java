package io.kestra.plugin.azure.logicapps;

import java.time.Duration;
import java.time.OffsetDateTime;

import org.junit.jupiter.api.Test;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.azure.proxy.FakeProxy;

import jakarta.inject.Inject;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Mono;

import static io.kestra.plugin.azure.proxy.FakeProxy.PASSWORD;
import static io.kestra.plugin.azure.proxy.FakeProxy.USER;

@KestraTest
class LogicAppsProxyTest {
    @Inject
    RunContextFactory runContextFactory;

    @Test
    void resourceManagerClientSendsBasicCredentialsOnTheFirstConnect() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var task = StaticTokenTask.builder()
                .id("logic-" + IdUtils.create())
                .type(StaticTokenTask.class.getName())
                .tenantId(Property.ofValue("tenant"))
                .subscriptionId(Property.ofValue("subscription"))
                .proxy(proxy.configuration(PASSWORD))
                .build();
            var manager = task.logicManager(runContextFactory.of());

            proxy.awaitAuthenticated(() -> manager.workflows().listByResourceGroup("rg").stream().toList());

            proxy.assertPreemptive("CONNECT management.azure.com:443");
        }
    }

    @Test
    void triggerHandsItsProxyToTheTaskItBuilds() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var trigger = Trigger.builder()
                .id("trigger-" + IdUtils.create())
                .type(Trigger.class.getName())
                .tenantId(Property.ofValue("tenant"))
                .clientId(Property.ofValue("client"))
                .clientSecret(Property.ofValue("secret"))
                .subscriptionId(Property.ofValue("subscription"))
                .resourceGroupName(Property.ofValue("rg"))
                .workflowName(Property.ofValue("workflow"))
                .stateKey(Property.ofValue("proxy-" + IdUtils.create()))
                .interval(Duration.ofSeconds(60))
                .proxy(proxy.configuration(PASSWORD))
                .build();
            var context = TestsUtils.mockTrigger(runContextFactory, trigger);

            proxy.awaitAuthenticated(() -> trigger.evaluate(context.getKey(), context.getValue().context()));

            proxy.assertPreemptive("CONNECT login.microsoftonline.com:443");
        }
    }

    @SuperBuilder
    @NoArgsConstructor
    public static class StaticTokenTask extends AbstractLogicAppsTask {
        @Override
        public TokenCredential credentials(RunContext runContext) {
            return request -> Mono.just(new AccessToken("token", OffsetDateTime.now().plusHours(1)));
        }
    }
}
