package io.kestra.plugin.azure.horizondb;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.azure.horizondb.durable.Trigger;
import io.kestra.plugin.azure.shared.FederatedCredentialService;

import jakarta.inject.Inject;
import reactor.core.publisher.Mono;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockStatic;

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

    @Test
    void federatedTokenWinsOverClientSecretAndPassword() throws Exception {
        var scopes = new ArrayList<String>();
        TokenCredential credential = request ->
        {
            scopes.addAll(request.getScopes());
            return Mono.just(new AccessToken("entra-token", OffsetDateTime.now().plusHours(1)));
        };
        var federatedToken = Property.ofValue("oidc");
        var runContext = runContextFactory.of();

        try (MockedStatic<FederatedCredentialService> mocked = mockStatic(FederatedCredentialService.class)) {
            mocked.when(() -> FederatedCredentialService.credential(any(), any(), any(), any(), any())).thenReturn(credential);

            var token = AbstractHorizonDb.resolveFederatedPassword(runContext, federatedToken, false, "principal", "static-password", "tenant", "client", "secret");
            var props = AbstractHorizonDb.buildConnectionProperties(true, "principal", false, token, "tenant", "client", "secret");

            assertEquals(List.of("https://ossrdbms-aad.database.windows.net/.default"), scopes);
            assertEquals("entra-token", props.getProperty("password"));
            assertEquals("principal", props.getProperty("user"));
            assertFalse(props.containsKey("authenticationPluginClassName"));
        }
    }
}
