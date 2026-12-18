package io.kestra.plugin.azure.horizondb;

import java.time.OffsetDateTime;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;
import com.azure.core.credential.TokenRequestContext;

import reactor.core.publisher.Mono;

import static org.junit.jupiter.api.Assertions.assertEquals;

class AbstractHorizonDbFederatedTokenTest {
    @Test
    void entraAccessTokenForPostgresBecomesThePassword() {
        var requested = new AtomicReference<TokenRequestContext>();
        TokenCredential credential = request ->
        {
            requested.set(request);
            return Mono.just(new AccessToken("entra-token", OffsetDateTime.now().plusHours(1)));
        };

        var password = AbstractHorizonDb.accessTokenAsPassword(credential);
        var props = AbstractHorizonDb.buildConnectionProperties(true, "app-principal", false, password, null, null, null);

        assertEquals("entra-token", props.getProperty("password"));
        assertEquals("https://ossrdbms-aad.database.windows.net/.default", requested.get().getScopes().getFirst());
    }
}
