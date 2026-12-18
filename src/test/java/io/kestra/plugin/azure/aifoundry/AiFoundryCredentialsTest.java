package io.kestra.plugin.azure.aifoundry;

import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.azure.identity.ClientAssertionCredential;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class AiFoundryCredentialsTest {
    @Inject
    RunContextFactory runContextFactory;

    @Test
    void federatedTokenSelectsClientAssertionCredential() throws Exception {
        var credential = AiFoundryCredentials.tokenCredential(
            runContextFactory.of(),
            Optional.empty(),
            Property.ofValue("tenant"),
            Property.ofValue("client"),
            null,
            Property.ofValue("token")
        );

        assertInstanceOf(ClientAssertionCredential.class, credential);
    }

    @Test
    void federatedTokenWithoutClientIdFails() {
        assertThrows(
            IllegalArgumentException.class, () -> AiFoundryCredentials.tokenCredential(
                runContextFactory.of(),
                Optional.empty(),
                Property.ofValue("tenant"),
                null,
                null,
                Property.ofValue("token")
            )
        );
    }

    @Test
    void blankFederatedTokenFailsInsteadOfFallingBack() {
        assertThrows(
            IllegalArgumentException.class, () -> AiFoundryCredentials.tokenCredential(
                runContextFactory.of(),
                Optional.empty(),
                Property.ofValue("tenant"),
                Property.ofValue("client"),
                null,
                Property.ofValue(" ")
            )
        );
    }
}
