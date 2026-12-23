package io.kestra.plugin.azure.devops.pipelines;

import org.junit.jupiter.api.Test;

import com.azure.identity.ClientAssertionCredential;
import com.azure.identity.ClientSecretCredential;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;

import jakarta.inject.Inject;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class DevOpsFederatedCredentialsTest {
    @Inject
    RunContextFactory runContextFactory;

    @Test
    void federatedTokenSelectsClientAssertionCredential() throws Exception {
        var task = task(Property.ofValue("token"), null);

        assertInstanceOf(ClientAssertionCredential.class, task.credentials(runContextFactory.of()));
    }

    @Test
    void clientSecretWinsOverFederatedToken() throws Exception {
        var task = task(Property.ofValue("token"), Property.ofValue("secret"));

        assertInstanceOf(ClientSecretCredential.class, task.credentials(runContextFactory.of()));
    }

    @Test
    void blankFederatedTokenFailsInsteadOfFallingBack() {
        var task = task(Property.ofValue(" "), null);

        assertThrows(IllegalArgumentException.class, () -> task.credentials(runContextFactory.of()));
    }

    private static Get task(Property<String> federatedToken, Property<String> clientSecret) {
        return Get.builder()
            .id("get-%s".formatted(IdUtils.create()))
            .type(Get.class.getName())
            .tenantId(Property.ofValue("tenant"))
            .clientId(Property.ofValue("client"))
            .federatedToken(federatedToken)
            .clientSecret(clientSecret)
            .build();
    }
}
