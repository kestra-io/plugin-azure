package io.kestra.plugin.azure.function;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.azure.proxy.FakeProxy;

import jakarta.inject.Inject;

import static io.kestra.plugin.azure.proxy.FakeProxy.PASSWORD;
import static io.kestra.plugin.azure.proxy.FakeProxy.USER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class HttpFunctionProxyTest {
    @Inject
    RunContextFactory runContextFactory;

    @Test
    void requestGoesThroughTheAuthenticatedProxy() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var task = HttpFunction.builder()
                .id("function-" + IdUtils.create())
                .type(HttpFunction.class.getName())
                .url(Property.ofValue("http://function.example.test/api/hello"))
                .httpMethod(Property.ofValue("GET"))
                .proxy(proxy.configuration(PASSWORD))
                .build();

            var output = task.run(runContextFactory.of());

            assertEquals("hello", output.getRepsonseBody());
            assertEquals("GET http://function.example.test/api/hello", proxy.authenticatedRequests.getFirst());
        }
    }

    @Test
    void wrongProxyPasswordFailsWithoutReachingTheFunction() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var task = HttpFunction.builder()
                .id("function-" + IdUtils.create())
                .type(HttpFunction.class.getName())
                .url(Property.ofValue("http://function.example.test/api/hello"))
                .httpMethod(Property.ofValue("GET"))
                .proxy(proxy.configuration("wrong"))
                .build();

            var error = assertThrows(RuntimeException.class, () -> task.run(runContextFactory.of()));

            assertTrue(proxy.authenticatedRequests.isEmpty());
            assertFalse(String.valueOf(error.getMessage()).contains("wrong"));
        }
    }
}
