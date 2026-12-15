package io.kestra.plugin.azure.proxy;

import java.net.Proxy;

import org.junit.jupiter.api.Test;

import com.azure.core.amqp.ProxyAuthenticationType;

import io.kestra.plugin.azure.client.AzureProxies;
import io.kestra.plugin.azure.shared.AzureProxyService.ResolvedProxy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AzureProxiesTest {
    @Test
    void cosmosGatewayProxyCarriesTheAddressAndTheCredentials() {
        var options = AzureProxies.cosmosGatewayProxy(new ResolvedProxy(Proxy.Type.HTTP, "proxy.example.test", 3128, "user", "secret"));

        assertEquals(com.azure.core.http.ProxyOptions.Type.HTTP, options.getType());
        assertEquals("proxy.example.test", options.getAddress().getHostString());
        assertEquals(3128, options.getAddress().getPort());
        assertEquals("user", options.getUsername());
        assertEquals("secret", options.getPassword());
    }

    @Test
    void cosmosGatewayProxyWithoutCredentialsSendsNone() {
        var options = AzureProxies.cosmosGatewayProxy(new ResolvedProxy(Proxy.Type.HTTP, "proxy.example.test", 3128, null, null));

        assertEquals(null, options.getUsername());
        assertEquals(null, options.getPassword());
    }

    @Test
    void cosmosRejectsSocksWithAnActionableMessage() {
        var error = assertThrows(IllegalArgumentException.class, () -> AzureProxies.cosmosGatewayProxy(new ResolvedProxy(Proxy.Type.SOCKS, "proxy.example.test", 1080, null, null)));

        assertTrue(error.getMessage().contains("use `type: HTTP`"), error.getMessage());
    }

    @Test
    void amqpProxyUsesBasicAuthenticationWithCredentials() {
        var options = AzureProxies.amqpProxyOptions(new ResolvedProxy(Proxy.Type.HTTP, "proxy.example.test", 3128, "user", "secret"));

        assertEquals(ProxyAuthenticationType.BASIC, options.getAuthentication());
        assertEquals(Proxy.Type.HTTP, options.getProxyAddress().type());
        assertTrue(options.hasUserDefinedCredentials());
        assertEquals("user", options.getCredential().getUserName());
        assertEquals("secret", new String(options.getCredential().getPassword()));
    }

    @Test
    void amqpProxyWithoutCredentialsUsesNoAuthentication() {
        var options = AzureProxies.amqpProxyOptions(new ResolvedProxy(Proxy.Type.HTTP, "proxy.example.test", 3128, null, null));

        assertEquals(ProxyAuthenticationType.NONE, options.getAuthentication());
        assertFalse(options.hasUserDefinedCredentials());
    }

    @Test
    void amqpRejectsSocksWithAnActionableMessage() {
        var error = assertThrows(IllegalArgumentException.class, () -> AzureProxies.amqpProxyOptions(new ResolvedProxy(Proxy.Type.SOCKS, "proxy.example.test", 1080, null, null)));

        assertTrue(error.getMessage().contains("use `type: HTTP`"), error.getMessage());
    }
}
