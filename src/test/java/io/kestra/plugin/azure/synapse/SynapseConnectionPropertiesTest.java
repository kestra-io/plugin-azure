package io.kestra.plugin.azure.synapse;

import java.time.OffsetDateTime;

import org.junit.jupiter.api.Test;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;
import com.azure.identity.ClientSecretCredential;
import com.azure.identity.DefaultAzureCredential;

import reactor.core.publisher.Mono;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SynapseConnectionPropertiesTest {
    @Test
    void shouldSetSqlAuthenticationProperties() {
        var properties = SynapseConnection.buildConnectionProperties("sales", "alice", "s3cret", null);

        assertThat(properties.getProperty("databaseName"), is("sales"));
        assertThat(properties.getProperty("user"), is("alice"));
        assertThat(properties.getProperty("password"), is("s3cret"));
        assertThat(properties.getProperty("accessToken"), nullValue());
    }

    @Test
    void shouldSetAccessTokenAndNoCredentialsForEntraId() {
        var properties = SynapseConnection.buildConnectionProperties("sales", null, null, "token-value");

        assertThat(properties.getProperty("accessToken"), is("token-value"));
        assertThat(properties.getProperty("user"), nullValue());
        assertThat(properties.getProperty("password"), nullValue());
    }

    @Test
    void shouldRequireEncryptedAndVerifiedConnection() {
        var properties = SynapseConnection.buildConnectionProperties("sales", "alice", "s3cret", null);

        assertThat(properties.getProperty("encrypt"), is("true"));
        assertThat(properties.getProperty("trustServerCertificate"), is("false"));
        assertThat(properties.getProperty("loginTimeout"), is("30"));
    }

    @Test
    void shouldKeepDatabaseNameVerbatimSoItCannotInjectDriverParameters() {
        var database = "sales;trustServerCertificate=true;encrypt=false}";

        var properties = SynapseConnection.buildConnectionProperties(database, "alice", "s3cret", null);

        assertThat(properties.getProperty("databaseName"), is(database));
        assertThat(properties.getProperty("trustServerCertificate"), is("false"));
        assertThat(properties.getProperty("encrypt"), is("true"));
    }

    @Test
    void shouldResolveSqlAuthentication() {
        var authentication = SynapseConnection.resolveAuthentication("alice", "s3cret", null, null, null, null);

        assertThat(authentication, is(SynapseConnection.Authentication.SQL));
    }

    @Test
    void shouldResolveEntraIdForServicePrincipal() {
        var authentication = SynapseConnection.resolveAuthentication(null, null, "tenant", "client", "secret", null);

        assertThat(authentication, is(SynapseConnection.Authentication.ENTRA_ID));
    }

    @Test
    void shouldResolveEntraIdForServicePrincipalWithCertificate() {
        var authentication = SynapseConnection.resolveAuthentication(null, null, "tenant", "client", null, "pem");

        assertThat(authentication, is(SynapseConnection.Authentication.ENTRA_ID));
    }

    @Test
    void shouldFallBackToEntraIdDefaultCredentialWhenNothingIsSet() {
        var authentication = SynapseConnection.resolveAuthentication(null, null, null, null, null, null);

        assertThat(authentication, is(SynapseConnection.Authentication.ENTRA_ID));
    }

    @Test
    void shouldAllowTenantOnlyForTheDefaultCredentialChain() {
        var authentication = SynapseConnection.resolveAuthentication(null, null, "tenant", null, null, null);

        assertThat(authentication, is(SynapseConnection.Authentication.ENTRA_ID));
    }

    @Test
    void shouldTreatBlankValuesAsUnset() {
        var authentication = SynapseConnection.resolveAuthentication(" ", "", "tenant", "client", "secret", null);

        assertThat(authentication, is(SynapseConnection.Authentication.ENTRA_ID));
    }

    @Test
    void shouldRejectMixingSqlAndEntraIdProperties() {
        var exception = assertThrows(
            IllegalArgumentException.class,
            () -> SynapseConnection.resolveAuthentication("alice", "s3cret", "tenant", "client", "secret", null)
        );

        assertThat(exception.getMessage(), containsString("Keep only one"));
    }

    @Test
    void shouldRejectUsernameWithoutPassword() {
        var exception = assertThrows(
            IllegalArgumentException.class,
            () -> SynapseConnection.resolveAuthentication("alice", null, null, null, null, null)
        );

        assertThat(exception.getMessage(), containsString("`username` and `password`"));
    }

    @Test
    void shouldRejectPasswordWithoutUsername() {
        assertThrows(
            IllegalArgumentException.class,
            () -> SynapseConnection.resolveAuthentication(null, "s3cret", null, null, null, null)
        );
    }

    @Test
    void shouldRejectClientSecretWithoutTenantAndClient() {
        var exception = assertThrows(
            IllegalArgumentException.class,
            () -> SynapseConnection.resolveAuthentication(null, null, null, "client", "secret", null)
        );

        assertThat(exception.getMessage(), containsString("`tenantId` and `clientId`"));
    }

    @Test
    void shouldRejectCertificateWithoutTenantAndClient() {
        assertThrows(
            IllegalArgumentException.class,
            () -> SynapseConnection.resolveAuthentication(null, null, "tenant", null, null, "pem")
        );
    }

    @Test
    void shouldBuildClientSecretCredential() {
        var credential = SynapseConnection.tokenCredential("tenant", "client", "secret", null);

        assertThat(credential, instanceOf(ClientSecretCredential.class));
    }

    @Test
    void shouldBuildDefaultCredentialWhenNoServicePrincipalIsGiven() {
        var credential = SynapseConnection.tokenCredential(null, null, null, null);

        assertThat(credential, instanceOf(DefaultAzureCredential.class));
    }

    @Test
    void shouldReturnTheAccessTokenValue() {
        var credential = mock(TokenCredential.class);
        when(credential.getToken(argThat(context -> context.getScopes().contains(SynapseConnection.ENTRA_SCOPE))))
            .thenReturn(Mono.just(new AccessToken("the-token", OffsetDateTime.now().plusHours(1))));

        assertThat(SynapseConnection.accessToken(credential), is("the-token"));
    }

    @Test
    void shouldFailWhenNoTokenIsReturned() {
        var credential = mock(TokenCredential.class);
        when(credential.getToken(argThat(context -> true))).thenReturn(Mono.empty());

        var exception = assertThrows(IllegalStateException.class, () -> SynapseConnection.accessToken(credential));

        assertThat(exception.getMessage(), containsString("returned no access token"));
    }

    @Test
    void shouldWrapCredentialFailuresWithActionableMessage() {
        var credential = mock(TokenCredential.class);
        when(credential.getToken(argThat(context -> true))).thenReturn(Mono.error(new RuntimeException("AADSTS7000215: Invalid client secret")));

        var exception = assertThrows(IllegalStateException.class, () -> SynapseConnection.accessToken(credential));

        assertThat(exception.getMessage(), containsString("Invalid client secret"));
        assertThat(exception.getMessage(), containsString("Check the service principal credentials"));
    }
}