/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.qpid.server.security.auth.manager.oauth2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.net.ConnectException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.cert.X509Certificate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSession;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import org.apache.qpid.server.model.Broker;
import org.apache.qpid.server.model.BrokerTestHelper;
import org.apache.qpid.server.model.ConfiguredObject;
import org.apache.qpid.server.model.NamedAddressSpace;
import org.apache.qpid.server.model.State;
import org.apache.qpid.server.security.auth.AuthenticationResult;
import org.apache.qpid.server.security.auth.manager.CachingAuthenticationProvider;
import org.apache.qpid.server.security.auth.manager.oauth2.IdentityResolverException.Reason;
import org.apache.qpid.server.security.auth.manager.oauth2.cloudfoundry.CloudFoundryOAuth2IdentityResolverService;
import org.apache.qpid.server.security.auth.manager.oauth2.facebook.FacebookIdentityResolverService;
import org.apache.qpid.server.security.auth.manager.oauth2.github.GitHubOAuth2IdentityResolverService;
import org.apache.qpid.server.security.auth.manager.oauth2.google.GoogleOAuth2IdentityResolverService;
import org.apache.qpid.server.security.auth.manager.oauth2.keycloak.KeycloakOAuth2IdentityResolverService;
import org.apache.qpid.server.security.auth.manager.oauth2.microsoftlive.MicrosoftLiveOAuth2IdentityResolverService;
import org.apache.qpid.server.security.auth.sasl.SaslNegotiator;
import org.apache.qpid.server.security.auth.sasl.oauth2.OAuth2Negotiator;
import org.apache.qpid.test.utils.UnitTestBase;
import org.apache.qpid.test.utils.tls.TlsResource;
import org.apache.qpid.test.utils.tls.TlsResourceExtension;

@ExtendWith({ TlsResourceExtension.class })
public class OAuth2AuthenticationProviderImplTest extends UnitTestBase
{
    private static final String TEST_ENDPOINT_HOST = "localhost";
    private static final String TEST_AUTHORIZATION_ENDPOINT_PATH = "/testauth";
    private static final String TEST_TOKEN_ENDPOINT_PATH = "/testtoken";
    private static final String TEST_IDENTITY_RESOLVER_ENDPOINT_PATH = "/testidresolver";
    private static final String TEST_POST_LOGOUT_PATH = "/testpostlogout";
    static final String UTF8 = StandardCharsets.UTF_8.name();
    static final String TEST_CLIENT_ID = "testClientId";
    static final String TEST_CLIENT_SECRET = "testClientSecret";
    private static final String TEST_IDENTITY_RESOLVER_TYPE = CloudFoundryOAuth2IdentityResolverService.TYPE;
    private static final String TEST_AUTHORIZATION_ENDPOINT_URI_PATTERN = "https://%s:%d%s";
    private static final String TEST_TOKEN_ENDPOINT_URI_PATTERN = "https://%s:%d%s";
    private static final String TEST_AUTHORIZATION_ENDPOINT_NEEDS_AUTH = "true";
    private static final String TEST_IDENTITY_RESOLVER_ENDPOINT_URI_PATTERN = "https://%s:%d%s";
    private static final String TEST_POST_LOGOUT_URI_PATTERN = "https://%s:%d%s";
    private static final String TEST_SCOPE = "testScope";
    private static final String TEST_TRUST_STORE_NAME = null;
    private static final String TEST_VALID_AUTHORIZATION_CODE = "validAuthorizationCode";
    private static final String TEST_INVALID_AUTHORIZATION_CODE = "invalidAuthorizationCode";
    private static final String TEST_VALID_ACCESS_TOKEN = "validAccessToken";
    private static final String TEST_INVALID_ACCESS_TOKEN = "invalidAccessToken";
    private static final String TEST_USER_NAME = "testUser";
    private static final String TEST_REDIRECT_URI = "localhost:23523";

    private OAuth2AuthenticationProvider<?> _authProvider;
    private OAuth2MockEndpointHolder _server;

    @BeforeAll
    public void setUp(final TlsResource tls) throws Exception
    {
        final Path keyStore = tls.createSelfSignedKeyStore("CN=localhost");
        _server = new OAuth2MockEndpointHolder(keyStore.toFile().getAbsolutePath(),
                tls.getSecret(),
                tls.getKeyStoreType());
        _server.start();

        final Broker<?> broker = BrokerTestHelper.createBrokerMock();
        final Map<String, Object> authProviderAttributes = new HashMap<>();
        authProviderAttributes.put(ConfiguredObject.NAME, "testOAuthProvider");
        authProviderAttributes.put("clientId", TEST_CLIENT_ID);
        authProviderAttributes.put("clientSecret", TEST_CLIENT_SECRET);
        authProviderAttributes.put("identityResolverType", TEST_IDENTITY_RESOLVER_TYPE);
        authProviderAttributes.put("authorizationEndpointURI",
                                   String.format(TEST_AUTHORIZATION_ENDPOINT_URI_PATTERN,
                                                 TEST_ENDPOINT_HOST,
                                                 _server.getPort(),
                                                 TEST_AUTHORIZATION_ENDPOINT_PATH));
        authProviderAttributes.put("tokenEndpointURI",
                                   String.format(TEST_TOKEN_ENDPOINT_URI_PATTERN,
                                                 TEST_ENDPOINT_HOST,
                                                 _server.getPort(),
                                                 TEST_TOKEN_ENDPOINT_PATH));
        authProviderAttributes.put("tokenEndpointNeedsAuth", TEST_AUTHORIZATION_ENDPOINT_NEEDS_AUTH);
        authProviderAttributes.put("identityResolverEndpointURI",
                                   String.format(TEST_IDENTITY_RESOLVER_ENDPOINT_URI_PATTERN,
                                                 TEST_ENDPOINT_HOST,
                                                 _server.getPort(),
                                                 TEST_IDENTITY_RESOLVER_ENDPOINT_PATH));
        authProviderAttributes.put("postLogoutURI",
                                   String.format(TEST_POST_LOGOUT_URI_PATTERN,
                                                 TEST_ENDPOINT_HOST,
                                                 _server.getPort(),
                                                 TEST_POST_LOGOUT_PATH));
        authProviderAttributes.put("scope", TEST_SCOPE);
        authProviderAttributes.put("trustStore", TEST_TRUST_STORE_NAME);

        setTestSystemProperty(CachingAuthenticationProvider.AUTHENTICATION_CACHE_MAX_SIZE, "0");
        _authProvider = new OAuth2AuthenticationProviderImpl(authProviderAttributes, broker);
        _authProvider.open();
        assertEquals(State.ACTIVE, _authProvider.getState(), "Could not successfully open authProvider");

        final TrustManager[] trustingTrustManager = new TrustManager[] {new TrustingTrustManager() };

        final SSLContext sc = SSLContext.getInstance("TLSv1.3");
        sc.init(null, trustingTrustManager, new java.security.SecureRandom());
        HttpsURLConnection.setDefaultSSLSocketFactory(sc.getSocketFactory());
        HttpsURLConnection.setDefaultHostnameVerifier(new BlindHostnameVerifier());
    }

    @AfterAll
    public void tearDown() throws Exception
    {
        if (_server != null)
        {
            _server.stop();
        }
    }

    @Test
    public void testGetSecureOnlyMechanisms()
    {
        assertEquals(List.of(OAuth2Negotiator.MECHANISM), _authProvider.getSecureOnlyMechanisms(),
                "OAuth2 should be a secure only mechanism");
    }

    @Test
    public void testAuthenticateViaSasl() throws Exception
    {
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, createMockIdentityResolverEndpoint()));
        final SaslNegotiator negotiator = _authProvider.createSaslNegotiator(OAuth2Negotiator.MECHANISM, null, null);
        final AuthenticationResult authenticationResult = negotiator.handleResponse(("auth=Bearer " + TEST_VALID_ACCESS_TOKEN + "\1\1").getBytes(UTF8));

        assertSuccess(authenticationResult);
    }

    @Test
    public void testFailAuthenticateViaSasl() throws Exception
    {
        final OAuth2MockEndpoint mockIdentityResolverEndpoint = createMockIdentityResolverEndpoint();
        mockIdentityResolverEndpoint.putExpectedParameter("token", TEST_INVALID_ACCESS_TOKEN);
        mockIdentityResolverEndpoint.setResponse(400, "{\"error\":\"invalid_token\"}");
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, mockIdentityResolverEndpoint));

        final SaslNegotiator negotiator = _authProvider.createSaslNegotiator(OAuth2Negotiator.MECHANISM, null, null);
        final AuthenticationResult authenticationResult = negotiator.handleResponse(("auth=Bearer " + TEST_INVALID_ACCESS_TOKEN + "\1\1").getBytes(UTF8));
        assertFailure(authenticationResult, "invalid_token");
        assertInstanceOf(InvalidTokenException.class, authenticationResult.getCause());
    }

    @Test
    public void testAuthenticateViaAuthorizationCode()
    {
        final Map<String, OAuth2MockEndpoint> mockEndpoints = Map.of(TEST_TOKEN_ENDPOINT_PATH, createMockTokenEndpoint(),
                TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, createMockIdentityResolverEndpoint());
        _server.setEndpoints(mockEndpoints);

        final NamedAddressSpace mockAddressSpace = mock(NamedAddressSpace.class);
        when(mockAddressSpace.getName()).thenReturn("mock");

        final AuthenticationResult authenticationResult =
                _authProvider.authenticateViaAuthorizationCode(TEST_VALID_AUTHORIZATION_CODE, TEST_REDIRECT_URI,
                                                               mockAddressSpace);
        assertSuccess(authenticationResult);
    }

    @Test
    public void testFailAuthenticateViaInvalidAuthorizationCode()
    {
        final OAuth2MockEndpoint mockTokenEndpoint = createMockTokenEndpoint();
        mockTokenEndpoint.putExpectedParameter("code", TEST_INVALID_AUTHORIZATION_CODE);
        mockTokenEndpoint.setResponse(400, "{\"error\":\"invalid_grant\",\"error_description\":\"authorization grant is not valid\"}");
        final Map<String, OAuth2MockEndpoint> mockEndpoints = Map.of(TEST_TOKEN_ENDPOINT_PATH, mockTokenEndpoint,
                TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, createMockIdentityResolverEndpoint());
        _server.setEndpoints(mockEndpoints);

        final NamedAddressSpace mockAddressSpace = mock(NamedAddressSpace.class);
        when(mockAddressSpace.getName()).thenReturn("mock");

        final AuthenticationResult authenticationResult =
                _authProvider.authenticateViaAuthorizationCode(TEST_INVALID_AUTHORIZATION_CODE, TEST_REDIRECT_URI,
                                                               mockAddressSpace);
        assertFailure(authenticationResult, "invalid_grant");
    }

    @Test
    public void testAuthenticateViaAccessToken()
    {
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, createMockIdentityResolverEndpoint()));

        final AuthenticationResult authenticationResult = _authProvider.authenticateViaAccessToken(TEST_VALID_ACCESS_TOKEN,
                                                                                             null);
        assertSuccess(authenticationResult);
    }

    @Test
    public void testFailAuthenticateViaInvalidAccessToken()
    {
        final OAuth2MockEndpoint mockIdentityResolverEndpoint = createMockIdentityResolverEndpoint();
        mockIdentityResolverEndpoint.putExpectedParameter("token", TEST_INVALID_ACCESS_TOKEN);
        mockIdentityResolverEndpoint.setResponse(400, "{\"error\":\"invalid_token\"}");
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, mockIdentityResolverEndpoint));

        final AuthenticationResult authenticationResult =
                _authProvider.authenticateViaAccessToken(TEST_INVALID_ACCESS_TOKEN, null);
        assertFailure(authenticationResult, "invalid_token");
    }

    @ParameterizedTest
    @ValueSource(ints = {401, 403, 429, 500, 503})
    void providerFailureIsNotTokenRejection(final int status)
    {
        final OAuth2MockEndpoint endpoint = createMockIdentityResolverEndpoint();
        endpoint.setResponse(status, "{\"error\":\"invalid_client\",\"error_description\":\"" +
                TEST_VALID_ACCESS_TOKEN + "\"}");
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, endpoint));

        final AuthenticationResult result =
                authenticateAndAssertSafeLog(_authProvider, "reason=HTTP_ERROR, status=" + status);
        final IdentityResolverException failure = assertInstanceOf(IdentityResolverException.class, result.getCause());
        assertEquals(Reason.HTTP_ERROR, failure.getReason());
        assertEquals(status, failure.getHttpStatus());
        assertFalse(result.getCause() instanceof InvalidTokenException);
        assertFalse(result.getCause().getMessage().contains(TEST_VALID_ACCESS_TOKEN));
        assertNull(result.getMainPrincipal());
    }

    @ParameterizedTest
    @MethodSource("userInfoResolvers")
    void userInfoUnauthorizedWithoutBodyRejectsToken(final OAuth2IdentityResolverService resolver)
    {
        final OAuth2MockEndpoint endpoint = new OAuth2MockEndpoint();
        endpoint.setResponse(401, "");
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, endpoint));

        assertThrows(InvalidTokenException.class, () ->
                resolver.getUserPrincipal(_authProvider, TEST_VALID_ACCESS_TOKEN, null));
    }

    @ParameterizedTest
    @MethodSource("userInfoResolvers")
    void userInfoServerFailureCannotMasqueradeAsInvalidToken(final OAuth2IdentityResolverService resolver)
    {
        final OAuth2MockEndpoint endpoint = new OAuth2MockEndpoint();
        endpoint.setResponse(503, "{\"error\":\"invalid_token\"}");
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, endpoint));

        final IdentityResolverException failure = assertThrows(IdentityResolverException.class, () ->
                resolver.getUserPrincipal(_authProvider, TEST_VALID_ACCESS_TOKEN, null));
        assertFalse(failure instanceof InvalidTokenException);
        assertEquals(Reason.HTTP_ERROR, failure.getReason());
        assertEquals(503, failure.getHttpStatus());
    }

    @ParameterizedTest
    @MethodSource("userInfoResolvers")
    void userInfoSuccess(final OAuth2IdentityResolverService resolver) throws Exception
    {
        final OAuth2MockEndpoint endpoint = new OAuth2MockEndpoint();
        endpoint.setResponse(200, "{\"sub\":\"alice\",\"preferred_username\":\"alice\"," +
                "\"id\":\"alice\",\"login\":\"alice\"}");
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, endpoint));

        assertEquals("alice", resolver.getUserPrincipal(_authProvider, TEST_VALID_ACCESS_TOKEN, null).getName());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void facebookInvalidTokenCodeHonoursTransientFailure(final boolean transientFailure)
    {
        final OAuth2MockEndpoint endpoint = new OAuth2MockEndpoint();
        endpoint.setResponse(400, "{\"error\":{\"code\":190,\"is_transient\":" + transientFailure + "}}");
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, endpoint));

        final IdentityResolverException failure = assertThrows(IdentityResolverException.class, () ->
                new FacebookIdentityResolverService().getUserPrincipal(_authProvider, TEST_VALID_ACCESS_TOKEN, null));
        assertEquals(!transientFailure, failure instanceof InvalidTokenException);
    }

    @Test
    void malformedIdentityResponseDoesNotLogCredentials()
    {
        final OAuth2MockEndpoint endpoint = createMockIdentityResolverEndpoint();
        endpoint.setResponse(200, "not-json-" + TEST_VALID_ACCESS_TOKEN);
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, endpoint));

        authenticateAndAssertSafeLog(_authProvider, "reason=INVALID_RESPONSE, status=200");
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "{\"error\":\"invalid_client\"}"})
    void invalidSuccessfulResponseLogsDiagnostics(final String response)
    {
        final OAuth2MockEndpoint endpoint = createMockIdentityResolverEndpoint();
        endpoint.setResponse(200, response);
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, endpoint));

        authenticateAndAssertSafeLog(_authProvider, "reason=INVALID_RESPONSE, status=200");
    }

    @Test
    void missingIdentityLogsDiagnosticsWithoutResponseText()
    {
        final OAuth2MockEndpoint endpoint = createMockIdentityResolverEndpoint();
        endpoint.setResponse(200, "{\"unexpected\":\"" + TEST_VALID_ACCESS_TOKEN + "\"}");
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, endpoint));

        authenticateAndAssertSafeLog(_authProvider, "reason=MISSING_IDENTITY, status=200");
    }

    @Test
    void ioFailureLogsProviderAndExceptionClass()
    {
        final OAuth2AuthenticationProvider<?> provider = spy(_authProvider);
        final URI unavailableEndpoint = URI.create("https://127.0.0.1:" + findFreePort() +
                TEST_IDENTITY_RESOLVER_ENDPOINT_PATH);
        doReturn(unavailableEndpoint).when(provider).getIdentityResolverEndpointURI(null);

        final AuthenticationResult result =
                authenticateAndAssertSafeLog(provider, "reason=IO_FAILURE, exception=ConnectException");
        assertInstanceOf(ConnectException.class, result.getCause());
    }

    @ParameterizedTest
    @MethodSource("identityResolvers")
    void malformedIdentityResponseIncludesDiagnostics(final OAuth2IdentityResolverService resolver)
    {
        final OAuth2MockEndpoint endpoint = new OAuth2MockEndpoint();
        endpoint.setResponse(200, "not-json-" + TEST_VALID_ACCESS_TOKEN);
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, endpoint));

        final IdentityResolverException failure = assertThrows(IdentityResolverException.class, () ->
                resolver.getUserPrincipal(_authProvider, TEST_VALID_ACCESS_TOKEN, null));
        assertEquals(Reason.INVALID_RESPONSE, failure.getReason());
        assertEquals(200, failure.getHttpStatus());
    }

    @ParameterizedTest
    @MethodSource("identityResolvers")
    void missingIdentityIncludesDiagnostics(final OAuth2IdentityResolverService resolver)
    {
        final OAuth2MockEndpoint endpoint = new OAuth2MockEndpoint();
        endpoint.setResponse(200, "{}");
        _server.setEndpoints(Map.of(TEST_IDENTITY_RESOLVER_ENDPOINT_PATH, endpoint));

        final IdentityResolverException failure = assertThrows(IdentityResolverException.class, () ->
                resolver.getUserPrincipal(_authProvider, TEST_VALID_ACCESS_TOKEN, null));
        assertEquals(Reason.MISSING_IDENTITY, failure.getReason());
        assertEquals(200, failure.getHttpStatus());
    }

    private AuthenticationResult authenticateAndAssertSafeLog(final OAuth2AuthenticationProvider<?> provider,
                                                              final String expectedDiagnostic)
    {
        final Logger logger = (Logger) LoggerFactory.getLogger(OAuth2AuthenticationProviderImpl.class);
        final Level previousLevel = logger.getLevel();
        final ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.setLevel(Level.ERROR);
        logger.addAppender(appender);
        try
        {
            final AuthenticationResult result = provider.authenticateViaAccessToken(TEST_VALID_ACCESS_TOKEN, null);
            assertEquals(AuthenticationResult.AuthenticationStatus.ERROR, result.getStatus());
            assertNull(result.getMainPrincipal());
            assertEquals(1, appender.list.size());
            final ILoggingEvent event = appender.list.get(0);
            assertEquals(Level.ERROR, event.getLevel());
            assertEquals("Identity resolution failed: provider=" + provider.getName() +
                    ", resolver=" + provider.getIdentityResolverType() + ", " + expectedDiagnostic,
                    event.getFormattedMessage());
            assertFalse(event.getFormattedMessage().contains(TEST_VALID_ACCESS_TOKEN));
            assertFalse(event.getFormattedMessage().contains(TEST_CLIENT_SECRET));
            assertNull(event.getThrowableProxy(), "Untrusted provider exception details must not be logged");
            return result;
        }
        finally
        {
            logger.detachAppender(appender);
            logger.setLevel(previousLevel);
            appender.stop();
        }
    }

    private static Stream<OAuth2IdentityResolverService> userInfoResolvers()
    {
        return Stream.of(new GoogleOAuth2IdentityResolverService(), new KeycloakOAuth2IdentityResolverService(),
                new GitHubOAuth2IdentityResolverService(), new MicrosoftLiveOAuth2IdentityResolverService(),
                new FacebookIdentityResolverService());
    }

    private static Stream<OAuth2IdentityResolverService> identityResolvers()
    {
        return Stream.concat(Stream.of(new CloudFoundryOAuth2IdentityResolverService()), userInfoResolvers());
    }

    private void assertSuccess(final AuthenticationResult authenticationResult)
    {
        assertEquals(AuthenticationResult.AuthenticationStatus.SUCCESS, authenticationResult.getStatus(),
                "Authentication was not successful: " + authenticationResult.getCause());
        assertEquals(TEST_USER_NAME, authenticationResult.getMainPrincipal().getName(),
                "AuthenticationResult has the wrong Principal");
    }

    private void assertFailure(final AuthenticationResult authenticationResult, final String failureCauseString)
    {
        assertEquals(AuthenticationResult.AuthenticationStatus.ERROR, authenticationResult.getStatus(),
                "Authentication should not succeed");
        assertTrue(authenticationResult.getCause().toString().contains(failureCauseString),
                authenticationResult.getCause().toString());
        assertNull(authenticationResult.getMainPrincipal(), "AuthenticationResult has the wrong Principal");
    }

    private OAuth2MockEndpoint createMockTokenEndpoint()
    {
        final OAuth2MockEndpoint tokenEndpoint = new OAuth2MockEndpoint();
        tokenEndpoint.putExpectedParameter("grant_type", "authorization_code");
        tokenEndpoint.putExpectedParameter("response_type", "token");
        tokenEndpoint.putExpectedParameter("code", TEST_VALID_AUTHORIZATION_CODE);
        tokenEndpoint.putExpectedParameter("redirect_uri", TEST_REDIRECT_URI);
        tokenEndpoint.setExpectedMethod("POST");
        tokenEndpoint.setNeedsAuth(true);
        tokenEndpoint.setResponse(200, String.format("{\"access_token\":\"%s\"," + "\"token_type\":\"bearer\"," +
                "\"expires_in\":3600}", TEST_VALID_ACCESS_TOKEN));
        return tokenEndpoint;
    }

    private OAuth2MockEndpoint createMockIdentityResolverEndpoint()
    {
        final OAuth2MockEndpoint identityResolverEndpoint = new OAuth2MockEndpoint();
        identityResolverEndpoint.putExpectedParameter("token", TEST_VALID_ACCESS_TOKEN);
        identityResolverEndpoint.setExpectedMethod("POST");
        identityResolverEndpoint.setNeedsAuth(true);
        identityResolverEndpoint.setResponse(200, String.format("{\"user_name\":\"%s\"}", TEST_USER_NAME));
        return identityResolverEndpoint;
    }

    private static final class TrustingTrustManager implements X509TrustManager
    {
        @Override
        public void checkClientTrusted(final X509Certificate[] certs, final String authType)
        {
        }

        @Override
        public void checkServerTrusted(final X509Certificate[] certs, final String authType)
        {
        }

        @Override
        public X509Certificate[] getAcceptedIssuers()
        {
            return null;
        }
    }

    private static final class BlindHostnameVerifier implements HostnameVerifier
    {
        @Override
        public boolean verify(final String arg0, final SSLSession arg1)
        {
            return true;
        }
    }
}
