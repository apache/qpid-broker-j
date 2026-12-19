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
package org.apache.qpid.server.management.plugin.servlet.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import javax.security.auth.Subject;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import jakarta.servlet.ServletConfig;
import jakarta.servlet.ServletContext;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.WriteListener;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;

import org.apache.qpid.server.configuration.IllegalConfigurationException;
import org.apache.qpid.server.management.plugin.HttpManagementConfiguration;
import org.apache.qpid.server.management.plugin.HttpManagementUtil;
import org.apache.qpid.server.management.plugin.ManagementController;
import org.apache.qpid.server.management.plugin.ManagementException;
import org.apache.qpid.server.management.plugin.ManagementRequest;
import org.apache.qpid.server.management.plugin.ResponseType;
import org.apache.qpid.server.management.plugin.controller.ControllerManagementResponse;
import org.apache.qpid.server.model.Broker;
import org.apache.qpid.server.model.IntegrityViolationException;
import org.apache.qpid.server.model.port.HttpPort;
import org.apache.qpid.server.security.SubjectExecutionContext;
import org.apache.qpid.server.security.auth.AuthenticatedPrincipal;
import org.apache.qpid.server.util.ExternalServiceException;
import org.apache.qpid.server.util.ExternalServiceTimeoutException;
import org.apache.qpid.test.utils.UnitTestBase;

class RestServletTest extends UnitTestBase
{
    private static final String REQUEST_URI = "/api/latest/groupmember/default/my-group/non-existing";
    private static final String INTERNAL_DETAILS = "Internal diagnostic\nsecond line";
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final ByteArrayOutputStream _responseBody = new ByteArrayOutputStream();
    private final ListAppender<ILoggingEvent> _appender = new ListAppender<>();
    private final ListAppender<ILoggingEvent> _conversionAppender = new ListAppender<>();

    private RestServlet _servlet;
    private ManagementController _controller;
    private HttpServletRequest _request;
    private HttpServletResponse _response;
    private Broker<?> _broker;
    private Logger _logger;
    private Level _originalLevel;
    private boolean _originalAdditive;
    private Logger _conversionLogger;
    private Level _originalConversionLevel;
    private boolean _originalConversionAdditive;

    @BeforeEach
    void setUp() throws Exception
    {
        _responseBody.reset();
        _appender.list.clear();
        _conversionAppender.list.clear();
        _logger = (Logger) LoggerFactory.getLogger(RestServlet.class);
        _originalLevel = _logger.getLevel();
        _originalAdditive = _logger.isAdditive();
        _logger.setAdditive(false);
        _appender.setContext(_logger.getLoggerContext());
        _appender.start();
        _logger.addAppender(_appender);
        _conversionLogger = (Logger) LoggerFactory.getLogger(ManagementException.class);
        _originalConversionLevel = _conversionLogger.getLevel();
        _originalConversionAdditive = _conversionLogger.isAdditive();
        _conversionLogger.setAdditive(false);
        _conversionAppender.setContext(_conversionLogger.getLoggerContext());
        _conversionAppender.start();
        _conversionLogger.addAppender(_conversionAppender);

        _servlet = new RestServlet();
        _controller = mock(ManagementController.class);
        _request = mock(HttpServletRequest.class);
        _response = mock(HttpServletResponse.class);
        _broker = mock(Broker.class);
        final ServletConfig servletConfig = mock(ServletConfig.class);
        final ServletContext servletContext = mock(ServletContext.class);
        final HttpManagementConfiguration<?> configuration = mock(HttpManagementConfiguration.class);

        when(servletConfig.getServletContext()).thenReturn(servletContext);
        when(servletConfig.getInitParameter("qpid.controller.version")).thenReturn("test");
        when(servletContext.getAttribute(HttpManagementUtil.ATTR_BROKER)).thenReturn(_broker);
        when(servletContext.getAttribute(HttpManagementUtil.ATTR_MANAGEMENT_CONFIGURATION)).thenReturn(configuration);
        when(servletContext.getAttribute("qpid.controller.chain")).thenReturn(_controller);
        when(configuration.getAllowedResponseHeaders()).thenReturn(Set.of());
        when(_controller.getVersion()).thenReturn("test");
        when(_request.getAttribute(anyString())).thenReturn(mock(HttpPort.class));
        when(_request.getServletPath()).thenReturn("/api/latest/groupmember");
        when(_request.getPathInfo()).thenReturn("/default/my-group/non-existing");
        when(_request.getRequestURI()).thenReturn(REQUEST_URI);
        when(_request.getQueryString()).thenReturn("password=confidential");
        when(_request.getHeaderNames()).thenReturn(Collections.emptyEnumeration());
        when(_response.getOutputStream()).thenReturn(new ServletOutputStream()
        {
            @Override
            public boolean isReady()
            {
                return true;
            }

            @Override
            public void setWriteListener(final WriteListener writeListener)
            {
                // These tests use synchronous response writes
            }

            @Override
            public void write(final int value)
            {
                _responseBody.write(value);
            }
        });
        _servlet.init(servletConfig);
    }

    @AfterEach
    void tearDown()
    {
        _logger.detachAppender(_appender);
        _appender.stop();
        _logger.setLevel(_originalLevel);
        _logger.setAdditive(_originalAdditive);
        _conversionLogger.detachAppender(_conversionAppender);
        _conversionAppender.stop();
        _conversionLogger.setLevel(_originalConversionLevel);
        _conversionLogger.setAdditive(_originalConversionAdditive);
    }

    @ParameterizedTest
    @MethodSource("clientErrors")
    void testClientErrorRemainsVisibleWithoutDefaultStackTrace(final String method,
                                                               final Level level,
                                                               final int statusCode) throws IOException
    {
        _logger.setLevel(level);
        final ManagementException exception = createException(statusCode);

        invoke(method, exception);

        assertErrorResponse(statusCode);
        assertEquals(level == Level.DEBUG ? 2 : 1, _appender.list.size());
        final ILoggingEvent summary = _appender.list.get(0);
        assertEquals(Level.WARN, summary.getLevel());
        final String reason = statusCode == 422 ? "IllegalStateException: Internal diagnostic second line" :
                "Internal diagnostic second line";
        assertEquals(expectedLogMessage(method, statusCode) + " user='' reason='" + reason + "'",
                summary.getFormattedMessage());
        assertNull(summary.getThrowableProxy());
        if (level == Level.DEBUG)
        {
            final ILoggingEvent diagnostic = _appender.list.get(1);
            assertEquals(Level.DEBUG, diagnostic.getLevel());
            assertEquals(expectedLogMessage(method, statusCode), diagnostic.getFormattedMessage());
            assertLoggedException(exception, diagnostic);
        }
        if (statusCode == HttpServletResponse.SC_METHOD_NOT_ALLOWED)
        {
            verify(_response).setHeader("Allow", "GET, OPTIONS");
        }
    }

    @Test
    void testConflictReasonIsVisibleAtInfo() throws IOException
    {
        _logger.setLevel(Level.INFO);
        final String uri = "/api/latest/authenticationprovider/plain";
        final String reason = "AuthenticationProvider 'plain' is in use by Port 'AMQP'.";
        final ManagementException exception = ManagementException.toManagementException(
                new IntegrityViolationException(reason), "/api/latest/authenticationprovider/", List.of("plain"));
        when(_request.getServletPath()).thenReturn("/api/latest/authenticationprovider");
        when(_request.getPathInfo()).thenReturn("/plain");
        when(_request.getRequestURI()).thenReturn(uri);

        invoke("DELETE", exception);

        assertErrorResponse(HttpServletResponse.SC_CONFLICT);
        assertEquals(1, _appender.list.size());
        final ILoggingEvent summary = _appender.list.get(0);
        assertEquals(Level.WARN, summary.getLevel());
        assertTrue(summary.getFormattedMessage().contains(reason));
        assertTrue(summary.getFormattedMessage().contains(uri));
        assertTrue(summary.getFormattedMessage().contains("status=409"));
        assertNull(summary.getThrowableProxy());
    }

    @ParameterizedTest(name = "{index}")
    @MethodSource("clientErrorReasons")
    void testClientErrorReasonIsSingleLine(final String reason, final String expectedReason) throws IOException
    {
        _logger.setLevel(Level.INFO);

        invoke("DELETE", ManagementException.createBadRequestManagementException(reason));

        assertErrorResponse(HttpServletResponse.SC_BAD_REQUEST);
        assertEquals(1, _appender.list.size());
        final ILoggingEvent summary = _appender.list.get(0);
        assertEquals(Level.WARN, summary.getLevel());
        assertEquals(expectedLogMessage("DELETE", HttpServletResponse.SC_BAD_REQUEST) +
                " user='' reason='" + expectedReason + "'", summary.getFormattedMessage());
        assertNull(summary.getThrowableProxy());
    }

    @ParameterizedTest
    @MethodSource("validationErrors")
    void testValidationFailureIsLoggedOnce(final String method,
                                           final Level level,
                                           final RuntimeException validationFailure) throws IOException
    {
        _logger.setLevel(level);
        _conversionLogger.setLevel(level);
        final ManagementException exception = ManagementException.toManagementException(
                validationFailure, "/api/latest/groupmember/", List.of("default", "my-group", "non-existing"));

        invoke(method, exception);

        assertErrorResponse(RestServlet.SC_UNPROCESSABLE_ENTITY);
        assertTrue(_conversionAppender.list.isEmpty(), "The converter must leave validation logging to the servlet");
        assertEquals(level == Level.DEBUG ? 2 : 1, _appender.list.size());
        final ILoggingEvent summary = _appender.list.get(0);
        assertEquals(Level.WARN, summary.getLevel());
        assertEquals(expectedLogMessage(method, 422) + " user='' reason='" +
                validationFailure.getClass().getSimpleName() + ": Invalid configuration second line; " +
                "caused by IllegalStateException: Invalid queue limit more details; " +
                "caused by IllegalArgumentException: Rejected value: -1'", summary.getFormattedMessage());
        assertNull(summary.getThrowableProxy());
        if (level == Level.DEBUG)
        {
            final ILoggingEvent diagnostic = _appender.list.get(1);
            assertEquals(Level.DEBUG, diagnostic.getLevel());
            assertLoggedException(exception, diagnostic);
        }
    }

    @Test
    void testValidationWarningRetainsPrincipals() throws Exception
    {
        _logger.setLevel(Level.INFO);
        _conversionLogger.setLevel(Level.INFO);
        final Subject subject = new Subject();
        final Principal operator = () -> "operator\r\nname";
        subject.getPrincipals().add(new AuthenticatedPrincipal(operator));
        subject.getPrincipals().add(() -> "z-service");
        SubjectExecutionContext.withSubject(subject, () ->
        {
            final ManagementException exception = ManagementException.toManagementException(
                    new IllegalArgumentException("Invalid configuration"), "", List.of());
            invoke("PUT", exception);
            return null;
        });

        assertErrorResponse(422);
        assertTrue(_conversionAppender.list.isEmpty());
        assertEquals(1, _appender.list.size());
        final ILoggingEvent summary = _appender.list.get(0);
        assertEquals(Level.WARN, summary.getLevel());
        assertTrue(summary.getFormattedMessage().contains("user='operator name/z-service'"));
        assertNull(summary.getThrowableProxy());
    }

    @ParameterizedTest
    @MethodSource("messageLessValidationErrors")
    void testMessageLessValidationRetainsExceptionType(final RuntimeException validationFailure) throws IOException
    {
        _logger.setLevel(Level.INFO);
        _conversionLogger.setLevel(Level.INFO);
        final ManagementException exception =
                ManagementException.toManagementException(validationFailure, "", List.of());

        invoke("PUT", exception);

        assertErrorResponse(422);
        assertTrue(_conversionAppender.list.isEmpty());
        assertEquals(1, _appender.list.size());
        final ILoggingEvent summary = _appender.list.get(0);
        assertEquals(Level.WARN, summary.getLevel());
        final String expectedReason = validationFailure.getClass().getSimpleName();
        assertTrue(summary.getFormattedMessage().contains("reason='" + expectedReason + "'"));
        assertNull(summary.getThrowableProxy());
    }

    @Test
    void testDirectValidationResponseIsLoggedOnce() throws IOException
    {
        _logger.setLevel(Level.INFO);
        _conversionLogger.setLevel(Level.INFO);

        invoke("PUT", ManagementException.createUnprocessableManagementException(INTERNAL_DETAILS));

        assertErrorResponse(422);
        assertTrue(_conversionAppender.list.isEmpty());
        assertEquals(1, _appender.list.size());
        final ILoggingEvent summary = _appender.list.get(0);
        assertEquals(Level.WARN, summary.getLevel());
        assertEquals(expectedLogMessage("PUT", 422) + " user='' reason='Internal diagnostic second line'",
                summary.getFormattedMessage());
        assertNull(summary.getThrowableProxy());
    }

    @Test
    void testValidationCauseSummaryIsBounded() throws IOException
    {
        _logger.setLevel(Level.INFO);
        _conversionLogger.setLevel(Level.INFO);
        final IllegalArgumentException first = new IllegalArgumentException("First validation detail");
        final IllegalStateException second = new IllegalStateException("Second validation detail", first);
        first.initCause(second);
        final ManagementException exception = ManagementException.toManagementException(first, "", List.of());

        invoke("PUT", exception);

        assertErrorResponse(422);
        assertTrue(_conversionAppender.list.isEmpty());
        assertEquals(1, _appender.list.size());
        final ILoggingEvent summary = _appender.list.get(0);
        assertEquals(Level.WARN, summary.getLevel());
        assertNull(summary.getThrowableProxy());
        assertEquals(10, summary.getFormattedMessage().split("; caused by ", -1).length - 1);
    }

    @ParameterizedTest
    @MethodSource("classLoadingErrors")
    void testClassLoadingFailureUsesClientErrorLogging(final String method,
                                                       final Level level,
                                                       final int statusCode) throws IOException
    {
        _logger.setLevel(level);
        _conversionLogger.setLevel(level);
        final NoClassDefFoundError failure = new NoClassDefFoundError("missing/OptionalClass\nmore details");
        failure.initCause(new ClassNotFoundException("Optional dependency is unavailable"));
        final ManagementException exception = ManagementException.handleError(failure);

        invoke(method, exception);

        assertErrorResponse(statusCode);
        assertSame(failure, exception.getCause());
        assertTrue(_conversionAppender.list.isEmpty(), "The converter must leave client-error logging to the servlet");
        assertEquals(level == Level.DEBUG ? 2 : 1, _appender.list.size());
        final ILoggingEvent summary = _appender.list.get(0);
        assertEquals(Level.WARN, summary.getLevel());
        assertEquals(expectedLogMessage(method, statusCode) + " user='' reason='NoClassDefFoundError: " +
                "Not found: missing/OptionalClass more details; " +
                "caused by ClassNotFoundException: Optional dependency is unavailable'",
                summary.getFormattedMessage());
        assertNull(summary.getThrowableProxy());
        if (level == Level.DEBUG)
        {
            final ILoggingEvent diagnostic = _appender.list.get(1);
            assertEquals(Level.DEBUG, diagnostic.getLevel());
            assertLoggedException(exception, diagnostic);
        }
    }

    @Test
    void testOtherErrorsAreRethrown()
    {
        final AssertionError failure = new AssertionError("Unexpected failure");

        assertSame(failure, assertThrows(AssertionError.class, () -> ManagementException.handleError(failure)));
        assertTrue(_appender.list.isEmpty());
        assertTrue(_conversionAppender.list.isEmpty());
    }

    @ParameterizedTest
    @MethodSource("serverErrors")
    void testServerErrorRetainsErrorStackTrace(final String method,
                                               final Level level,
                                               final int statusCode) throws IOException
    {
        _logger.setLevel(level);
        final ManagementException exception = createException(statusCode);

        invoke(method, exception);

        assertErrorResponse(statusCode);
        assertEquals(1, _appender.list.size());
        final ILoggingEvent diagnostic = _appender.list.get(0);
        assertEquals(Level.ERROR, diagnostic.getLevel());
        assertEquals(expectedLogMessage(method, statusCode), diagnostic.getFormattedMessage());
        assertLoggedException(exception, diagnostic);
    }

    @Test
    void testSuccessfulRequestDoesNotLogFailure() throws IOException
    {
        _logger.setLevel(Level.DEBUG);
        when(_request.getMethod()).thenReturn("GET");
        final Map<String, String> body = Map.of("name", "existing");
        when(_controller.handleGet(any(ManagementRequest.class)))
                .thenReturn(new ControllerManagementResponse(ResponseType.DATA, body));

        _servlet.doGet(_request, _response, _broker);

        verify(_response).setStatus(HttpServletResponse.SC_OK);
        assertEquals(body, OBJECT_MAPPER.readValue(_responseBody.toString(StandardCharsets.UTF_8), Map.class));
        assertTrue(_appender.list.isEmpty());
    }

    private void invoke(final String method, final ManagementException exception) throws IOException
    {
        when(_request.getMethod()).thenReturn(method);
        when(_controller.handleGet(any(ManagementRequest.class))).thenThrow(exception);
        when(_controller.handlePost(any(ManagementRequest.class))).thenThrow(exception);
        when(_controller.handlePut(any(ManagementRequest.class))).thenThrow(exception);
        when(_controller.handleDelete(any(ManagementRequest.class))).thenThrow(exception);
        switch (method)
        {
            case "GET":
                _servlet.doGet(_request, _response, _broker);
                break;
            case "POST":
                _servlet.doPost(_request, _response, _broker);
                break;
            case "PUT":
                _servlet.doPut(_request, _response, _broker);
                break;
            case "DELETE":
                _servlet.doDelete(_request, _response, _broker);
                break;
            default:
                throw new IllegalArgumentException("Unexpected method: " + method);
        }
    }

    private void assertErrorResponse(final int statusCode)
    {
        verify(_response).setStatus(statusCode);
        verify(_response).setHeader("Cache-Control", "no-cache");
        verify(_response).setHeader("Pragma", "no-cache");
        verify(_response).setCharacterEncoding(StandardCharsets.UTF_8.name());
        final Map<?, ?> body = OBJECT_MAPPER.readValue(_responseBody.toString(StandardCharsets.UTF_8), Map.class);
        assertEquals(Map.of("errorMessage", AbstractServlet.GENERIC_ERROR_MESSAGE), body);
    }

    private void assertLoggedException(final ManagementException exception, final ILoggingEvent event)
    {
        final ThrowableProxy proxy = assertInstanceOf(ThrowableProxy.class, event.getThrowableProxy());
        assertSame(exception, proxy.getThrowable());
        if (exception.getCause() != null)
        {
            assertNotNull(proxy.getCause());
            assertEquals(exception.getCause().getMessage(), proxy.getCause().getMessage());
        }
    }

    private String expectedLogMessage(final String method, final int statusCode)
    {
        return "Error when executing " + method + " request: uri='" + REQUEST_URI + "' status=" + statusCode;
    }

    private static ManagementException createException(final int statusCode)
    {
        final RuntimeException cause = new IllegalStateException(INTERNAL_DETAILS);
        return switch (statusCode)
        {
            case 400 -> ManagementException.createBadRequestManagementException(INTERNAL_DETAILS, cause);
            case 403 -> ManagementException.createForbiddenManagementException(cause);
            case 404 -> ManagementException.createNotFoundManagementException(cause);
            case 405 -> ManagementException.createNotAllowedManagementException(INTERNAL_DETAILS,
                    Map.of("Allow", "GET, OPTIONS"));
            case 409 -> ManagementException.toManagementException(
                    new IntegrityViolationException(INTERNAL_DETAILS, cause), "", List.of());
            case 410 -> ManagementException.createGoneManagementException(INTERNAL_DETAILS);
            case 422 -> ManagementException.createUnprocessableManagementException(cause);
            case 500 -> ManagementException.createInternalServerErrorManagementException(INTERNAL_DETAILS, cause);
            case 502 -> ManagementException.toManagementException(new ExternalServiceException(INTERNAL_DETAILS, cause),
                    "", List.of());
            case 504 -> ManagementException.toManagementException(
                    new ExternalServiceTimeoutException(INTERNAL_DETAILS, cause), "", List.of());
            default -> throw new IllegalArgumentException("Unexpected status code: " + statusCode);
        };
    }

    private static Stream<Arguments> clientErrors()
    {
        return requests(400, 403, 404, 405, 409, 410, 422);
    }

    private static Stream<Arguments> clientErrorReasons()
    {
        return Stream.of(Arguments.of(null, ""), Arguments.of("", ""),
                Arguments.of("Missing member", "Missing member"),
                Arguments.of("Referenced by\r\nport\t'AMQP'", "Referenced by port 'AMQP'"),
                Arguments.of("Referenced by\u0085port\u2028'AMQP'\u2029still active",
                        "Referenced by port 'AMQP' still active"),
                Arguments.of("Referenced by" + (char) 0 + (char) 0x1b + (char) 0x7f + (char) 0x9f + "port",
                        "Referenced by port"),
                Arguments.of("Referenced by 'qu\u00e9ue'", "Referenced by 'qu\u00e9ue'"));
    }

    private static Stream<Arguments> validationErrors()
    {
        final String message = "Invalid configuration\nsecond line";
        final Stream.Builder<Arguments> arguments = Stream.builder();
        for (final String method : List.of("GET", "POST", "PUT", "DELETE"))
        {
            for (final Level level : List.of(Level.INFO, Level.DEBUG))
            {
                final RuntimeException cause = new IllegalStateException("Invalid queue limit\r\nmore details",
                        new IllegalArgumentException("Rejected value: -1"));
                arguments.add(Arguments.of(method, level, new IllegalArgumentException(message, cause)));
                arguments.add(Arguments.of(method, level, new IllegalConfigurationException(message, cause)));
            }
        }
        return arguments.build();
    }

    private static Stream<Arguments> serverErrors()
    {
        return requests(500, 502, 504);
    }

    private static Stream<Arguments> classLoadingErrors()
    {
        return requests(HttpServletResponse.SC_BAD_REQUEST);
    }

    private static Stream<RuntimeException> messageLessValidationErrors()
    {
        return Stream.of(new IllegalArgumentException(), new IllegalArgumentException(""),
                new IllegalConfigurationException(null), new IllegalConfigurationException(""));
    }

    private static Stream<Arguments> requests(final int... statusCodes)
    {
        final Stream.Builder<Arguments> arguments = Stream.builder();
        for (final String method : List.of("GET", "POST", "PUT", "DELETE"))
        {
            for (final Level level : List.of(Level.INFO, Level.DEBUG))
            {
                for (final int statusCode : statusCodes)
                {
                    arguments.add(Arguments.of(method, level, statusCode));
                }
            }
        }
        return arguments.build();
    }
}
