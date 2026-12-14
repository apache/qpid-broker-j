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
package org.apache.qpid.server.logging.logback;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.InetSocketAddress;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import javax.security.auth.Subject;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.LoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.Context;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import org.apache.qpid.server.configuration.updater.TaskExecutor;
import org.apache.qpid.server.configuration.updater.TaskExecutorImpl;
import org.apache.qpid.server.logging.EventLogger;
import org.apache.qpid.server.logging.LogMessage;
import org.apache.qpid.server.logging.UnitTestMessageLogger;
import org.apache.qpid.server.model.Broker;
import org.apache.qpid.server.model.BrokerModel;
import org.apache.qpid.server.model.ConfiguredObject;
import org.apache.qpid.server.model.State;
import org.apache.qpid.server.model.VirtualHost;
import org.apache.qpid.server.model.VirtualHostNode;
import org.apache.qpid.server.security.SubjectExecutionContext;
import org.apache.qpid.server.security.auth.AuthenticatedPrincipal;
import org.apache.qpid.server.security.auth.ManagementConnectionPrincipal;
import org.apache.qpid.server.security.auth.UsernamePrincipal;
import org.apache.qpid.test.utils.UnitTestBase;

class AbstractLoggerTest extends UnitTestBase
{
    private static final Logger ROOT_LOGGER = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);

    private final List<AbstractLogger<?>> _loggers = new ArrayList<>();
    private final List<Appender<ILoggingEvent>> _appenders = new ArrayList<>();
    private TaskExecutor _taskExecutor;
    private Broker<?> _broker;

    @BeforeEach
    void setUp()
    {
        _taskExecutor = new TaskExecutorImpl();
        _taskExecutor.start();
        _broker = mock(Broker.class);
        when(_broker.getModel()).thenReturn(BrokerModel.getInstance());
        when(_broker.getChildExecutor()).thenReturn(_taskExecutor);
        doReturn(Broker.class).when(_broker).getCategoryClass();
        doReturn(Broker.class).when(_broker).getTypeClass();
    }

    @AfterEach
    void tearDown()
    {
        try
        {
            for (final AbstractLogger<?> logger : _loggers)
            {
                logger.delete();
            }
        }
        finally
        {
            for (final Appender<ILoggingEvent> appender : _appenders)
            {
                ROOT_LOGGER.detachAppender(appender);
                if (appender.isStarted())
                {
                    appender.stop();
                }
            }
            _taskExecutor.stopImmediately();
        }
    }

    @Test
    void sameNameLoggersOwnSeparateAppenders()
    {
        final ListAppender<ILoggingEvent> brokerAppender = new ListAppender<>();
        final ListAppender<ILoggingEvent> firstAppender = new ListAppender<>();
        final ListAppender<ILoggingEvent> secondAppender = new ListAppender<>();
        final AbstractBrokerLogger<?> brokerLogger = createBrokerLogger(List.of(brokerAppender));
        final AbstractVirtualHostLogger<?> firstLogger = createVirtualHostLogger(firstAppender);
        final AbstractVirtualHostLogger<?> secondLogger = createVirtualHostLogger(secondAppender);
        brokerLogger.open();
        firstLogger.open();
        secondLogger.open();

        assertSame(brokerAppender, brokerLogger.getAppender());
        assertSame(firstAppender, firstLogger.getAppender());
        assertSame(secondAppender, secondLogger.getAppender());
        secondLogger.stopLogging();
        secondLogger.stopLogging();

        assertNull(secondLogger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(secondAppender));
        assertFalse(secondAppender.isStarted());
        assertTrue(ROOT_LOGGER.isAttached(firstAppender));
        assertTrue(firstAppender.isStarted());
        assertTrue(ROOT_LOGGER.isAttached(brokerAppender));
        assertTrue(brokerAppender.isStarted());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void renameKeepsAppenderOwnership(final boolean delete)
    {
        final ListAppender<ILoggingEvent> appender = new ListAppender<>();
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        logger.open();
        final String newName = getTestName() + "-renamed";
        logger.setAttributes(Map.of(ConfiguredObject.NAME, newName));

        assertEquals(newName, logger.getName());
        assertSame(appender, logger.getAppender());
        if (delete)
        {
            logger.delete();
        }
        else
        {
            logger.stopLogging();
        }

        assertNull(logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(appender));
        assertFalse(appender.isStarted());
    }

    @Test
    void concurrentStopReleasesOwnershipBeforeStopping() throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        logger.open();
        final CountDownLatch stopping = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation ->
        {
            stopping.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS), "Concurrent stop did not return");
            return invocation.callRealMethod();
        }).when(appender).stop();

        final CompletableFuture<Void> firstStop = CompletableFuture.runAsync(logger::stopLogging);
        try
        {
            assertTrue(stopping.await(5, TimeUnit.SECONDS), "Appender did not start stopping");
            assertFalse(ROOT_LOGGER.isAttached(appender));
            assertNull(logger.getAppender());
            logger.stopLogging();
        }
        finally
        {
            release.countDown();
            firstStop.get(5, TimeUnit.SECONDS);
        }
        verify(appender).stop();
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void failedStopCanBeRetried(final boolean stoppedBeforeFailure, final boolean throwError)
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        final Throwable failure = throwError
                ? new AssertionError("Stop failed")
                : new IllegalStateException("Stop failed");
        doAnswer(invocation ->
        {
            if (stoppedBeforeFailure)
            {
                invocation.callRealMethod();
            }
            throw failure;
        }).doCallRealMethod().when(appender).stop();
        logger.open();

        assertSame(failure, assertThrows(failure.getClass(), logger::stopLogging));
        assertNull(logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(appender));
        assertEquals(!stoppedBeforeFailure, appender.isStarted());

        logger.stopLogging();
        logger.stopLogging();

        assertFalse(appender.isStarted());
        verify(appender, times(2)).stop();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deleteRetriesFailedStop(final boolean failedDuringDelete)
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        doThrow(new IllegalStateException("Stop failed")).doCallRealMethod().when(appender).stop();
        logger.open();

        if (failedDuringDelete)
        {
            assertThrows(IllegalStateException.class, logger::delete);
        }
        else
        {
            assertThrows(IllegalStateException.class, logger::stopLogging);
        }
        logger.delete();

        assertEquals(State.DELETED, logger.getState());
        assertNull(logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(appender));
        assertFalse(appender.isStarted());
        verify(appender, times(2)).stop();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deletionWaitsForConcurrentStop(final boolean fails) throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        final IllegalStateException failure = new IllegalStateException("Concurrent stop failed");
        final CountDownLatch stopping = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation ->
        {
            stopping.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS), "Stop was not released");
            if (fails)
            {
                throw failure;
            }
            return invocation.callRealMethod();
        }).doCallRealMethod().when(appender).stop();
        logger.open();

        final CompletableFuture<Void> stop = CompletableFuture.runAsync(logger::stopLogging);
        try
        {
            assertTrue(stopping.await(5, TimeUnit.SECONDS), "Appender did not start stopping");
            final CompletableFuture<Void> deletion = logger.deleteAsync();
            assertEquals(State.ACTIVE, CompletableFuture.supplyAsync(logger::getState, _taskExecutor)
                    .get(5, TimeUnit.SECONDS));
            assertFalse(deletion.isDone(), "Deletion must wait for the outstanding stop");
            assertEquals(State.ACTIVE, logger.getDesiredState());
            assertNull(logger.getAppender());
            logger.stopLogging();
            release.countDown();

            if (fails)
            {
                assertSame(failure, assertThrows(ExecutionException.class, () ->
                        stop.get(5, TimeUnit.SECONDS)).getCause());
                assertSame(failure, assertThrows(ExecutionException.class, () ->
                        deletion.get(5, TimeUnit.SECONDS)).getCause());
                assertEquals(State.ACTIVE, logger.getState());
                assertEquals(State.ACTIVE, logger.getDesiredState());
                assertTrue(appender.isStarted());
                logger.delete();
                verify(appender, times(2)).stop();
            }
            else
            {
                stop.get(5, TimeUnit.SECONDS);
                deletion.get(5, TimeUnit.SECONDS);
                verify(appender).stop();
            }

            assertEquals(State.DELETED, logger.getState());
            assertFalse(appender.isStarted());
        }
        finally
        {
            release.countDown();
            stop.handle((result, error) -> null).get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void deletionPreservesRequesterSubjectDuringConcurrentStop(final boolean fails, final boolean anonymous)
            throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        final UnitTestMessageLogger audit = new UnitTestMessageLogger(true);
        when(_broker.getEventLogger()).thenReturn(new EventLogger(audit));
        logger.open();
        audit.clearLogMessages();

        final Subject requester = anonymous ? null : createManagementSubject("deleting-admin");
        final Subject publisher = createManagementSubject("logging-publisher");
        final String expectedActor = SubjectExecutionContext.withSubjectUnchecked(requester, LogMessage::getActor);
        final IllegalStateException failure = new IllegalStateException("Concurrent stop failed");
        final CountDownLatch stopping = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation ->
        {
            stopping.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS), "Stop was not released");
            if (fails)
            {
                throw failure;
            }
            return invocation.callRealMethod();
        }).doCallRealMethod().when(appender).stop();

        final CompletableFuture<Void> stop = CompletableFuture.runAsync(() ->
                SubjectExecutionContext.withSubject(publisher, () ->
                {
                    try
                    {
                        logger.stopLogging();
                    }
                    finally
                    {
                        assertSame(publisher, SubjectExecutionContext.currentSubject());
                    }
                }));
        try
        {
            assertTrue(stopping.await(5, TimeUnit.SECONDS), "Appender did not start stopping");
            final CompletableFuture<Void> deletion = SubjectExecutionContext
                    .withSubjectUnchecked(requester, logger::deleteAsync);
            final CompletableFuture<Subject> completionSubject = deletion.handle((result, error) ->
                    SubjectExecutionContext.currentSubject());
            assertEquals(State.ACTIVE,
                    CompletableFuture.supplyAsync(logger::getState, _taskExecutor).get(5, TimeUnit.SECONDS));
            assertFalse(deletion.isDone(), "Deletion must wait for the outstanding stop");
            release.countDown();

            if (fails)
            {
                assertSame(failure, assertThrows(ExecutionException.class, () ->
                        stop.get(5, TimeUnit.SECONDS)).getCause());
            }
            else
            {
                stop.get(5, TimeUnit.SECONDS);
            }
            assertEquals(fails ? State.ACTIVE : State.DELETED,
                    CompletableFuture.supplyAsync(logger::getState, _taskExecutor).get(5, TimeUnit.SECONDS));
            if (fails)
            {
                assertSame(failure, assertThrows(ExecutionException.class, () ->
                        deletion.get(5, TimeUnit.SECONDS)).getCause());
            }
            else
            {
                deletion.get(5, TimeUnit.SECONDS);
                assertEquals(anonymous ? null : "deleting-admin", logger.getLastUpdatedBy());
            }
            final List<String> messages = audit.getLogMessages().stream().map(Object::toString)
                    .filter(message -> message.contains(" : Delete : ")).toList();
            assertEquals(1, messages.size());
            assertTrue(messages.get(0).startsWith(expectedActor), messages.toString());
            assertTrue(messages.get(0).endsWith(" : Delete : " + (fails ? "FAILURE" : "SUCCESS")),
                    messages.toString());
            assertSame(requester, completionSubject.get(5, TimeUnit.SECONDS));
        }
        finally
        {
            release.countDown();
            stop.handle((result, error) -> null).get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deletionObservesRetiredOrRejectedAppenderCleanup(final boolean rejected) throws Exception
    {
        final ListAppender<ILoggingEvent> original = createAppenderThatStartsThenThrows();
        final ListAppender<ILoggingEvent> replacement = rejected
                ? createAppenderThatStartsThenThrows()
                : spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final ListAppender<ILoggingEvent> pending = rejected ? replacement : original;
        final ListAppender<ILoggingEvent> active = rejected ? original : replacement;
        final CountDownLatch stopping = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final IllegalStateException failure = new IllegalStateException("Pending cleanup failed");
        doThrow(failure).doAnswer(invocation ->
        {
            stopping.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS), "Pending cleanup was not released");
            throw failure;
        }).doCallRealMethod().when(pending).stop();
        logger.open();
        logger.open();
        assertSame(active, logger.getAppender());

        final CompletableFuture<Void> stop = CompletableFuture.runAsync(logger::stopLogging);
        try
        {
            assertTrue(stopping.await(5, TimeUnit.SECONDS), "Pending cleanup was not retried");
            final CompletableFuture<Void> deletion = logger.deleteAsync();
            assertEquals(State.ERRORED,
                    CompletableFuture.supplyAsync(logger::getState, _taskExecutor).get(5, TimeUnit.SECONDS));
            assertFalse(deletion.isDone());
            release.countDown();

            assertSame(failure, assertThrows(ExecutionException.class, () ->
                    stop.get(5, TimeUnit.SECONDS)).getCause());
            assertSame(failure, assertThrows(ExecutionException.class, () ->
                    deletion.get(5, TimeUnit.SECONDS)).getCause());
            assertEquals(State.ERRORED, logger.getState());
            assertEquals(State.ACTIVE, logger.getDesiredState());
            assertFalse(active.isStarted());
            assertTrue(pending.isStarted());

            logger.delete();

            assertEquals(State.DELETED, logger.getState());
            assertFalse(pending.isStarted());
            verify(active).stop();
            verify(pending, times(3)).stop();
        }
        finally
        {
            release.countDown();
            stop.handle((result, error) -> null).get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void deletionRequestedDuringStopCompletesOutsideAppenderLock() throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        final CompletableFuture<CompletableFuture<Void>> deletionResult = new CompletableFuture<>();
        doAnswer(invocation ->
        {
            final CompletableFuture<Void> deletion = logger.deleteAsync();
            deletionResult.complete(deletion.thenRun(() -> assertDoesNotThrow(() ->
                    CompletableFuture.runAsync(logger::stopLogging).get(5, TimeUnit.SECONDS))));
            assertFalse(deletion.isDone(), "Reentrant deletion must observe the current stop");
            return invocation.callRealMethod();
        }).doCallRealMethod().when(appender).stop();
        logger.open();

        CompletableFuture.runAsync(logger::stopLogging, _taskExecutor).get(5, TimeUnit.SECONDS);
        deletionResult.get(5, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);

        assertEquals(State.DELETED, logger.getState());
        assertFalse(appender.isStarted());
        logger.stopLogging();
        verify(appender).stop();
    }

    @Test
    void concurrentRetrySkipsAppenderBeingStopped() throws Exception
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        final CountDownLatch stopping = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        doThrow(new IllegalStateException("Stop failed")).doAnswer(invocation ->
        {
            stopping.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS), "Concurrent retry did not return");
            return invocation.callRealMethod();
        }).when(appender).stop();
        logger.open();
        assertThrows(IllegalStateException.class, logger::stopLogging);

        final CompletableFuture<Void> retry = CompletableFuture.runAsync(logger::stopLogging);
        try
        {
            assertTrue(stopping.await(5, TimeUnit.SECONDS), "Pending appender was not retried");
            assertNull(logger.getAppender());
            logger.stopLogging();
        }
        finally
        {
            release.countDown();
            retry.get(5, TimeUnit.SECONDS);
        }

        assertFalse(appender.isStarted());
        verify(appender, times(2)).stop();
    }

    @Test
    void reentrantStopSkipsAppenderBeingStopped()
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender));
        doAnswer(invocation ->
        {
            assertNull(logger.getAppender());
            logger.stopLogging();
            return invocation.callRealMethod();
        }).when(appender).stop();
        logger.open();

        logger.stopLogging();

        assertFalse(appender.isStarted());
        verify(appender).stop();
    }

    @Test
    void retryReleasesPreviouslyOwnedAppender()
    {
        final ListAppender<ILoggingEvent> firstAppender = createAppenderThatStartsThenThrows();
        final ListAppender<ILoggingEvent> secondAppender = spy(new ListAppender<ILoggingEvent>());
        doAnswer(invocation ->
        {
            assertTrue(ROOT_LOGGER.isAttached(firstAppender));
            assertTrue(firstAppender.isStarted());
            assertFalse(ROOT_LOGGER.isAttached(secondAppender));
            return invocation.callRealMethod();
        }).when(secondAppender).start();
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(firstAppender, secondAppender));

        logger.open();
        assertEquals(State.ERRORED, logger.getState());
        logger.open();

        assertEquals(State.ACTIVE, logger.getState());
        assertFalse(ROOT_LOGGER.isAttached(firstAppender));
        assertFalse(firstAppender.isStarted());
        assertSame(secondAppender, logger.getAppender());
        assertTrue(ROOT_LOGGER.isAttached(secondAppender));
        assertTrue(secondAppender.isStarted());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retryCleansUpBeforeConstructingAppender(final boolean failedStop)
    {
        final ListAppender<ILoggingEvent> original = failedStop ? createAppenderThatStartsThenThrows() :
                spy(new ListAppender<ILoggingEvent>());
        if (!failedStop)
        {
            doThrow(new IllegalStateException("Appender could not start")).when(original).start();
        }
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AtomicBoolean failCleanup = new AtomicBoolean(true);
        final IllegalStateException failure = new IllegalStateException("Original cleanup failed");
        doAnswer(invocation ->
        {
            if (failCleanup.get())
            {
                throw failure;
            }
            return invocation.callRealMethod();
        }).when(original).stop();
        final List<Appender<ILoggingEvent>> constructed = new ArrayList<>();
        final Iterator<Appender<ILoggingEvent>> instances =
                List.<Appender<ILoggingEvent>>of(original, replacement).iterator();
        final Map<String, Object> attributes = Map.of(ConfiguredObject.NAME, getTestName());
        final AbstractBrokerLogger<?> logger = new AbstractBrokerLogger(attributes, _broker)
        {
            @Override
            protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
            {
                final Appender<ILoggingEvent> appender = instances.next();
                constructed.add(appender);
                if (appender == replacement)
                {
                    appender.setContext(context);
                    appender.start();
                }
                return appender;
            }
        };
        _loggers.add(logger);
        _appenders.addAll(List.of(original, replacement));
        try
        {
            logger.open();
            assertEquals(State.ERRORED, logger.getState());
            if (failedStop)
            {
                assertSame(failure, assertThrows(IllegalStateException.class, logger::stopLogging));
            }

            logger.open();

            assertEquals(State.ERRORED, logger.getState());
            assertEquals(List.of(original), constructed, "Failed cleanup must precede factory allocation");
            assertNull(logger.getAppender());
            assertFalse(replacement.isStarted());

            failCleanup.set(false);
            logger.open();

            assertEquals(State.ACTIVE, logger.getState());
            assertEquals(List.of(original, replacement), constructed);
            assertSame(replacement, logger.getAppender());
            assertFalse(original.isStarted());
            assertTrue(replacement.isStarted());
            logger.delete();

            assertEquals(State.DELETED, logger.getState());
            assertFalse(replacement.isStarted());
            verify(original, times(failedStop ? 3 : 2)).stop();
            verify(replacement).stop();
        }
        finally
        {
            failCleanup.set(false);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retryStopsReusedAppenderBeforeRestart(final boolean startedBeforeFailure)
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        doAnswer(invocation ->
        {
            if (startedBeforeFailure)
            {
                invocation.callRealMethod();
            }
            throw new IllegalStateException("Appender could not finish starting");
        }).doCallRealMethod().when(appender).start();
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(appender, appender));
        logger.open();
        assertEquals(State.ERRORED, logger.getState());

        logger.open();

        assertEquals(State.ACTIVE, logger.getState());
        assertSame(appender, logger.getAppender());
        assertTrue(appender.isStarted());
        verify(appender).stop();
        logger.delete();

        assertFalse(appender.isStarted());
        verify(appender, times(2)).stop();
    }

    @Test
    void failedRetirementKeepsReplacementUsableAndCanBeRetried()
    {
        final ListAppender<ILoggingEvent> original = createAppenderThatStartsThenThrows();
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final Logger eventLogger = createIncludedEventLogger(logger);
        doThrow(new IllegalStateException("Retirement failed")).doCallRealMethod().when(original).stop();

        logger.open();
        logger.open();

        assertSame(replacement, logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(original));
        assertTrue(original.isStarted());
        assertTrue(replacement.isStarted());
        final ILoggingEvent event = new LoggingEvent(getTestClassName(), eventLogger, Level.INFO,
                "Event after failed retirement", null, null);
        eventLogger.callAppenders(event);
        assertEquals(List.of(event), replacement.list);
        assertTrue(original.list.isEmpty());

        logger.stopLogging();
        logger.stopLogging();

        assertFalse(original.isStarted());
        assertFalse(replacement.isStarted());
        assertNull(logger.getAppender());
        verify(original, times(2)).stop();
        verify(replacement).stop();
    }

    @Test
    void retryInstallsReplacementAfterLogbackDetachesOriginal()
    {
        final ListAppender<ILoggingEvent> original = createAppenderThatStartsThenThrows();
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final Logger eventLogger = createIncludedEventLogger(logger);
        doAnswer(invocation ->
        {
            original.stop();
            assertTrue(ROOT_LOGGER.detachAppender(original));
            return invocation.callRealMethod();
        }).when(replacement).start();

        logger.open();
        assertEquals(State.ERRORED, logger.getState());
        logger.open();

        assertEquals(State.ACTIVE, logger.getState());
        assertSame(replacement, logger.getAppender());
        assertTrue(replacement.isStarted());
        verify(original).stop();

        final ILoggingEvent event = new LoggingEvent(getTestClassName(), eventLogger, Level.INFO,
                "Event after retry", null, null);
        eventLogger.callAppenders(event);
        assertEquals(List.of(event), replacement.list);
    }

    @Test
    void loggingContinuesWhileReplacementAttachmentIsBlocked() throws Exception
    {
        final ListAppender<ILoggingEvent> original = createAppenderThatStartsThenThrows();
        final CountDownLatch attaching = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final ListAppender<ILoggingEvent> replacement = new ListAppender<>()
        {
            @Override
            public boolean equals(final Object object)
            {
                if (object == original)
                {
                    // Logback checks for duplicates before publishing the appender to its dispatch snapshot.
                    assertTrue(Thread.holdsLock(ROOT_LOGGER), "Expected comparison during appender attachment");
                    attaching.countDown();
                    assertDoesNotThrow(() -> assertTrue(release.await(5, TimeUnit.SECONDS),
                            "Appender attachment was not released"));
                }
                return this == object;
            }

            @Override
            public int hashCode()
            {
                return System.identityHashCode(this);
            }
        };
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final Logger eventLogger = createIncludedEventLogger(logger);

        logger.open();
        assertEquals(State.ERRORED, logger.getState());

        final ILoggingEvent during = new LoggingEvent(getTestClassName(), eventLogger, Level.INFO,
                "While replacement attachment is blocked", null, null);
        final CompletableFuture<Void> retry = logger.openAsync();
        try
        {
            assertTrue(attaching.await(5, TimeUnit.SECONDS), "Retry did not reach appender attachment");
            CompletableFuture.runAsync(() -> eventLogger.callAppenders(during)).get(5, TimeUnit.SECONDS);
        }
        finally
        {
            release.countDown();
            retry.get(5, TimeUnit.SECONDS);
        }

        final ILoggingEvent after = new LoggingEvent(getTestClassName(), eventLogger, Level.INFO,
                "After replacement attachment", null, null);
        eventLogger.callAppenders(after);
        assertEquals(List.of(during), original.list);
        assertEquals(List.of(after), replacement.list);
        assertSame(replacement, logger.getAppender());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedReplacementKeepsOriginalAppender(final boolean throwsOnStart)
    {
        final ListAppender<ILoggingEvent> original = createAppenderThatStartsThenThrows();
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final Logger eventLogger = createIncludedEventLogger(logger);
        doAnswer(invocation ->
        {
            if (throwsOnStart)
            {
                invocation.callRealMethod();
                throw new IllegalStateException("Replacement did not finish starting");
            }
            return null;
        }).when(replacement).start();

        logger.open();
        assertEquals(State.ERRORED, logger.getState());
        logger.open();

        final ILoggingEvent event = new LoggingEvent(getTestClassName(), eventLogger, Level.INFO,
                "Event after failed replacement", null, null);
        eventLogger.callAppenders(event);
        assertTrue(original.list.contains(event), "The original appender must still receive log events");
        assertSame(original, logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(replacement));
        assertFalse(replacement.isStarted());
        verify(replacement).start();
        verify(replacement).stop();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedReplacementCleanupCanBeRetried(final boolean throwsOnStart)
    {
        final ListAppender<ILoggingEvent> original = createAppenderThatStartsThenThrows();
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final IllegalStateException startFailure = new IllegalStateException("Replacement start failed");
        final IllegalStateException cleanupFailure = new IllegalStateException("Replacement cleanup failed");
        doAnswer(invocation ->
        {
            if (throwsOnStart)
            {
                invocation.callRealMethod();
                throw startFailure;
            }
            return null;
        }).when(replacement).start();
        doThrow(cleanupFailure).doCallRealMethod().when(replacement).stop();

        logger.open();
        logger.open();

        assertSame(original, logger.getAppender());
        assertTrue(original.isStarted());
        assertFalse(ROOT_LOGGER.isAttached(replacement));
        if (throwsOnStart)
        {
            assertEquals(List.of(cleanupFailure), Arrays.asList(startFailure.getSuppressed()));
        }
        logger.stopLogging();
        logger.stopLogging();

        assertFalse(original.isStarted());
        assertFalse(replacement.isStarted());
        verify(original).stop();
        verify(replacement, times(2)).stop();
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void stopAttemptsAllPendingAppendersAndReportsFailures(final boolean sameFailure, final boolean throwError)
    {
        final ListAppender<ILoggingEvent> original = createAppenderThatStartsThenThrows();
        final ListAppender<ILoggingEvent> replacement = createAppenderThatStartsThenThrows();
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        final Throwable originalFailure = throwError
                ? new AssertionError("Original cleanup failed")
                : new IllegalStateException("Original cleanup failed");
        final Throwable replacementFailure = sameFailure
                ? originalFailure
                : new IllegalStateException("Replacement cleanup failed");
        doThrow(originalFailure).doCallRealMethod().when(original).stop();
        doThrow(replacementFailure).doThrow(replacementFailure).doCallRealMethod().when(replacement).stop();
        logger.open();
        logger.open();

        final Throwable failure = assertThrows(Throwable.class, logger::stopLogging);
        assertTrue(failure == originalFailure || failure == replacementFailure);
        if (sameFailure)
        {
            assertEquals(0, failure.getSuppressed().length);
        }
        else
        {
            final Throwable otherFailure = failure == originalFailure ? replacementFailure : originalFailure;
            assertTrue(Arrays.asList(failure.getSuppressed()).contains(otherFailure));
        }
        assertNull(logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(original));
        assertTrue(original.isStarted());
        assertTrue(replacement.isStarted());
        verify(original).stop();
        verify(replacement, times(2)).stop();

        logger.stopLogging();
        logger.stopLogging();

        assertFalse(original.isStarted());
        assertFalse(replacement.isStarted());
        verify(original, times(2)).stop();
        verify(replacement, times(3)).stop();
    }

    @Test
    void cleanupTracksAppendersByIdentity()
    {
        final EqualAppender original = new EqualAppender();
        final EqualAppender replacement = new EqualAppender();
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        assertEquals(original, replacement);
        logger.open();
        logger.open();

        assertThrows(IllegalStateException.class, logger::stopLogging);
        logger.stopLogging();
        logger.stopLogging();

        assertFalse(original.isStarted());
        assertFalse(replacement.isStarted());
        assertEquals(2, original._stopAttempts);
        assertEquals(2, replacement._stopAttempts);
    }

    @Test
    void stopDuringReplacementStartupDiscardsReplacement()
    {
        final ListAppender<ILoggingEvent> original = createAppenderThatStartsThenThrows();
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        doAnswer(invocation ->
        {
            assertDoesNotThrow(() -> CompletableFuture.runAsync(logger::stopLogging).get(5, TimeUnit.SECONDS));
            return invocation.callRealMethod();
        }).when(replacement).start();

        logger.open();
        assertEquals(State.ERRORED, logger.getState());
        logger.open();

        assertNull(logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(original));
        assertFalse(original.isStarted());
        assertFalse(ROOT_LOGGER.isAttached(replacement));
        assertFalse(replacement.isStarted());
        verify(replacement).stop();
    }

    @Test
    void cancelledReplacementCleanupCanBeRetried()
    {
        final ListAppender<ILoggingEvent> original = createAppenderThatStartsThenThrows();
        final ListAppender<ILoggingEvent> replacement = spy(new ListAppender<ILoggingEvent>());
        final AbstractBrokerLogger<?> logger = createBrokerLogger(List.of(original, replacement));
        doAnswer(invocation ->
        {
            assertDoesNotThrow(() -> CompletableFuture.runAsync(logger::stopLogging).get(5, TimeUnit.SECONDS));
            return invocation.callRealMethod();
        }).when(replacement).start();
        doThrow(new IllegalStateException("Cancelled replacement cleanup failed"))
                .doCallRealMethod().when(replacement).stop();

        logger.open();
        logger.open();

        assertNull(logger.getAppender());
        assertFalse(ROOT_LOGGER.isAttached(replacement));
        assertTrue(replacement.isStarted());
        logger.stopLogging();
        logger.stopLogging();

        assertFalse(original.isStarted());
        assertFalse(replacement.isStarted());
        verify(original).stop();
        verify(replacement, times(2)).stop();
    }

    private Subject createManagementSubject(final String name)
    {
        final ManagementConnectionPrincipal connection = mock(ManagementConnectionPrincipal.class);
        when(connection.getName()).thenReturn(name + "-connection");
        when(connection.getRemoteAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 12345));
        when(connection.getSessionId()).thenReturn(name + "-session");
        return new Subject(false, Set.of(new AuthenticatedPrincipal(new UsernamePrincipal(name, null)), connection),
                Set.of(), Set.of());
    }

    private Logger createIncludedEventLogger(final AbstractBrokerLogger<?> logger)
    {
        final Logger eventLogger = ROOT_LOGGER.getLoggerContext().getLogger(getTestClassName() + "." + getTestName());
        final LogBackLogInclusionRule rule = mock(LogBackLogInclusionRule.class);
        when(rule.asFilter()).thenReturn(new LoggerNameAndLevelFilter(eventLogger.getName(), Level.INFO));
        logger.addLogInclusionRule(rule);
        return eventLogger;
    }

    private ListAppender<ILoggingEvent> createAppenderThatStartsThenThrows()
    {
        final ListAppender<ILoggingEvent> appender = spy(new ListAppender<ILoggingEvent>());
        doAnswer(invocation ->
        {
            invocation.callRealMethod();
            throw new IllegalStateException("Appender could not finish starting");
        }).when(appender).start();
        return appender;
    }

    private AbstractBrokerLogger<?> createBrokerLogger(final List<Appender<ILoggingEvent>> appenders)
    {
        final Iterator<Appender<ILoggingEvent>> instances = appenders.iterator();
        final Map<String, Object> attributes = Map.of(ConfiguredObject.NAME, getTestName());
        final AbstractBrokerLogger<?> logger = new AbstractBrokerLogger(attributes, _broker)
        {
            @Override
            protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
            {
                return instances.next();
            }
        };
        _loggers.add(logger);
        _appenders.addAll(appenders);
        return logger;
    }

    private AbstractVirtualHostLogger<?> createVirtualHostLogger(final Appender<ILoggingEvent> appender)
    {
        final VirtualHostNode<?> node = mock(VirtualHostNode.class);
        doReturn(_broker).when(node).getParent();
        doReturn(VirtualHostNode.class).when(node).getCategoryClass();

        final VirtualHost<?> host = mock(VirtualHost.class);
        doReturn(node).when(host).getParent();
        when(host.getModel()).thenReturn(BrokerModel.getInstance());
        when(host.getChildExecutor()).thenReturn(_taskExecutor);
        doReturn(VirtualHost.class).when(host).getCategoryClass();
        doReturn(VirtualHost.class).when(host).getTypeClass();
        when(host.getPrincipal()).thenReturn(mock(Principal.class));

        final Map<String, Object> attributes = Map.of(ConfiguredObject.NAME, getTestName());
        final AbstractVirtualHostLogger<?> logger = new AbstractVirtualHostLogger(attributes, host)
        {
            @Override
            protected Appender<ILoggingEvent> createAppenderInstance(final Context context)
            {
                return appender;
            }
        };
        _loggers.add(logger);
        _appenders.add(appender);
        return logger;
    }

    private static class EqualAppender extends ListAppender<ILoggingEvent>
    {
        private int _stopAttempts;

        @Override
        public void start()
        {
            super.start();
            throw new IllegalStateException("Appender start failed");
        }

        @Override
        public void stop()
        {
            if (++_stopAttempts == 1)
            {
                throw new IllegalStateException("Appender stop failed");
            }
            super.stop();
        }

        @Override
        public boolean equals(final Object object)
        {
            return object instanceof EqualAppender;
        }

        @Override
        public int hashCode()
        {
            return EqualAppender.class.hashCode();
        }
    }
}
