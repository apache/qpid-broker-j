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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import javax.security.auth.Subject;

import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.qpid.server.logging.LogInclusionRule;
import org.apache.qpid.server.model.AbstractConfigurationChangeListener;
import org.apache.qpid.server.model.AbstractConfiguredObject;
import org.apache.qpid.server.model.BrokerLogInclusionRule;
import org.apache.qpid.server.model.ConfiguredObject;
import org.apache.qpid.server.model.ConfiguredObjectTypeRegistry;
import org.apache.qpid.server.model.ManagedObject;
import org.apache.qpid.server.model.State;
import org.apache.qpid.server.model.StateTransition;
import org.apache.qpid.server.model.VirtualHostLogInclusionRule;
import org.apache.qpid.server.plugin.ConfiguredObjectRegistration;
import org.apache.qpid.server.plugin.QpidServiceLoader;
import org.apache.qpid.server.security.SubjectExecutionContext;

public abstract class AbstractLogger<X extends AbstractLogger<X>> extends AbstractConfiguredObject<X>
{
    private final static ch.qos.logback.classic.Logger ROOT_LOGGER = ((ch.qos.logback.classic.Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME));

    private final CompositeFilter _compositeFilter = new CompositeFilter();
    private final Object _appenderLock = new Object();
    private final Map<Appender<ILoggingEvent>, AppenderCleanup> _appendersToStop = new IdentityHashMap<>();
    private volatile Appender<ILoggingEvent> _appender;

    protected AbstractLogger(Map<String, Object> attributes, ConfiguredObject<?> parent)
    {
        super(parent, attributes);
        addChangeListener(new LogInclusionRuleListener());
    }

    protected final void addLogInclusionRule(LogBackLogInclusionRule logInclusionRule)
    {
        _compositeFilter.addLogInclusionRule(logInclusionRule);
    }

    protected final void removeLogInclusionRule(LogBackLogInclusionRule logInclusionRule)
    {
        _compositeFilter.removeLogInclusionRule(logInclusionRule);
    }

    @Override
    protected void postResolveChildren()
    {
        super.postResolveChildren();

        final Appender<ILoggingEvent> previousAppender = _appender;
        final boolean previousStarted = previousAppender != null && ROOT_LOGGER.isAttached(previousAppender) &&
                previousAppender.isStarted();
        if (!previousStarted)
        {
            stopAppender();
        }
        final LoggerContext loggerContext = ROOT_LOGGER.getLoggerContext();
        final Appender<ILoggingEvent> appender = createAppenderInstance(loggerContext);
        final boolean replacingStartedAppender = previousStarted && appender != previousAppender;
        if (previousStarted && !replacingStartedAppender)
        {
            stopAppender();
        }
        appender.setName(getName());
        appender.setContext(loggerContext);

        for(LogInclusionRule logInclusionRule : getLogInclusionRules())
        {
            _compositeFilter.addLogInclusionRule((LogBackLogInclusionRule)logInclusionRule);
        }
        appender.addFilter(_compositeFilter);

        if (replacingStartedAppender)
        {
            if (!startReplacementAppender(previousAppender, appender))
            {
                return;
            }
        }
        else
        {
            synchronized (_appenderLock)
            {
                ROOT_LOGGER.addAppender(appender);
                _appender = appender;
            }
            appender.start();
        }

        // TODO generalise for virtualhost too
        StartupAppender startupAppender = (StartupAppender) ROOT_LOGGER.getAppender(StartupAppender.class.getName());
        if (startupAppender != null)
        {
            startupAppender.replayAccumulatedEvents(appender);
        }
    }

    private boolean startReplacementAppender(final Appender<ILoggingEvent> previousAppender,
                                             final Appender<ILoggingEvent> replacement)
    {
        boolean attached = false;
        Throwable failure = null;
        try
        {
            replacement.start();
            if (replacement.isStarted())
            {
                synchronized (_appenderLock)
                {
                    if (_appender == previousAppender)
                    {
                        ROOT_LOGGER.addAppender(replacement);
                        if (previousAppender.isStarted())
                        {
                            _appendersToStop.computeIfAbsent(previousAppender, ignored -> new AppenderCleanup());
                        }
                        ROOT_LOGGER.detachAppender(previousAppender);
                        _appender = replacement;
                        attached = true;
                    }
                }
            }
        }
        catch (final RuntimeException | Error e)
        {
            failure = e;
        }

        if (!attached)
        {
            synchronized (_appenderLock)
            {
                _appendersToStop.computeIfAbsent(replacement, ignored -> new AppenderCleanup());
            }
        }
        stopPendingAppenders(failure);
        return attached;
    }

    protected abstract Appender<ILoggingEvent> createAppenderInstance(Context context);

    protected abstract Collection<? extends LogInclusionRule> getLogInclusionRules();

    @StateTransition( currentState = { State.ERRORED, State.UNINITIALIZED, State.STOPPED }, desiredState = State.ACTIVE )
    private CompletableFuture<Void> doActivate()
    {
        setState(State.ACTIVE);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    protected CompletableFuture<Void> onDelete()
    {
        final Subject deletionSubject = SubjectExecutionContext.currentSubject();
        final List<CompletableFuture<Void>> cleanupFutures = new ArrayList<>();
        try
        {
            stopLogging();
        }
        catch (final RuntimeException | Error e)
        {
            cleanupFutures.add(CompletableFuture.failedFuture(e));
        }
        synchronized (_appenderLock)
        {
            for (final AppenderCleanup cleanup : _appendersToStop.values())
            {
                cleanupFutures.add(cleanup._completion);
            }
        }
        final CompletableFuture<Void> cleanupCompletion = new CompletableFuture<>();
        CompletableFuture.allOf(cleanupFutures.toArray(CompletableFuture[]::new)).whenComplete((result, failure) ->
                SubjectExecutionContext.withSubject(deletionSubject, () ->
                {
                    if (failure == null)
                    {
                        cleanupCompletion.complete(null);
                    }
                    else
                    {
                        cleanupCompletion.completeExceptionally(failure);
                    }
                }));
        return cleanupCompletion.thenComposeAsync(result -> super.onDelete(), getTaskExecutor());
    }

    public final long getErrorCount()
    {
        return _compositeFilter.getErrorCount();
    }

    public final long getWarnCount()
    {
        return _compositeFilter.getWarnCount();
    }

    public void stopLogging()
    {
        stopAppender();
    }

    private void stopAppender()
    {
        synchronized (_appenderLock)
        {
            final Appender<ILoggingEvent> appender = _appender;
            if (appender != null)
            {
                _appendersToStop.computeIfAbsent(appender, ignored -> new AppenderCleanup());
                ROOT_LOGGER.detachAppender(appender);
                _appender = null;
            }
        }
        stopPendingAppenders(null);
    }

    private void stopPendingAppenders(final Throwable failure)
    {
        final Map<Appender<ILoggingEvent>, AppenderCleanup> appenders = new IdentityHashMap<>();
        synchronized (_appenderLock)
        {
            for (final Map.Entry<Appender<ILoggingEvent>, AppenderCleanup> entry : _appendersToStop.entrySet())
            {
                final AppenderCleanup previousCleanup = entry.getValue();
                if (previousCleanup._state != StopState.STOPPING)
                {
                    final AppenderCleanup cleanup = previousCleanup._state == StopState.FAILED
                            ? new AppenderCleanup()
                            : previousCleanup;
                    cleanup._state = StopState.STOPPING;
                    entry.setValue(cleanup);
                    appenders.put(entry.getKey(), cleanup);
                }
            }
        }

        Throwable firstFailure = failure;
        for (final Map.Entry<Appender<ILoggingEvent>, AppenderCleanup> entry : appenders.entrySet())
        {
            final Appender<ILoggingEvent> appender = entry.getKey();
            final AppenderCleanup cleanup = entry.getValue();
            Throwable stopFailure = null;
            try
            {
                appender.stop();
            }
            catch (final RuntimeException | Error e)
            {
                stopFailure = e;
                if (firstFailure == null)
                {
                    firstFailure = e;
                }
                else if (firstFailure != e)
                {
                    firstFailure.addSuppressed(e);
                }
            }
            finally
            {
                synchronized (_appenderLock)
                {
                    if (stopFailure == null)
                    {
                        _appendersToStop.remove(appender);
                    }
                    else
                    {
                        cleanup._state = StopState.FAILED;
                    }
                }
                if (stopFailure == null)
                {
                    cleanup._completion.complete(null);
                }
                else
                {
                    cleanup._completion.completeExceptionally(stopFailure);
                }
            }
        }

        if (firstFailure instanceof RuntimeException)
        {
            throw (RuntimeException) firstFailure;
        }
        if (firstFailure instanceof Error)
        {
            throw (Error) firstFailure;
        }
    }

    public void resetStatistics()
    {
        _compositeFilter.resetStatistics();
    }

    protected Appender<ILoggingEvent> getAppender()
    {
        final Appender<ILoggingEvent> appender = _appender;
        return appender != null && ROOT_LOGGER.isAttached(appender) ? appender : null;
    }

    private enum StopState
    {
        PENDING,
        STOPPING,
        FAILED
    }

    private static final class AppenderCleanup
    {
        private final CompletableFuture<Void> _completion = new CompletableFuture<>();
        private StopState _state = StopState.PENDING;
    }

    private class LogInclusionRuleListener extends AbstractConfigurationChangeListener
    {

        @Override
        public void childAdded(final ConfiguredObject<?> object, final ConfiguredObject<?> child)
        {
            if (child instanceof LogBackLogInclusionRule)
            {
                addLogInclusionRule((LogBackLogInclusionRule) child);
            }
        }

        @Override
        public void childRemoved(final ConfiguredObject<?> object, final ConfiguredObject<?> child)
        {
            if (child instanceof LogBackLogInclusionRule)
            {
                removeLogInclusionRule((LogBackLogInclusionRule) child);
            }
        }
    }

    public static Map<String, Collection<String>> getSupportedVirtualHostLoggerChildTypes()
    {
        return getSupportedLoggerChildTypes(VirtualHostLogInclusionRule.class);
    }

    public static Map<String, Collection<String>> getSupportedBrokerLoggerChildTypes()
    {
        return getSupportedLoggerChildTypes(BrokerLogInclusionRule.class);
    }

    private static Map<String, Collection<String>> getSupportedLoggerChildTypes(Class<? extends ConfiguredObject> clazz)
    {
        return Collections.singletonMap(clazz.getSimpleName(), getSupportedLogInclusionRules(clazz));
    }


    private static Collection<String> getSupportedLogInclusionRules(Class<? extends ConfiguredObject> clazz)
    {

        final Iterable<ConfiguredObjectRegistration> registrations =
                (new QpidServiceLoader()).instancesOf(ConfiguredObjectRegistration.class);

        Set<String> supportedTypes = new HashSet<>();

        for(ConfiguredObjectRegistration registration : registrations)
        {
            for(Class<? extends ConfiguredObject> typeClass : registration.getConfiguredObjectClasses())
            {
                if(clazz.isAssignableFrom(typeClass))
                {
                    ManagedObject annotation = typeClass.getAnnotation(ManagedObject.class);

                    if (annotation.creatable() && annotation.defaultType().equals("") && LogBackLogInclusionRule.class.isAssignableFrom(typeClass))
                    {
                        supportedTypes.add(ConfiguredObjectTypeRegistry.getType(typeClass));
                    }
                }
            }
        }
        return Collections.unmodifiableCollection(supportedTypes);
    }

}
