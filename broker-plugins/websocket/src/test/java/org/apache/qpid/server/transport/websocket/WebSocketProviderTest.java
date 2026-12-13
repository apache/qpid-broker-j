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
package org.apache.qpid.server.transport.websocket;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.Set;

import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.handler.ContextHandler;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.eclipse.jetty.websocket.server.ServerWebSocketContainer;
import org.eclipse.jetty.websocket.server.WebSocketUpgradeHandler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import org.apache.qpid.server.model.Broker;
import org.apache.qpid.server.model.Protocol;
import org.apache.qpid.server.model.Transport;
import org.apache.qpid.server.model.port.AmqpPort;
import org.apache.qpid.server.util.ServerScopedRuntimeException;
import org.apache.qpid.test.utils.QpidUnitTestExtension;

@ExtendWith(QpidUnitTestExtension.class)
class WebSocketProviderTest
{
    private AmqpPort<?> _port;

    @BeforeEach
    void setUp()
    {
        final Broker<?> broker = mock();
        when(broker.getNetworkBufferSize()).thenReturn(1024);
        _port = mock();
        doReturn(broker).when(_port).getParent();
        when(_port.getBindingAddress()).thenReturn("127.0.0.1");
    }

    @Test
    void testCoreContainerSharesServerResources() throws Exception
    {
        final WebSocketProvider provider = new WebSocketProvider(Transport.WS, null, _port,
                Set.of(Protocol.AMQP_1_0), Protocol.AMQP_1_0);
        try
        {
            provider.start();
            final Server server = field(provider, "_server", Server.class);
            final ServerWebSocketContainer container = container(server);
            assertTrue(container.isStarted());
            assertSame(server.getThreadPool(), container.getExecutor());
            assertEquals(0L, container.getMaxBinaryMessageSize());
        }
        finally
        {
            provider.close();
        }
        assertStopped(provider);
    }

    @Test
    void testCoreResourcesCanBeClosedAfterBindFailure() throws Exception
    {
        try (final ServerSocket occupied = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")))
        {
            when(_port.getPort()).thenReturn(occupied.getLocalPort());
            final WebSocketProvider provider = new WebSocketProvider(Transport.WS, null, _port,
                    Set.of(Protocol.AMQP_1_0), Protocol.AMQP_1_0);
            try
            {
                assertThrows(ServerScopedRuntimeException.class, provider::start);
            }
            finally
            {
                provider.close();
            }
            assertStopped(provider);
        }
    }

    private static ServerWebSocketContainer container(final Server server)
    {
        final ContextHandler context = assertInstanceOf(ContextHandler.class, server.getHandler());
        final WebSocketUpgradeHandler upgrades = assertInstanceOf(WebSocketUpgradeHandler.class, context.getHandler());
        return upgrades.getServerWebSocketContainer();
    }

    private static void assertStopped(final WebSocketProvider provider) throws Exception
    {
        final Server server = field(provider, "_server", Server.class);
        assertTrue(server.isStopped());
        assertTrue(((QueuedThreadPool) server.getThreadPool()).isStopped());
        assertTrue(container(server).isStopped());
        assertFalse(((ServerConnector) server.getConnectors()[0]).isOpen());
        final Thread checker = field(provider, "_connectionScheduler", Thread.class);
        checker.join(10_000L);
        assertFalse(checker.isAlive(), "WebSocket idle checker survived transport shutdown");
    }

    private static <T> T field(final WebSocketProvider provider, final String name, final Class<T> type)
            throws ReflectiveOperationException
    {
        final Field field = WebSocketProvider.class.getDeclaredField(name);
        field.setAccessible(true);
        return type.cast(field.get(provider));
    }
}
