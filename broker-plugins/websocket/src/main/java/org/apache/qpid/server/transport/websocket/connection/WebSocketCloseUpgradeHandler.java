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
package org.apache.qpid.server.transport.websocket.connection;

import java.util.function.Consumer;

import org.eclipse.jetty.http.pathmap.PathSpec;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.websocket.core.server.WebSocketMappings;
import org.eclipse.jetty.websocket.core.server.WebSocketNegotiator;
import org.eclipse.jetty.websocket.server.ServerWebSocketContainer;
import org.eclipse.jetty.websocket.server.WebSocketUpgradeHandler;

/** Uses the Core container's mappings with the broker's deadline-aware WebSocket sessions. */
public final class WebSocketCloseUpgradeHandler extends WebSocketUpgradeHandler
{
    private final WebSocketMappings _mappings;
    private final WebSocketCloseMappings _closeMappings;

    public WebSocketCloseUpgradeHandler(final ServerWebSocketContainer container,
                                        final Consumer<ServerWebSocketContainer> configurator)
    {
        super(container, configurator);
        _mappings = container.getBean(WebSocketMappings.class);
        _closeMappings = new WebSocketCloseMappings(_mappings.getWebSocketComponents());
    }

    @Override
    protected boolean handle(final ServerWebSocketContainer container,
                             final Request request,
                             final Response response,
                             final Callback callback)
    {
        try
        {
            final WebSocketNegotiator negotiator = _mappings.getMatchedNegotiator(request,
                    (upgradeRequest, pathSpec) -> upgradeRequest.setAttribute(PathSpec.class.getName(), pathSpec));
            return _closeMappings.upgrade(negotiator, request, response, callback, null);
        }
        catch (final Throwable failure)
        {
            Response.writeError(request, response, callback, failure);
            return true;
        }
    }
}
