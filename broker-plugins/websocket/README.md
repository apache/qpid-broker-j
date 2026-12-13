<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements. See the NOTICE file
distributed with this work for additional information
regarding copyright ownership. The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License. You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied. See the License for the
specific language governing permissions and limitations
under the License.
-->

# AMQP over WebSocket transport

## Jetty Core integration

The WS and WSS transports use `org.eclipse.jetty.websocket:jetty-websocket-jetty-server` and
Jetty's Core `ContextHandler`, `WebSocketUpgradeHandler`, and `ServerWebSocketContainer`.
The HTTP upgrade layer does not require servlets or the EE WebSocket integration.
The parent POM controls the Jetty version. Other broker modules continue to use Servlet
and Jakarta EE dependencies for their own features.

The container shares the server's executor and WebSocket components. Mapping configuration
is applied when the upgrade handler starts. The default mapping accepts the root path,
nested paths, and paths with query strings. Peer certificates come directly from the
negotiated transport endpoint, preserving certificate authentication over WSS.

`WebSocketCloseUpgradeHandler` uses the Core container's mapped negotiators with the existing
`WebSocketCloseMappings` handshaker. This preserves `DeadlineWebSocketCoreSession` and the
custom TCP and TLS connectors, so final AMQP output and the WebSocket close handshake retain
the broker's shared close deadline. Protocol scheduling and frame processing continue to
use the existing connection implementation and `WebSocketConnectionScheduler`.

## HTTP upgrade negotiation

WS and WSS require an exact, case-sensitive `amqp` token in the client's
`Sec-WebSocket-Protocol` offers. A valid offer receives HTTP 101 with exactly `amqp` selected,
including when other subprotocols appear in a comma-separated list or separate header fields.
Missing, empty, and unsupported offers, including `AMQP`, receive HTTP 400 before an AMQP
endpoint is created. Rejections use fixed messages without echoing client-supplied values.

Requests reaching the HTTP fallback receive HTTP 400 for GET without an accepted WebSocket
upgrade, or HTTP 405 with `Allow: GET` for unsupported methods. This applies to the root,
nested paths, and paths with query strings. The transport does not serve HTTP application
content. Rejections complete the Core callback and request connection closure.

These negotiation rules follow the
[AMQP WebSocket Binding 1.0](https://docs.oasis-open.org/amqp-bindmap/amqp-wsb/v1.0/amqp-wsb-v1.0.html),
[RFC 6455, section 4.2](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2), and
[RFC 9110, section 15.5.6](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.5.6).
