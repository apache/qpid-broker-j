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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import org.apache.qpid.server.bytebuffer.QpidByteBuffer;
import org.apache.qpid.server.model.Broker;
import org.apache.qpid.server.model.Protocol;
import org.apache.qpid.server.model.Transport;
import org.apache.qpid.server.model.port.AmqpPort;
import org.apache.qpid.server.transport.AcceptingTransport;
import org.apache.qpid.server.transport.AggregateTicker;
import org.apache.qpid.server.transport.MultiVersionProtocolEngine;
import org.apache.qpid.server.transport.MultiVersionProtocolEngineFactory;
import org.apache.qpid.server.transport.ServerNetworkConnection;
import org.apache.qpid.server.transport.TransportProvider;
import org.apache.qpid.server.transport.websocket.WebSocketTransportProviderFactory;
import org.apache.qpid.test.utils.QpidUnitTestExtension;
import org.apache.qpid.test.utils.tls.KeyCertificatePair;
import org.apache.qpid.test.utils.tls.TlsResourceBuilder;

@ExtendWith(QpidUnitTestExtension.class)
class WebSocketTransportTest
{
    private static final int BUFFER_SIZE = 1024;
    private static final int TIMEOUT_MILLIS = 5000;
    private static final String UPGRADE_HEADERS = "Upgrade: websocket\r\nConnection: Upgrade\r\n" +
            "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";

    private static SSLContext _sslContext;

    private CompletableFuture<ServerNetworkConnection> _connected;
    private CompletableFuture<Void> _closed;
    private AcceptingTransport _provider;
    private MultiVersionProtocolEngineFactory _factory;
    private volatile WebSocketConnection _connection;

    @BeforeAll
    static void setUpTls() throws Exception
    {
        final KeyCertificatePair certificate = TlsResourceBuilder.createSelfSigned("CN=localhost");
        final KeyStore keys = KeyStore.getInstance(KeyStore.getDefaultType());
        keys.load(null, null);
        final char[] password = "test-password".toCharArray();
        keys.setKeyEntry("server", certificate.privateKey(), password, new Certificate[] {certificate.certificate()});
        final KeyManagerFactory keyManagers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManagers.init(keys, password);
        final TrustManagerFactory trustManagers =
                TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustManagers.init(keys);
        _sslContext = SSLContext.getInstance("TLS");
        _sslContext.init(keyManagers.getKeyManagers(), trustManagers.getTrustManagers(), null);
    }

    @BeforeEach
    void setUp()
    {
        _connected = new CompletableFuture<>();
        _closed = new CompletableFuture<>();
        _provider = null;
        _connection = null;
        QpidByteBuffer.deinitialisePool();
        QpidByteBuffer.initialisePool(BUFFER_SIZE, 32, 0.5);
    }

    @AfterEach
    void tearDown()
    {
        try
        {
            if (_provider != null)
            {
                _provider.close();
            }
            assertEquals(0, QpidByteBuffer.getNumberOfBuffersInUse(),
                         "Transport retained pooled buffers after shutdown");
        }
        finally
        {
            QpidByteBuffer.deinitialisePool();
        }
    }

    @ParameterizedTest
    @CsvSource({"WS, /", "WSS, /", "WS, /?transport=amqp", "WSS, /?transport=amqp", "WS, /amqp", "WSS, /amqp",
            "WS, /nested/path?transport=amqp", "WSS, /nested/path?transport=amqp"})
    void testUpgradeMappingPreservesPaths(final Transport transport, final String path) throws Exception
    {
        startProvider(transport);
        assertValidConnection(transport, path, "Sec-WebSocket-Protocol: amqp\r\n", false);
    }

    @ParameterizedTest
    @CsvSource({"WS, GET, /, 400, ''", "WSS, GET, /, 400, ''",
            "WS, GET, /?transport=amqp, 400, ''", "WSS, GET, /?transport=amqp, 400, ''",
            "WS, GET, /amqp, 400, ''", "WSS, GET, /amqp, 400, ''",
            "WS, GET, /nested/path?transport=amqp, 400, ''", "WSS, GET, /nested/path?transport=amqp, 400, ''",
            "WS, POST, /, 405, GET", "WSS, POST, /, 405, GET",
            "WS, HEAD, /amqp, 405, GET", "WSS, HEAD, /amqp, 405, GET",
            "WS, OPTIONS, /?transport=amqp, 405, GET", "WSS, OPTIONS, /?transport=amqp, 405, GET",
            "WS, PUT, /nested/path?transport=amqp, 405, GET",
            "WSS, PUT, /nested/path?transport=amqp, 405, GET"})
    void testHttpRequestsAreNotUpgraded(final Transport transport,
                                        final String method,
                                        final String path,
                                        final int expectedStatus,
                                        final String expectedAllow) throws Exception
    {
        startProvider(transport);
        assertHttpRejection(transport, method, path, "", expectedStatus, expectedAllow);
        assertValidConnection(transport, "/", "Sec-WebSocket-Protocol: amqp\r\n", false);
    }

    @ParameterizedTest
    @EnumSource(value = Transport.class, names = {"WS", "WSS"})
    void testIncompleteUpgradeHeadersAreRejected(final Transport transport) throws Exception
    {
        startProvider(transport);
        for (final String headers : List.of("Upgrade: websocket\r\n", "Connection: Upgrade\r\n"))
        {
            assertHttpRejection(transport, "GET", "/", headers, 400, "");
        }
        assertValidConnection(transport, "/", "Sec-WebSocket-Protocol: amqp\r\n", false);
    }

    @ParameterizedTest
    @EnumSource(value = Transport.class, names = {"WS", "WSS"})
    void testUpgradeHeadersDoNotPermitUnsupportedMethods(final Transport transport) throws Exception
    {
        startProvider(transport);
        assertHttpRejection(transport, "POST", "/amqp", UPGRADE_HEADERS + "Sec-WebSocket-Protocol: amqp\r\n",
                405, "GET");
        assertValidConnection(transport, "/", "Sec-WebSocket-Protocol: amqp\r\n", false);
    }

    @ParameterizedTest
    @MethodSource("rejectedSubprotocolOffers")
    void testUpgradeRejectsMissingAmqpSubprotocol(final Transport transport, final String protocolHeaders)
            throws Exception
    {
        startProvider(transport);
        assertHttpRejection(transport, "GET", "/", UPGRADE_HEADERS + protocolHeaders +
                "Sec-WebSocket-Extensions: permessage-deflate\r\n", 400, "");
        assertValidConnection(transport, "/", "Sec-WebSocket-Protocol: amqp\r\n", false);
    }

    @ParameterizedTest
    @MethodSource("acceptedSubprotocolOffers")
    void testUpgradeSelectsExactAmqpSubprotocol(final Transport transport, final String protocolHeaders)
            throws Exception
    {
        startProvider(transport);
        assertValidConnection(transport, "/", protocolHeaders, true);
    }

    private static Stream<Arguments> rejectedSubprotocolOffers()
    {
        return subprotocolOffers("", "Sec-WebSocket-Protocol: \r\n", "Sec-WebSocket-Protocol: mqtt\r\n",
                "Sec-WebSocket-Protocol: AMQP\r\n", "Sec-WebSocket-Protocol: Amqp\r\n",
                "Sec-WebSocket-Protocol: amqp1.0\r\n", "Sec-WebSocket-Protocol: mqtt, AMQP\r\n");
    }

    private static Stream<Arguments> acceptedSubprotocolOffers()
    {
        return subprotocolOffers("Sec-WebSocket-Protocol: amqp\r\n", "Sec-WebSocket-Protocol: mqtt, amqp\r\n",
                "Sec-WebSocket-Protocol: amqp, mqtt\r\n", "Sec-WebSocket-Protocol: AMQP, amqp\r\n",
                "sec-websocket-protocol: \t mqtt , \t amqp \t\r\n",
                "Sec-WebSocket-Protocol: mqtt\r\nSec-WebSocket-Protocol: amqp\r\n");
    }

    private static Stream<Arguments> subprotocolOffers(final String... protocolHeaders)
    {
        return Stream.of(Transport.WS, Transport.WSS)
                .flatMap(transport -> Arrays.stream(protocolHeaders).map(headers -> Arguments.of(transport, headers)));
    }

    private void startProvider(final Transport transport) throws Exception
    {
        final Broker<?> broker = mock();
        when(broker.getNetworkBufferSize()).thenReturn(BUFFER_SIZE);
        final AmqpPort<?> port = mock();
        doReturn(broker).when(port).getParent();
        when(port.getBindingAddress()).thenReturn("127.0.0.1");
        when(port.getSSLContext()).thenReturn(_sslContext);
        when(port.getWantClientAuth()).thenReturn(true);
        when(port.getContextValue(Long.class, AmqpPort.FINAL_WRITE_TIMEOUT)).thenReturn(250L);
        final Set<Transport> transports = Set.of(transport);
        final TransportProvider transportProvider =
                new WebSocketTransportProviderFactory().getTransportProvider(transports);
        _provider = transportProvider.createTransport(transports, _sslContext, port, Set.of(Protocol.AMQP_1_0),
                Protocol.AMQP_1_0);
        final MultiVersionProtocolEngine engine = mock();
        when(engine.getAggregateTicker()).thenReturn(new AggregateTicker());
        when(engine.processPendingIterator()).thenAnswer(invocation -> Collections.emptyIterator());
        doAnswer(invocation ->
        {
            _connection = (WebSocketConnection) invocation.getArgument(0, ServerNetworkConnection.class);
            _connected.complete(_connection);
            return null;
        }).when(engine).setNetworkConnection(any(ServerNetworkConnection.class));
        doAnswer(invocation ->
        {
            _closed.complete(null);
            return null;
        }).when(engine).closed();
        doAnswer(invocation ->
        {
            final QpidByteBuffer input = invocation.getArgument(0);
            _connection.send(input);
            input.position(input.limit());
            _connection.flush();
            return null;
        }).when(engine).received(any(QpidByteBuffer.class));
        _factory = mock();
        when(_factory.newProtocolEngine(any(SocketAddress.class))).thenReturn(engine);
        final Field field = _provider.getClass().getDeclaredField("_factory");
        field.setAccessible(true);
        field.set(_provider, _factory);
        _provider.start();
    }

    private Socket openSocket(final Transport transport) throws IOException
    {
        final Socket socket = transport == Transport.WSS ? _sslContext.getSocketFactory().createSocket() : new Socket();
        try
        {
            socket.connect(new InetSocketAddress("127.0.0.1", _provider.getAcceptingPort()), TIMEOUT_MILLIS);
            socket.setSoTimeout(TIMEOUT_MILLIS);
            return socket;
        }
        catch (final IOException e)
        {
            socket.close();
            throw e;
        }
    }

    private void assertValidConnection(final Transport transport,
                                       final String path,
                                       final String protocolHeaders,
                                       final boolean compression) throws Exception
    {
        try (final Socket socket = openSocket(transport))
        {
            final String headers = UPGRADE_HEADERS + protocolHeaders + (compression ?
                    "Sec-WebSocket-Extensions: permessage-deflate; client_no_context_takeover; " +
                            "server_no_context_takeover\r\n" : "");
            final String response = sendHttpRequest(socket, "GET " + path + " HTTP/1.1\r\nHost: localhost\r\n" +
                    headers + "\r\n");
            assertTrue(response.startsWith("HTTP/1.1 101 "), response);
            assertEquals(List.of("amqp"), headerValues(response, "Sec-WebSocket-Protocol"));
            assertEquals(List.of("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="), headerValues(response, "Sec-WebSocket-Accept"));
            assertEquals(compression, response.contains("permessage-deflate"));
            final ServerNetworkConnection connection = _connected.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            if (transport == Transport.WSS)
            {
                assertNotNull(connection.getPeerCertificate());
            }
            else
            {
                assertNull(connection.getPeerCertificate());
            }
            final byte[] payload = {1, 2, 3, 4};
            sendFrame(socket, compression ? 0x89 : 0x82, payload);
            if (compression)
            {
                assertFrame(socket, 0x8A, payload);
            }
            else
            {
                assertBinaryEcho(socket, payload);
            }
            sendFrame(socket, 0x88, new byte[] {3, (byte) 232});
            assertFrame(socket, 0x88, new byte[] {3, (byte) 232});
            _closed.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        }
    }

    private void assertHttpRejection(final Transport transport,
                                     final String method,
                                     final String path,
                                     final String headers,
                                     final int expectedStatus,
                                     final String expectedAllow)
            throws IOException
    {
        try (final Socket socket = openSocket(transport))
        {
            final String response = sendHttpRequest(socket, method + " " + path +
                    " HTTP/1.1\r\nHost: localhost\r\n" + headers + "\r\n");
            assertTrue(response.startsWith("HTTP/1.1 " + expectedStatus + " "), response);
            assertEquals(expectedAllow.isEmpty() ? List.of() : List.of(expectedAllow), headerValues(response, "Allow"));
            assertEquals(List.of("close"), headerValues(response, "Connection"));
            final byte[] body = socket.getInputStream().readNBytes(16384);
            assertTrue(body.length < 16384, "The HTTP rejection did not complete and close its transport");
            if ("HEAD".equals(method))
            {
                assertEquals(0, body.length, "A HEAD response must not contain a body");
            }
            else
            {
                assertEquals(List.of(Integer.toString(body.length)), headerValues(response, "Content-Length"),
                        "The rejection response body was incomplete");
            }
            assertEquals(List.of(), headerValues(response, "Sec-WebSocket-Accept"));
            assertEquals(List.of(), headerValues(response, "Sec-WebSocket-Protocol"));
            assertEquals(List.of(), headerValues(response, "Sec-WebSocket-Extensions"));
            verify(_factory, never()).newProtocolEngine(any(SocketAddress.class));
            assertNull(_connection);
            assertEquals(0, QpidByteBuffer.getNumberOfBuffersInUse());
        }
    }

    private static List<String> headerValues(final String response, final String name)
    {
        final String prefix = name + ":";
        return response.lines().filter(line -> line.regionMatches(true, 0, prefix, 0, prefix.length()))
                .map(line -> line.substring(prefix.length()).trim()).toList();
    }

    private static String sendHttpRequest(final Socket socket, final String request) throws IOException
    {
        final InputStream input = socket.getInputStream();
        final OutputStream output = socket.getOutputStream();
        output.write(request.getBytes(StandardCharsets.US_ASCII));
        output.flush();
        final StringBuilder response = new StringBuilder();
        while (!response.toString().endsWith("\r\n\r\n"))
        {
            final int value = input.read();
            if (value < 0 || response.length() >= 16384)
            {
                throw new IOException("Incomplete WebSocket handshake");
            }
            response.append((char) value);
        }
        return response.toString();
    }

    private static void sendFrame(final Socket socket, final int flags, final byte[] payload) throws IOException
    {
        final OutputStream output = socket.getOutputStream();
        final byte[] mask = {1, 2, 3, 4};
        final byte[] frame = new byte[2 + mask.length + payload.length];
        frame[0] = (byte) flags;
        frame[1] = (byte) (0x80 | payload.length);
        System.arraycopy(mask, 0, frame, 2, mask.length);
        for (int i = 0; i < payload.length; i++)
        {
            frame[2 + mask.length + i] = (byte) (payload[i] ^ mask[i % mask.length]);
        }
        output.write(frame);
        output.flush();
    }

    private static void assertBinaryEcho(final Socket socket, final byte[] payload) throws IOException
    {
        final InputStream input = socket.getInputStream();
        final ByteArrayOutputStream echoed = new ByteArrayOutputStream();
        while (echoed.size() < payload.length)
        {
            assertEquals(0x82, input.read());
            final int length = input.read();
            assertTrue(length > 0 && length <= payload.length - echoed.size());
            final byte[] frame = input.readNBytes(length);
            assertEquals(length, frame.length);
            echoed.write(frame);
        }
        assertArrayEquals(payload, echoed.toByteArray());
    }

    private static void assertFrame(final Socket socket, final int flags, final byte[] payload) throws IOException
    {
        final InputStream input = socket.getInputStream();
        assertEquals(flags, input.read());
        assertEquals(payload.length, input.read());
        assertArrayEquals(payload, input.readNBytes(payload.length));
    }
}
