/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.nifi.smb.common;

import com.hierynomus.mssmb2.SMB2Dialect;
import com.hierynomus.mssmb2.SMB2Packet;
import com.hierynomus.smbj.SmbConfig;
import com.hierynomus.smbj.connection.Connection;
import com.hierynomus.smbj.connection.NegotiatedProtocol;
import com.hierynomus.smbj.event.ConnectionClosed;
import com.hierynomus.smbj.event.SMBEventBus;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SmbClientTest {

    private static final String HOSTNAME = "smb-server.example.com";
    private static final int PORT = 445;

    @Test
    void testConnectReplacesConnectionClosedDuringEchoValidation() throws Exception {
        final SMBEventBus bus = mock(SMBEventBus.class);
        final Connection closingConnection = mock(Connection.class);
        final Connection freshConnection = mock(Connection.class);
        final NegotiatedProtocol protocol = new NegotiatedProtocol(SMB2Dialect.SMB_3_1_1, 0, 0, 0, false);

        when(closingConnection.release()).thenReturn(false);
        when(closingConnection.getNegotiatedProtocol()).thenReturn(protocol);
        final Future<SMB2Packet> echoFuture = CompletableFuture.completedFuture(mock(SMB2Packet.class));
        when(closingConnection.send(any())).thenReturn(echoFuture);
        // Connection initially reports connected, then closes by the time ECHO completes
        when(closingConnection.isConnected()).thenReturn(true, false);

        final SmbClient client = createTestClient(bus, true, closingConnection, freshConnection);

        final Connection result = client.connect(HOSTNAME, PORT);

        assertSame(freshConnection, result);
        verify(closingConnection).close(true);
        assertConnectionClosedPublished(bus);
        verify(closingConnection, never()).lease();
    }

    @Test
    void testConnectReplacesAlreadyDisconnectedConnection() throws Exception {
        final SMBEventBus bus = mock(SMBEventBus.class);
        final Connection closedConnection = mock(Connection.class);
        final Connection freshConnection = mock(Connection.class);

        when(closedConnection.isConnected()).thenReturn(false);

        final SmbClient client = createTestClient(bus, true, closedConnection, freshConnection);

        final Connection result = client.connect(HOSTNAME, PORT);

        assertSame(freshConnection, result);
        verify(closedConnection).close(true);
        assertConnectionClosedPublished(bus);
        verify(closedConnection, never()).send(any());
        verify(closedConnection, never()).lease();
    }

    @Test
    void testConnectReplacesConnectionWhenEchoFails() throws Exception {
        final SMBEventBus bus = mock(SMBEventBus.class);
        final Connection staleConnection = mock(Connection.class);
        final Connection freshConnection = mock(Connection.class);
        final NegotiatedProtocol protocol = new NegotiatedProtocol(SMB2Dialect.SMB_3_1_1, 0, 0, 0, false);

        when(staleConnection.isConnected()).thenReturn(true);
        when(staleConnection.release()).thenReturn(false);
        when(staleConnection.getNegotiatedProtocol()).thenReturn(protocol);
        final CompletableFuture<SMB2Packet> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new IOException("EOF while reading packet"));
        when(staleConnection.send(any())).thenReturn(failedFuture);

        final SmbClient client = createTestClient(bus, true, staleConnection, freshConnection);

        final Connection result = client.connect(HOSTNAME, PORT);

        assertSame(freshConnection, result);
        verify(staleConnection).close(true);
        assertConnectionClosedPublished(bus);
    }

    @Test
    void testConnectPropagatesInterruptWithoutClosingOrReconnecting() throws Exception {
        final SMBEventBus bus = mock(SMBEventBus.class);
        final Connection connection = mock(Connection.class);
        final NegotiatedProtocol protocol = new NegotiatedProtocol(SMB2Dialect.SMB_3_1_1, 0, 0, 0, false);
        @SuppressWarnings("unchecked")
        final Future<SMB2Packet> interruptedFuture = mock(Future.class);

        when(connection.isConnected()).thenReturn(true);
        when(connection.release()).thenReturn(false);
        when(connection.getNegotiatedProtocol()).thenReturn(protocol);
        when(connection.send(any())).thenReturn(interruptedFuture);
        when(interruptedFuture.get(anyLong(), any(TimeUnit.class))).thenThrow(new InterruptedException("stopped"));

        final SmbClient client = createTestClient(bus, true, connection);

        try {
            assertThrows(IOException.class, () -> client.connect(HOSTNAME, PORT));
            assertTrue(Thread.currentThread().isInterrupted());
            verify(connection, never()).close(true);
            verify(connection, never()).lease();
            verify(bus, never()).publish(any());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void testConnectSkipsEchoForNewlyCreatedConnection() throws Exception {
        final SMBEventBus bus = mock(SMBEventBus.class);
        final Connection newConnection = mock(Connection.class);

        when(newConnection.isConnected()).thenReturn(true);
        when(newConnection.release()).thenReturn(true);

        final SmbClient client = createTestClient(bus, true, newConnection);

        final Connection result = client.connect(HOSTNAME, PORT);

        assertSame(newConnection, result);
        verify(newConnection, never()).send(any());
        verify(newConnection).lease();
        verify(bus, never()).publish(any());
    }

    @Test
    void testConnectReturnsConnectionDirectlyWhenValidationDisabled() throws Exception {
        final SMBEventBus bus = mock(SMBEventBus.class);
        final Connection connection = mock(Connection.class);

        final SmbClient client = createTestClient(bus, false, connection);

        final Connection result = client.connect(HOSTNAME, PORT);

        assertSame(connection, result);
        verify(connection, never()).isConnected();
        verify(connection, never()).release();
        verify(connection, never()).send(any());
        verify(bus, never()).publish(any());
    }

    @Test
    void testConnectReturnsHealthyReusedConnection() throws Exception {
        final SMBEventBus bus = mock(SMBEventBus.class);
        final Connection healthyConnection = mock(Connection.class);
        final NegotiatedProtocol protocol = new NegotiatedProtocol(SMB2Dialect.SMB_3_1_1, 0, 0, 0, false);

        when(healthyConnection.isConnected()).thenReturn(true);
        when(healthyConnection.release()).thenReturn(false);
        when(healthyConnection.getNegotiatedProtocol()).thenReturn(protocol);
        when(healthyConnection.send(any())).thenReturn(CompletableFuture.completedFuture(mock(SMB2Packet.class)));

        final SmbClient client = createTestClient(bus, true, healthyConnection);

        final Connection result = client.connect(HOSTNAME, PORT);

        assertSame(healthyConnection, result);
        verify(healthyConnection).lease();
        verify(bus, never()).publish(any());
    }

    private static void assertConnectionClosedPublished(final SMBEventBus bus) {
        final ArgumentCaptor<ConnectionClosed> captor = ArgumentCaptor.forClass(ConnectionClosed.class);
        verify(bus).publish(captor.capture());
        assertEquals(HOSTNAME, captor.getValue().getHostname());
        assertEquals(PORT, captor.getValue().getPort());
    }

    private static SmbClient createTestClient(
            final SMBEventBus bus,
            final boolean connectionValidationEnabled,
            final Connection... connections) {
        final Deque<Connection> queue = new ArrayDeque<>();
        for (final Connection c : connections) {
            queue.add(c);
        }
        return new SmbClient(SmbConfig.createDefaultConfig(), bus, connectionValidationEnabled) {
            @Override
            Connection establishConnection(final String hostname, final int port) {
                return queue.removeFirst();
            }
        };
    }
}
