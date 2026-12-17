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
package org.apache.nifi.services.smb;

import com.hierynomus.mserref.NtStatus;
import com.hierynomus.mssmb2.SMB2MessageCommandCode;
import com.hierynomus.mssmb2.SMB2PacketHeader;
import com.hierynomus.mssmb2.SMBApiException;
import com.hierynomus.protocol.transport.TransportException;
import com.hierynomus.smbj.common.SMBRuntimeException;
import com.hierynomus.smbj.connection.Connection;
import com.hierynomus.smbj.session.Session;
import com.hierynomus.smbj.share.DiskShare;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.smb.common.SmbClient;
import org.apache.nifi.smb.common.SmbProperties;
import org.apache.nifi.util.MockPropertyContext;
import org.junit.jupiter.api.Test;

import java.io.EOFException;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SmbjClientProviderTest {

    private static final String HOSTNAME = "smb-server.example.com";
    private static final int PORT = 445;
    private static final String SHARE = "share";

    @Test
    void testGetClientRetriesAndUnregistersWhenAuthenticateFailsWithTransportException() throws Exception {
        final SmbClient smbClient = mock(SmbClient.class);
        final Connection staleConnection = mock(Connection.class);
        final Connection freshConnection = mock(Connection.class);
        final Session session = mock(Session.class);
        final DiskShare diskShare = mock(DiskShare.class);
        final ComponentLog logger = mock(ComponentLog.class);

        when(smbClient.connect(HOSTNAME, PORT)).thenReturn(staleConnection, freshConnection);
        when(staleConnection.authenticate(any()))
                .thenThrow(new SMBRuntimeException(new TransportException(new EOFException("EOF while reading packet"))));
        doThrow(new IOException("broken pipe")).when(staleConnection).close(true);
        when(freshConnection.authenticate(any())).thenReturn(session);
        when(session.connectShare(SHARE)).thenReturn(diskShare);

        final SmbjClientProvider provider = new SmbjClientProvider(createPropertyContext(), logger, smbClient);

        final SmbClientService service = provider.getClient(logger, Map.of());

        assertNotNull(service);
        verify(staleConnection).close(true);
        verify(smbClient).unregisterConnection(HOSTNAME, PORT);
        verify(smbClient, times(2)).connect(HOSTNAME, PORT);
    }

    @Test
    void testGetClientRetriesWhenAuthenticateFailsWithTimeoutTransportException() throws Exception {
        final SmbClient smbClient = mock(SmbClient.class);
        final Connection staleConnection = mock(Connection.class);
        final Connection freshConnection = mock(Connection.class);
        final Session session = mock(Session.class);
        final DiskShare diskShare = mock(DiskShare.class);
        final ComponentLog logger = mock(ComponentLog.class);

        when(smbClient.connect(HOSTNAME, PORT)).thenReturn(staleConnection, freshConnection);
        when(staleConnection.authenticate(any()))
                .thenThrow(new SMBRuntimeException(new TransportException(new TimeoutException("Timed out"))));
        when(freshConnection.authenticate(any())).thenReturn(session);
        when(session.connectShare(SHARE)).thenReturn(diskShare);

        final SmbjClientProvider provider = new SmbjClientProvider(createPropertyContext(), logger, smbClient);

        final SmbClientService service = provider.getClient(logger, Map.of());

        assertNotNull(service);
        verify(smbClient).unregisterConnection(HOSTNAME, PORT);
        verify(smbClient, times(2)).connect(HOSTNAME, PORT);
    }

    @Test
    void testGetClientRetriesWhenAuthenticateFailsWithNestedIOException() throws Exception {
        final SmbClient smbClient = mock(SmbClient.class);
        final Connection staleConnection = mock(Connection.class);
        final Connection freshConnection = mock(Connection.class);
        final Session session = mock(Session.class);
        final DiskShare diskShare = mock(DiskShare.class);
        final ComponentLog logger = mock(ComponentLog.class);

        when(smbClient.connect(HOSTNAME, PORT)).thenReturn(staleConnection, freshConnection);
        when(staleConnection.authenticate(any()))
                .thenThrow(new SMBRuntimeException(new EOFException("EOF while reading packet")));
        when(freshConnection.authenticate(any())).thenReturn(session);
        when(session.connectShare(SHARE)).thenReturn(diskShare);

        final SmbjClientProvider provider = new SmbjClientProvider(createPropertyContext(), logger, smbClient);

        final SmbClientService service = provider.getClient(logger, Map.of());

        assertNotNull(service);
        verify(smbClient).unregisterConnection(HOSTNAME, PORT);
        verify(smbClient, times(2)).connect(HOSTNAME, PORT);
    }

    @Test
    void testGetClientDoesNotRetryInterruptedTransportException() throws Exception {
        final SmbClient smbClient = mock(SmbClient.class);
        final Connection connection = mock(Connection.class);
        final ComponentLog logger = mock(ComponentLog.class);

        when(smbClient.connect(HOSTNAME, PORT)).thenReturn(connection);
        when(connection.authenticate(any()))
                .thenThrow(new SMBRuntimeException(new TransportException(new InterruptedException("stopped"))));

        final SmbjClientProvider provider = new SmbjClientProvider(createPropertyContext(), logger, smbClient);

        assertThrows(IOException.class, () -> provider.getClient(logger, Map.of()));
        verify(smbClient, times(1)).connect(HOSTNAME, PORT);
        verify(smbClient, never()).unregisterConnection(HOSTNAME, PORT);
        verify(connection, never()).close(true);
    }

    @Test
    void testGetClientDoesNotRetryAuthenticationFailure() throws Exception {
        final SmbClient smbClient = mock(SmbClient.class);
        final Connection connection = mock(Connection.class);
        final ComponentLog logger = mock(ComponentLog.class);
        final SMB2PacketHeader header = new SMB2PacketHeader();
        header.setStatusCode(NtStatus.STATUS_LOGON_FAILURE.getValue());
        header.setMessageType(SMB2MessageCommandCode.SMB2_SESSION_SETUP);

        when(smbClient.connect(HOSTNAME, PORT)).thenReturn(connection);
        when(connection.authenticate(any())).thenThrow(new SMBApiException(header, "Authentication failed"));

        final SmbjClientProvider provider = new SmbjClientProvider(createPropertyContext(), logger, smbClient);

        assertThrows(IOException.class, () -> provider.getClient(logger, Map.of()));
        verify(smbClient, times(1)).connect(HOSTNAME, PORT);
        verify(smbClient, never()).unregisterConnection(HOSTNAME, PORT);
    }

    private static MockPropertyContext createPropertyContext() {
        final Map<PropertyDescriptor, String> properties = new HashMap<>();
        properties.put(SmbProperties.HOSTNAME, HOSTNAME);
        properties.put(SmbProperties.PORT, String.valueOf(PORT));
        properties.put(SmbProperties.SHARE, SHARE);
        properties.put(SmbProperties.AUTHENTICATION_TYPE, SmbProperties.AuthenticationType.PASSWORD.getValue());
        properties.put(SmbProperties.USERNAME, "user");
        properties.put(SmbProperties.PASSWORD, "password");
        properties.put(SmbProperties.DOMAIN, "domain");
        return new MockPropertyContext(properties);
    }
}
