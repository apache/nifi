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
package org.apache.nifi.processors.standard.ftp;

import org.apache.commons.net.ftp.FTPClient;
import org.apache.commons.net.ftp.FTPSClient;
import org.apache.nifi.processors.standard.GetFTP;
import org.apache.nifi.processors.standard.socket.ClientConfigurationException;
import org.apache.nifi.processors.standard.util.FTPTransfer;
import org.apache.nifi.proxy.ProxyConfiguration;
import org.apache.nifi.proxy.ProxyConfigurationService;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.ssl.SSLContextProvider;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;

import java.io.IOException;
import java.net.Proxy;
import java.util.List;
import java.util.Map;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class StandardFTPClientProviderTest {
    private final StandardFTPClientProvider provider = new StandardFTPClientProvider();
    private final TestRunner runner = TestRunners.newTestRunner(GetFTP.class);
    private final SSLContext sslContext = mock(SSLContext.class);

    @BeforeEach
    void configureRunner() {
        runner.setProperty(FTPTransfer.HOSTNAME, "localhost");
        runner.setProperty(FTPTransfer.USERNAME, "user");
        runner.setProperty(FTPTransfer.PASSWORD, "password");
        runner.setProperty(FTPTransfer.REMOTE_PATH, "/");
    }

    @Test
    void testPlainFtp() throws Exception {
        try (MockedConstruction<FTPClient> clients = mockConstruction(FTPClient.class, (client, context) -> configureClient(client))) {
            final FTPClient client = provider.getClient(runner.getProcessContext(), Map.of());
            assertSame(clients.constructed().getFirst(), client);
            verify(client).setRemoteVerificationEnabled(false);
            verify(client).connect("localhost", 21);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSecureClient(final boolean implicit) throws Exception {
        configureSsl();
        if (implicit) {
            runner.setProperty(FTPTransfer.FTPS_MODE, FTPTransfer.FTPS_MODE_IMPLICIT);
        }
        try (MockedConstruction<FTPSClient> clients = mockConstruction(FTPSClient.class, (client, context) -> {
            assertEquals(List.of(implicit, sslContext), context.arguments());
            configureClient(client);
        })) {
            final FTPClient client = provider.getClient(runner.getProcessContext(), Map.of());
            final FTPSClient secure = clients.constructed().getFirst();
            assertSame(secure, client);
            final InOrder order = inOrder(secure);
            order.verify(secure).setEndpointCheckingEnabled(true);
            order.verify(secure).setRemoteVerificationEnabled(true);
            order.verify(secure).connect("localhost", 21);
            order.verify(secure).login("user", "password");
            order.verify(secure).execPBSZ(0);
            order.verify(secure).execPROT("P");
            order.verify(secure).setFileType(FTPClient.BINARY_FILE_TYPE);
        }
    }

    @Test
    void testDataProtectionFailureDisconnects() throws Exception {
        configureSsl();
        final SSLException failure = new SSLException("Protection rejected");
        try (MockedConstruction<FTPSClient> clients = mockConstruction(FTPSClient.class, (client, context) -> {
            configureClient(client);
            doThrow(failure).when(client).execPROT("P");
        })) {
            final ClientConfigurationException exception = assertThrows(ClientConfigurationException.class, () -> provider.getClient(runner.getProcessContext(), Map.of()));
            assertSame(failure, exception.getCause());
            verify(clients.constructed().getFirst()).disconnect();
        }
    }

    @ParameterizedTest
    @EnumSource(Proxy.Type.class)
    void testProxyValidation(final Proxy.Type type) throws InitializationException {
        configureSsl();
        final ProxyConfiguration configuration = new ProxyConfiguration();
        configuration.setProxyType(type);
        final ProxyConfigurationService proxy = mock(ProxyConfigurationService.class);
        when(proxy.getIdentifier()).thenReturn("proxy");
        when(proxy.getConfiguration()).thenReturn(configuration);
        runner.addControllerService("proxy", proxy);
        runner.enableControllerService(proxy);
        runner.setProperty(FTPTransfer.PROXY_CONFIGURATION_SERVICE, "proxy");
        if (type == Proxy.Type.DIRECT) {
            runner.assertValid();
        } else {
            runner.assertNotValid();
        }
        runner.removeProperty(FTPTransfer.SSL_CONTEXT_SERVICE);
        runner.assertValid();
    }

    private void configureSsl() throws InitializationException {
        final SSLContextProvider service = mock(SSLContextProvider.class);
        when(service.getIdentifier()).thenReturn("ssl");
        when(service.createContext()).thenReturn(sslContext);
        runner.addControllerService("ssl", service);
        runner.enableControllerService(service);
        runner.setProperty(FTPTransfer.SSL_CONTEXT_SERVICE, "ssl");
    }

    private void configureClient(final FTPClient client) throws IOException {
        when(client.login("user", "password")).thenReturn(true);
        when(client.setFileType(FTPClient.BINARY_FILE_TYPE)).thenReturn(true);
    }
}
