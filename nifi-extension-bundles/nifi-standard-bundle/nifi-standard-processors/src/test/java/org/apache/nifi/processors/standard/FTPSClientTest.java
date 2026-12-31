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
package org.apache.nifi.processors.standard;

import org.apache.ftpserver.DataConnectionConfigurationFactory;
import org.apache.ftpserver.FtpServer;
import org.apache.ftpserver.FtpServerFactory;
import org.apache.ftpserver.command.CommandFactoryFactory;
import org.apache.ftpserver.ftplet.FtpException;
import org.apache.ftpserver.listener.ListenerFactory;
import org.apache.ftpserver.ssl.ClientAuth;
import org.apache.ftpserver.ssl.SslConfiguration;
import org.apache.ftpserver.usermanager.ClearTextPasswordEncryptor;
import org.apache.ftpserver.usermanager.PropertiesUserManagerFactory;
import org.apache.nifi.processor.Processor;
import org.apache.nifi.processor.util.list.AbstractListProcessor;
import org.apache.nifi.processors.standard.ftp.commands.NotSupportedCommand;
import org.apache.nifi.processors.standard.util.FTPTransfer;
import org.apache.nifi.proxy.ProxyConfiguration;
import org.apache.nifi.proxy.ProxyConfigurationService;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.security.cert.builder.StandardCertificateBuilder;
import org.apache.nifi.security.ssl.EphemeralKeyStoreBuilder;
import org.apache.nifi.security.ssl.StandardSslContextBuilder;
import org.apache.nifi.ssl.SSLContextProvider;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.security.auth.x500.X500Principal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class FTPSClientTest {
    private static final String FILENAME = "transfer.txt";
    private static final String CONTENT = "Encrypted file transfer";
    private static final String USERNAME = "ftpuser";
    private static final String PASSWORD = "password";

    private static SSLContext serverContext;
    private static SSLContext clientContext;

    @TempDir
    Path directory;

    @TempDir
    Path configurationDirectory;

    private final FtpServerFactory serverFactory = new FtpServerFactory();
    private FtpServer server;
    private int port = 21;

    @BeforeAll
    static void createContexts() throws GeneralSecurityException {
        final KeyPair keyPair = KeyPairGenerator.getInstance("RSA").generateKeyPair();
        final X509Certificate certificate = new StandardCertificateBuilder(keyPair, new X500Principal("CN=localhost"), Duration.ofHours(1)).build();
        final KeyStore keyStore = new EphemeralKeyStoreBuilder()
                .addPrivateKeyEntry(new KeyStore.PrivateKeyEntry(keyPair.getPrivate(), new Certificate[]{certificate}))
                .build();
        serverContext = new StandardSslContextBuilder().keyStore(keyStore).keyPassword(new char[]{}).build();
        clientContext = new StandardSslContextBuilder().trustStore(new EphemeralKeyStoreBuilder().addCertificate(certificate).build()).build();
    }

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop();
        }
    }

    @ParameterizedTest
    @CsvSource({"false, Passive", "false, Active", "true, Passive", "true, Active"})
    void testFileTransfers(final boolean implicit, final String connectionMode) throws Exception {
        startServer(implicit);
        final TestRunner put = createRunner(PutFTP.class, implicit, connectionMode, clientContext);
        put.setProperty(PutFTP.REMOTE_PATH, "/");
        put.enqueue(CONTENT, Map.of("filename", FILENAME));
        put.run();
        put.assertAllFlowFilesTransferred(PutFTP.REL_SUCCESS, 1);

        final TestRunner list = createRunner(ListFTP.class, implicit, connectionMode, clientContext);
        list.setProperty(ListFTP.FILE_TRANSFER_LISTING_STRATEGY, AbstractListProcessor.NO_TRACKING);
        list.setProperty(FTPTransfer.REMOTE_PATH, "/");
        list.run();
        list.assertAllFlowFilesTransferred(ListFTP.REL_SUCCESS, 1);
        final MockFlowFile listed = list.getFlowFilesForRelationship(ListFTP.REL_SUCCESS).getFirst();
        listed.assertAttributeEquals("ftp.remote.host", "localhost");
        listed.assertAttributeEquals("ftp.remote.port", Integer.toString(port));
        listed.assertAttributeEquals("filename", FILENAME);

        final TestRunner fetch = createRunner(FetchFTP.class, implicit, connectionMode, clientContext);
        fetch.setProperty(FetchFTP.REMOTE_FILENAME, "/${filename}");
        fetch.enqueue(listed);
        fetch.run();
        fetch.assertAllFlowFilesTransferred(FetchFTP.REL_SUCCESS, 1);
        final MockFlowFile fetched = fetch.getFlowFilesForRelationship(FetchFTP.REL_SUCCESS).getFirst();
        fetched.assertAttributeEquals("ftp.remote.filename", "/" + FILENAME);
        fetched.assertContentEquals(CONTENT);

        final TestRunner get = createRunner(GetFTP.class, implicit, connectionMode, clientContext);
        get.setProperty(FTPTransfer.REMOTE_PATH, "/");
        get.run();
        get.assertAllFlowFilesTransferred(GetFTP.REL_SUCCESS, 1);
        get.getFlowFilesForRelationship(GetFTP.REL_SUCCESS).getFirst().assertContentEquals(CONTENT);
    }

    @Test
    void testDefaultMode() {
        final TestRunner runner = TestRunners.newTestRunner(FetchFTP.class);
        assertEquals(FTPTransfer.FTPS_MODE_DISABLED, runner.getProcessContext().getProperty(FTPTransfer.FTPS_MODE).getValue());
    }

    @ParameterizedTest
    @EnumSource(value = Proxy.Type.class, names = {"HTTP", "SOCKS"})
    void testProxyValidation(final Proxy.Type type) throws InitializationException {
        final TestRunner runner = createRunner(FetchFTP.class, false, FTPTransfer.CONNECTION_MODE_PASSIVE, null);
        runner.setProperty(FetchFTP.REMOTE_FILENAME, "/" + FILENAME);
        final ProxyConfiguration proxy = configureProxy(runner, type, 8080);
        runner.assertValid();
        runner.setProperty(FTPTransfer.CONNECTION_MODE, FTPTransfer.CONNECTION_MODE_ACTIVE);
        runner.assertNotValid();
        runner.setProperty(FTPTransfer.CONNECTION_MODE, FTPTransfer.CONNECTION_MODE_PASSIVE);
        proxy.setProxyUserName(USERNAME);
        proxy.setProxyUserPassword(PASSWORD);
        runner.assertValid();
        runner.setProperty(FTPTransfer.CONNECTION_MODE, FTPTransfer.CONNECTION_MODE_ACTIVE);
        runner.assertNotValid();
        runner.setProperty(FTPTransfer.FTPS_MODE, FTPTransfer.FTPS_MODE_DISABLED);
        runner.assertValid();
    }

    @ParameterizedTest
    @CsvSource({"HTTP, false, false", "HTTP, true, false", "HTTP, true, true", "SOCKS, false, false", "SOCKS, true, false", "SOCKS, true, true"})
    void testPassiveTransferThroughProxy(final Proxy.Type type, final boolean authenticated, final boolean implicit) throws Exception {
        // Keep the explicit TLS upgrade separate from the first FTP command on the embedded proxy path.
        startServer(implicit, implicit ? serverContext.getDefaultSSLParameters().getProtocols() : new String[]{"TLSv1.2"});
        Files.writeString(directory.resolve(FILENAME), CONTENT);
        final TestRunner runner = createRunner(FetchFTP.class, implicit, FTPTransfer.CONNECTION_MODE_PASSIVE, clientContext);
        runner.setProperty(FetchFTP.REMOTE_FILENAME, "/" + FILENAME);
        runner.enqueue("");
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
             ServerSocket proxy = new ServerSocket(0, 2, InetAddress.getLoopbackAddress())) {
            proxy.setSoTimeout(10000);
            final ProxyConfiguration configuration = configureProxy(runner, type, proxy.getLocalPort());
            if (authenticated) {
                configuration.setProxyUserName("proxy-user");
                configuration.setProxyUserPassword("proxy-password");
            }
            final Future<?> transfer = executor.submit(() -> {
                try {
                    runner.run();
                } finally {
                    // Unblock accept if the control connection fails before the data connection opens.
                    proxy.close();
                }
                return null;
            });
            try (Socket control = proxy.accept(); Socket controlTarget = openTunnel(control, executor, configuration)) {
                assertEquals(port, controlTarget.getPort());
                try (Socket data = proxy.accept(); Socket dataTarget = openTunnel(data, executor, configuration)) {
                    assertNotEquals(port, dataTarget.getPort());
                    transfer.get(15, TimeUnit.SECONDS);
                }
            } catch (final SocketException e) {
                if (proxy.isClosed()) {
                    transfer.get(15, TimeUnit.SECONDS);
                    final var errors = runner.getLogger().getErrorMessages();
                    if (!errors.isEmpty()) {
                        final var error = errors.getFirst();
                        throw new AssertionError(error.getMsg(), error.getThrowable());
                    }
                }
                throw e;
            }
        }
        runner.assertAllFlowFilesTransferred(FetchFTP.REL_SUCCESS, 1);
        runner.getFlowFilesForRelationship(FetchFTP.REL_SUCCESS).getFirst().assertContentEquals(CONTENT);
    }

    private Socket openTunnel(final Socket client, final ExecutorService executor, final ProxyConfiguration configuration) throws IOException {
        client.setSoTimeout(10000);
        final int targetPort = configuration.getProxyType() == Proxy.Type.HTTP ? acceptHttpConnect(client, configuration) : acceptSocksConnect(client, configuration);
        final Socket target = new Socket("127.0.0.1", targetPort);
        executor.submit(() -> relay(client, target));
        executor.submit(() -> relay(target, client));
        return target;
    }

    private int acceptHttpConnect(final Socket client, final ProxyConfiguration configuration) throws IOException {
        final BufferedReader reader = new BufferedReader(new InputStreamReader(client.getInputStream(), StandardCharsets.US_ASCII));
        final String request = reader.readLine();
        assertTrue(request.startsWith("CONNECT "));
        final String destination = request.split(" ")[1];
        String authorization = null;
        String header = reader.readLine();
        while (header != null && !header.isEmpty()) {
            final String[] fields = header.split(":", 2);
            if ("Proxy-Authorization".equalsIgnoreCase(fields[0])) {
                authorization = fields[1].trim();
            }
            header = reader.readLine();
        }
        if (configuration.hasCredential()) {
            final String credentials = configuration.getProxyUserName() + ":" + configuration.getProxyUserPassword();
            assertEquals("Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.US_ASCII)), authorization);
        }
        client.getOutputStream().write("HTTP/1.1 200 Connection Established\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
        return Integer.parseInt(destination.substring(destination.lastIndexOf(':') + 1));
    }

    private int acceptSocksConnect(final Socket client, final ProxyConfiguration configuration) throws IOException {
        final DataInputStream input = new DataInputStream(client.getInputStream());
        final OutputStream output = client.getOutputStream();
        assertEquals(5, input.readUnsignedByte());
        input.skipNBytes(input.readUnsignedByte());
        if (configuration.hasCredential()) {
            output.write(new byte[]{5, 2});
            assertEquals(1, input.readUnsignedByte());
            assertEquals(configuration.getProxyUserName(), new String(input.readNBytes(input.readUnsignedByte()), StandardCharsets.US_ASCII));
            assertEquals(configuration.getProxyUserPassword(), new String(input.readNBytes(input.readUnsignedByte()), StandardCharsets.US_ASCII));
            output.write(new byte[]{1, 0});
        } else {
            output.write(new byte[]{5, 0});
        }
        assertEquals(5, input.readUnsignedByte());
        assertEquals(1, input.readUnsignedByte());
        assertEquals(0, input.readUnsignedByte());
        final int addressLength = switch (input.readUnsignedByte()) {
            case 1 -> 4;
            case 3 -> input.readUnsignedByte();
            case 4 -> 16;
            default -> throw new IOException("Unexpected SOCKS address type");
        };
        input.skipNBytes(addressLength);
        final int targetPort = input.readUnsignedShort();
        output.write(new byte[]{5, 0, 0, 1, 127, 0, 0, 1, 0, 0});
        return targetPort;
    }

    private Void relay(final Socket source, final Socket destination) throws IOException {
        source.getInputStream().transferTo(destination.getOutputStream());
        destination.shutdownOutput();
        return null;
    }

    private ProxyConfiguration configureProxy(final TestRunner runner, final Proxy.Type type, final int proxyPort) throws InitializationException {
        final ProxyConfiguration configuration = new ProxyConfiguration();
        configuration.setProxyType(type);
        configuration.setProxyServerHost(InetAddress.getLoopbackAddress().getHostAddress());
        configuration.setProxyServerPort(proxyPort);
        final ProxyConfigurationService proxy = mock(ProxyConfigurationService.class);
        when(proxy.getIdentifier()).thenReturn("proxy");
        when(proxy.getConfiguration()).thenReturn(configuration);
        runner.addControllerService("proxy", proxy);
        runner.enableControllerService(proxy);
        runner.setProperty(FTPTransfer.PROXY_CONFIGURATION_SERVICE, "proxy");
        return configuration;
    }

    @ParameterizedTest
    @ValueSource(strings = {"AUTH", "PBSZ", "PROT"})
    void testRejectedSecurityCommand(final String command) throws Exception {
        final CommandFactoryFactory commands = new CommandFactoryFactory();
        commands.setCommandMap(Map.of(command, new NotSupportedCommand(command + " rejected")));
        serverFactory.setCommandFactory(commands.createCommandFactory());
        startServer(false);
        assertFetchFailure("localhost", clientContext);
    }

    @Test
    void testDefaultTrustStoreRejectsUntrustedServer() throws Exception {
        startServer(false);
        assertFetchFailure("localhost", null);
    }

    @Test
    void testHostnameMismatch() throws Exception {
        startServer(false);
        assertFetchFailure("127.0.0.1", clientContext);
    }

    private void assertFetchFailure(final String host, final SSLContext context) throws Exception {
        Files.writeString(directory.resolve(FILENAME), CONTENT);
        final TestRunner runner = createRunner(FetchFTP.class, false, FTPTransfer.CONNECTION_MODE_PASSIVE, context);
        runner.setProperty(FetchFTP.HOSTNAME, host);
        runner.setProperty(FetchFTP.REMOTE_FILENAME, "/" + FILENAME);
        runner.enqueue("");
        runner.run();
        runner.assertAllFlowFilesTransferred(FetchFTP.REL_COMMS_FAILURE, 1);
    }

    private TestRunner createRunner(final Class<? extends Processor> type, final boolean implicit, final String mode, final SSLContext context) throws InitializationException {
        final TestRunner runner = TestRunners.newTestRunner(type);
        runner.setProperty(FTPTransfer.FTPS_MODE, implicit ? FTPTransfer.FTPS_MODE_IMPLICIT : FTPTransfer.FTPS_MODE_EXPLICIT);
        if (context != null) {
            final SSLContextProvider provider = mock(SSLContextProvider.class);
            when(provider.getIdentifier()).thenReturn("ssl");
            when(provider.createContext()).thenReturn(context);
            runner.addControllerService("ssl", provider);
            runner.enableControllerService(provider);
            runner.setProperty(FTPTransfer.SSL_CONTEXT_SERVICE, "ssl");
        }
        runner.setProperty(FTPTransfer.HOSTNAME, "localhost");
        runner.setProperty(FTPTransfer.PORT, Integer.toString(port));
        runner.setProperty(FTPTransfer.USERNAME, USERNAME);
        runner.setProperty(FTPTransfer.PASSWORD, PASSWORD);
        runner.setProperty(FTPTransfer.CONNECTION_MODE, mode);
        runner.setProperty(FTPTransfer.CONNECTION_TIMEOUT, "5 secs");
        runner.setProperty(FTPTransfer.DATA_TIMEOUT, "5 secs");
        return runner;
    }

    private void startServer(final boolean implicit) throws FtpException, IOException, GeneralSecurityException {
        startServer(implicit, serverContext.getDefaultSSLParameters().getProtocols());
    }

    private void startServer(final boolean implicit, final String[] protocols) throws FtpException, IOException, GeneralSecurityException {
        final Properties properties = new Properties();
        final String prefix = "ftpserver.user." + USERNAME + ".";
        properties.setProperty(prefix + "enableflag", "true");
        properties.setProperty(prefix + "userpassword", PASSWORD);
        properties.setProperty(prefix + "writepermission", "true");
        properties.setProperty(prefix + "homedirectory", directory.toString());
        final Path users = configurationDirectory.resolve("users.properties");
        try (final OutputStream output = Files.newOutputStream(users)) {
            properties.store(output, null);
        }
        final PropertiesUserManagerFactory usersFactory = new PropertiesUserManagerFactory();
        usersFactory.setUrl(users.toUri().toURL());
        usersFactory.setPasswordEncryptor(new ClearTextPasswordEncryptor());
        serverFactory.setUserManager(usersFactory.createUserManager());

        final SslConfiguration ssl = mock(SslConfiguration.class);
        when(ssl.getSSLContext()).thenReturn(serverContext);
        when(ssl.getSSLContext(anyString())).thenReturn(serverContext);
        when(ssl.getEnabledProtocol()).thenReturn(serverContext.getProtocol());
        when(ssl.getEnabledProtocols()).thenReturn(protocols);
        when(ssl.getEnabledCipherSuites()).thenReturn(serverContext.getDefaultSSLParameters().getCipherSuites());
        when(ssl.getClientAuth()).thenReturn(ClientAuth.WANT);
        when(ssl.getSocketFactory()).thenReturn(serverContext.getSocketFactory());

        final DataConnectionConfigurationFactory data = new DataConnectionConfigurationFactory();
        data.setSslConfiguration(ssl);
        data.setImplicitSsl(true);
        final ListenerFactory listener = new ListenerFactory();
        listener.setServerAddress("127.0.0.1");
        listener.setPort(0);
        listener.setSslConfiguration(ssl);
        listener.setImplicitSsl(implicit);
        listener.setDataConnectionConfiguration(data.createDataConnectionConfiguration());
        serverFactory.addListener("default", listener.createListener());
        server = serverFactory.createServer();
        server.start();
        port = serverFactory.getListeners().get("default").getPort();
    }
}
