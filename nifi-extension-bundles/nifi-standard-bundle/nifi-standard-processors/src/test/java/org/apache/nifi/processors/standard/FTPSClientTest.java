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
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import javax.net.ssl.SSLContext;
import javax.security.auth.x500.X500Principal;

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
    private int port;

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
    void testUntrustedServer() throws Exception {
        startServer(false);
        assertFetchFailure("localhost", SSLContext.getDefault());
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
        final SSLContextProvider provider = mock(SSLContextProvider.class);
        when(provider.getIdentifier()).thenReturn("ssl");
        when(provider.createContext()).thenReturn(context);
        runner.addControllerService("ssl", provider);
        runner.enableControllerService(provider);
        runner.setProperty(FTPTransfer.SSL_CONTEXT_SERVICE, "ssl");
        if (implicit) {
            runner.setProperty(FTPTransfer.FTPS_MODE, FTPTransfer.FTPS_MODE_IMPLICIT);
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
        when(ssl.getEnabledProtocols()).thenReturn(serverContext.getDefaultSSLParameters().getProtocols());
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
