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
package org.apache.nifi.remote.client.socket;

import org.apache.nifi.remote.PeerDescription;
import org.apache.nifi.remote.SiteToSiteDestination;
import org.apache.nifi.remote.client.PeerPersistence;
import org.apache.nifi.remote.client.SiteInfoProvider;
import org.apache.nifi.remote.protocol.CommunicationsSession;
import org.apache.nifi.security.cert.builder.StandardCertificateBuilder;
import org.apache.nifi.security.ssl.EphemeralKeyStoreBuilder;
import org.apache.nifi.security.ssl.StandardSslContextBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.NoSuchAlgorithmException;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.security.auth.x500.X500Principal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class EndpointConnectionPoolTest {

    private static final char[] EMPTY_PASSWORD = new char[]{};

    private static final Duration CERTIFICATE_VALIDITY = Duration.ofHours(1);

    private static final int TIMEOUT_MILLISECONDS = 5000;

    private static final String LOCALHOST = "localhost";

    private static final String NON_MATCHING_HOST = "nifi.apache.org";

    private static final String KEY_ALGORITHM = "RSA";

    private static final String SUBJECT_FORMAT = "CN=%s";

    private static final URI CLUSTER_URL = URI.create("https://localhost:8443");

    private static KeyPair keyPair;

    private ExecutorService executorService;

    private EndpointConnectionPool pool;

    @BeforeAll
    static void setKeyPair() throws NoSuchAlgorithmException {
        final KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance(KEY_ALGORITHM);
        keyPair = keyPairGenerator.generateKeyPair();
    }

    @BeforeEach
    void setExecutorService() {
        executorService = Executors.newSingleThreadExecutor();
    }

    @AfterEach
    void shutdown() {
        executorService.shutdownNow();
        if (pool != null) {
            pool.shutdown();
        }
    }

    @Test
    void testFetchRemotePeerStatusesVerifiesMatchingHostname() throws Exception {
        final X509Certificate certificate = buildCertificate(LOCALHOST);
        setPool(certificate);

        try (ServerSocket serverSocket = createServerSocket(certificate)) {
            final Future<byte[]> receivedMagicBytes = acceptAndReadMagicBytes(serverSocket);
            final PeerDescription peerDescription = new PeerDescription(LOCALHOST, serverSocket.getLocalPort(), true);

            // Server does not implement the Site-to-Site protocol so the exchange fails after the TLS handshake completes
            assertThrows(IOException.class, () -> pool.fetchRemotePeerStatuses(peerDescription));

            assertArrayEquals(CommunicationsSession.MAGIC_BYTES, receivedMagicBytes.get(TIMEOUT_MILLISECONDS, TimeUnit.MILLISECONDS));
        }
    }

    @Test
    void testFetchRemotePeerStatusesRejectsMismatchedHostname() throws Exception {
        final X509Certificate certificate = buildCertificate(NON_MATCHING_HOST);
        setPool(certificate);

        try (ServerSocket serverSocket = createServerSocket(certificate)) {
            final Future<byte[]> receivedMagicBytes = acceptAndReadMagicBytes(serverSocket);
            final PeerDescription peerDescription = new PeerDescription(LOCALHOST, serverSocket.getLocalPort(), true);

            assertThrows(SSLHandshakeException.class, () -> pool.fetchRemotePeerStatuses(peerDescription));
            receivedMagicBytes.cancel(true);
        }
    }

    private void setPool(final X509Certificate serverCertificate) throws IOException {
        final SiteInfoProvider siteInfoProvider = mock(SiteInfoProvider.class);
        when(siteInfoProvider.getActiveClusterUrl()).thenReturn(CLUSTER_URL);
        when(siteInfoProvider.isSecure()).thenReturn(true);

        final SiteToSiteDestination destination = mock(SiteToSiteDestination.class);
        final PeerPersistence peerPersistence = mock(PeerPersistence.class);
        final SSLContext clientSslContext = buildClientSslContext(serverCertificate);

        pool = new EndpointConnectionPool(destination, TIMEOUT_MILLISECONDS, TIMEOUT_MILLISECONDS, clientSslContext, null, peerPersistence, siteInfoProvider, null);
    }

    private Future<byte[]> acceptAndReadMagicBytes(final ServerSocket serverSocket) {
        return executorService.submit(() -> {
            try (Socket accepted = serverSocket.accept()) {
                // Reading initiates the TLS handshake on the server socket
                return accepted.getInputStream().readNBytes(CommunicationsSession.MAGIC_BYTES.length);
            }
        });
    }

    private ServerSocket createServerSocket(final X509Certificate certificate) throws IOException {
        final KeyStore keyStore = new EphemeralKeyStoreBuilder()
                .addPrivateKeyEntry(new KeyStore.PrivateKeyEntry(keyPair.getPrivate(), new Certificate[]{certificate}))
                .build();
        final SSLContext serverSslContext = new StandardSslContextBuilder()
                .keyStore(keyStore)
                .keyPassword(EMPTY_PASSWORD)
                .build();

        final ServerSocket serverSocket = serverSslContext.getServerSocketFactory().createServerSocket(0);
        serverSocket.setSoTimeout(TIMEOUT_MILLISECONDS);
        return serverSocket;
    }

    private SSLContext buildClientSslContext(final X509Certificate certificate) {
        final KeyStore trustStore = new EphemeralKeyStoreBuilder()
                .addCertificate(certificate)
                .build();
        return new StandardSslContextBuilder()
                .trustStore(trustStore)
                .build();
    }

    private X509Certificate buildCertificate(final String commonName) {
        final X500Principal subject = new X500Principal(SUBJECT_FORMAT.formatted(commonName));
        return new StandardCertificateBuilder(keyPair, subject, CERTIFICATE_VALIDITY).build();
    }
}
