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

import org.apache.commons.net.ftp.FTPSClient;

import java.io.IOException;
import java.net.Socket;
import javax.net.SocketFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

/**
 * Uses the configured proxy for both the control connection and passive FTPS data connections.
 */
final class ProxiedFTPSClient extends FTPSClient {
    private final SocketFactory proxySocketFactory;
    private final SSLSocketFactory tlsSocketFactory;

    ProxiedFTPSClient(final boolean implicit, final SSLContext sslContext, final SocketFactory proxySocketFactory) {
        super(implicit, sslContext);
        this.proxySocketFactory = proxySocketFactory;
        tlsSocketFactory = sslContext.getSocketFactory();
        setSocketFactory(proxySocketFactory);
    }

    @Override
    public void execPROT(final String protection) throws IOException {
        super.execPROT(protection);
        // PROT P replaces the socket factory. Establish the proxy tunnel before layering TLS over it.
        setSocketFactory(proxySocketFactory);
    }

    @Override
    protected Socket _openDataConnection_(final String command, final String argument) throws IOException {
        if (getDataConnectionMode() != PASSIVE_LOCAL_DATA_CONNECTION_MODE) {
            throw new IOException("Proxied FTPS requires passive mode");
        }

        final Socket tunnel = super._openDataConnection_(command, argument);
        if (tunnel == null) {
            return null;
        }

        try {
            // Verify the FTP server hostname used for the control connection, not the passive IP address.
            final SSLSocket socket = (SSLSocket) tlsSocketFactory.createSocket(tunnel, _hostname_, getPassivePort(), true);
            final SSLParameters parameters = socket.getSSLParameters();
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            socket.setSSLParameters(parameters);
            socket.startHandshake();
            return socket;
        } catch (final IOException | RuntimeException e) {
            try {
                tunnel.close();
            } catch (final IOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
    }
}
