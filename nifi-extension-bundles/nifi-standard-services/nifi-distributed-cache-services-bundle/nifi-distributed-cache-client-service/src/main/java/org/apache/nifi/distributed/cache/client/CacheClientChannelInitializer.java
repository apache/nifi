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
package org.apache.nifi.distributed.cache.client;

import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.handler.timeout.WriteTimeoutHandler;
import org.apache.nifi.event.transport.netty.CloseContextIdleStateHandler;
import org.apache.nifi.remote.VersionNegotiator;
import org.apache.nifi.remote.VersionNegotiatorFactory;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;

/**
 * Bootstrap a new netty connection.  This performs the socket handshake used by the nifi distributed set /
 * distributed map client controller services.
 */
public class CacheClientChannelInitializer extends ChannelInitializer<Channel> {

    private static final String TLS_ENDPOINT_IDENTIFICATION_ALGORITHM = "HTTPS";

    private final String host;
    private final int port;
    private final SSLContext sslContext;
    private final VersionNegotiatorFactory versionNegotiatorFactory;
    private final Duration idleTimeout;
    private final Duration writeTimeout;

    /**
     * Cache Client Channel Initialize with optional properties for TLS
     *
     * @param host Hostname for remote connection
     * @param port Port for remote connection
     * @param sslContext SSLContext or null when TLS not configured
     * @param factory    creator of object used to broker the version of the distributed cache protocol with the service
     * @param idleTimeout Timeout for idle connections
     * @param writeTimeout Timeout for writing to channels
     */
    public CacheClientChannelInitializer(
            final String host,
            final int port,
            final SSLContext sslContext,
            final VersionNegotiatorFactory factory,
            final Duration idleTimeout,
            final Duration writeTimeout
    ) {
        this.host = host;
        this.port = port;
        this.sslContext = sslContext;
        this.versionNegotiatorFactory = factory;
        this.idleTimeout = idleTimeout;
        this.writeTimeout = writeTimeout;
    }

    @Override
    protected void initChannel(final Channel channel) {
        final ChannelPipeline channelPipeline = channel.pipeline();

        if (sslContext != null) {
            // Endpoint Identification requires creating the SSLEngine with host and port properties
            final SSLEngine sslEngine = sslContext.createSSLEngine(host, port);
            sslEngine.setUseClientMode(true);

            final SSLParameters sslParameters = sslContext.getDefaultSSLParameters();
            sslParameters.setEndpointIdentificationAlgorithm(TLS_ENDPOINT_IDENTIFICATION_ALGORITHM);
            sslEngine.setSSLParameters(sslParameters);

            final SslHandler sslHandler = new SslHandler(sslEngine);
            channelPipeline.addLast(sslHandler);
        }

        final VersionNegotiator versionNegotiator = versionNegotiatorFactory.create();
        channelPipeline.addFirst(new IdleStateHandler(idleTimeout.getSeconds(), idleTimeout.getSeconds(), idleTimeout.getSeconds(), TimeUnit.SECONDS));
        channelPipeline.addLast(new WriteTimeoutHandler(writeTimeout.toMillis(), TimeUnit.MILLISECONDS));
        channelPipeline.addLast(new CacheClientHandshakeHandler(channel, versionNegotiator, writeTimeout.toMillis()));
        channelPipeline.addLast(new CacheClientRequestHandler(writeTimeout.toMillis()));
        channelPipeline.addLast(new CloseContextIdleStateHandler());
    }
}
