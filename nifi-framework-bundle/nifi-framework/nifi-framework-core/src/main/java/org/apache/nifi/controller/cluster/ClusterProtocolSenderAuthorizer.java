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
package org.apache.nifi.controller.cluster;

import org.apache.nifi.cluster.coordination.ClusterCoordinator;
import org.apache.nifi.cluster.protocol.NodeIdentifier;
import org.apache.nifi.cluster.protocol.ProtocolException;
import org.apache.nifi.cluster.protocol.message.ProtocolMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashSet;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Authorizes the sender of cluster protocol messages that instruct a node to replace its flow, disconnect, or offload.
 * <p>
 * The cluster protocol listener accepts any client presenting a certificate issued by a trusted authority. Messages such
 * as reconnection requests carry a complete flow definition, so accepting them from arbitrary trusted clients allows
 * replacing the flow with running components. This authorizer requires that one of the DNS Subject Alternative Names of
 * the sender certificate matches the address of a cluster node: either the elected Cluster Coordinator, as published
 * through leader election, or a node known to the local Cluster Coordinator. Cluster nodes already need a Subject
 * Alternative Name matching their configured address, because cluster protocol clients verify the server hostname.
 */
public class ClusterProtocolSenderAuthorizer {
    private static final Logger logger = LoggerFactory.getLogger(ClusterProtocolSenderAuthorizer.class);

    private static final char WILDCARD = '*';

    private static final char PORT_SEPARATOR = ':';

    private final ClusterCoordinator clusterCoordinator;

    private final Supplier<Optional<String>> electedCoordinatorAddressSupplier;

    private final boolean clusterProtocolSecured;

    /**
     * Cluster Protocol Sender Authorizer
     *
     * @param clusterCoordinator Cluster Coordinator providing known cluster nodes
     * @param electedCoordinatorAddressSupplier Supplier of the elected Cluster Coordinator address in host:port format
     * @param clusterProtocolSecured Cluster protocol configured with TLS and client authentication
     */
    public ClusterProtocolSenderAuthorizer(
            final ClusterCoordinator clusterCoordinator,
            final Supplier<Optional<String>> electedCoordinatorAddressSupplier,
            final boolean clusterProtocolSecured
    ) {
        this.clusterCoordinator = Objects.requireNonNull(clusterCoordinator, "Cluster Coordinator required");
        this.electedCoordinatorAddressSupplier = Objects.requireNonNull(electedCoordinatorAddressSupplier, "Elected Coordinator Address Supplier required");
        this.clusterProtocolSecured = clusterProtocolSecured;
    }

    /**
     * Authorize sender of cluster protocol message based on peer certificate identities
     *
     * @param message Cluster protocol message received
     * @param peerIdentities DNS Subject Alternative Names from the sender certificate
     * @throws ProtocolException Thrown when the sender cannot be matched to a cluster node
     */
    public void authorize(final ProtocolMessage message, final Set<String> peerIdentities) throws ProtocolException {
        if (!clusterProtocolSecured) {
            // Without TLS the cluster protocol has no sender authentication
            return;
        }

        if (peerIdentities == null || peerIdentities.isEmpty()) {
            throw new ProtocolException("Cluster Protocol %s rejected: sender certificate does not contain DNS Subject Alternative Names".formatted(message.getType()));
        }

        final Set<String> nodeAddresses = getNodeAddresses();
        for (final String peerIdentity : peerIdentities) {
            final String normalizedPeerIdentity = peerIdentity.toLowerCase(Locale.ROOT);
            for (final String nodeAddress : nodeAddresses) {
                if (isMatched(normalizedPeerIdentity, nodeAddress)) {
                    logger.debug("Cluster Protocol {} sender [{}] authorized for Node Address [{}]", message.getType(), peerIdentity, nodeAddress);
                    return;
                }
            }
        }

        throw new ProtocolException("Cluster Protocol %s rejected: sender certificate identities %s do not match Cluster Node Addresses %s"
                .formatted(message.getType(), peerIdentities, nodeAddresses));
    }

    private Set<String> getNodeAddresses() {
        final Set<String> nodeAddresses = new HashSet<>();

        electedCoordinatorAddressSupplier.get()
                .map(String::trim)
                .map(ClusterProtocolSenderAuthorizer::getHost)
                .filter(host -> !host.isEmpty())
                .ifPresent(nodeAddresses::add);

        for (final NodeIdentifier nodeIdentifier : clusterCoordinator.getNodeIdentifiers()) {
            addAddress(nodeAddresses, nodeIdentifier.getSocketAddress());
            addAddress(nodeAddresses, nodeIdentifier.getApiAddress());
        }

        final Set<String> normalizedAddresses = new HashSet<>();
        for (final String nodeAddress : nodeAddresses) {
            normalizedAddresses.add(nodeAddress.toLowerCase(Locale.ROOT));
        }
        return normalizedAddresses;
    }

    private static void addAddress(final Set<String> nodeAddresses, final String address) {
        if (address != null && !address.isBlank()) {
            nodeAddresses.add(address.trim());
        }
    }

    private static String getHost(final String address) {
        final int portSeparatorIndex = address.lastIndexOf(PORT_SEPARATOR);
        return portSeparatorIndex < 0 ? address : address.substring(0, portSeparatorIndex);
    }

    private static boolean isMatched(final String peerIdentity, final String nodeAddress) {
        if (peerIdentity.equals(nodeAddress)) {
            return true;
        }

        // Wildcard Subject Alternative Names match a single leftmost label, as in TLS hostname verification
        if (peerIdentity.indexOf(WILDCARD) == 0 && peerIdentity.length() > 2 && peerIdentity.charAt(1) == '.') {
            final String domain = peerIdentity.substring(1);
            if (nodeAddress.endsWith(domain)) {
                final String label = nodeAddress.substring(0, nodeAddress.length() - domain.length());
                return !label.isEmpty() && label.indexOf('.') < 0;
            }
        }

        return false;
    }
}
