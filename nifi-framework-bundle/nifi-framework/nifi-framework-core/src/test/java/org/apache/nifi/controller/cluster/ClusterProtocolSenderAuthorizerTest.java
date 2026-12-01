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
import org.apache.nifi.cluster.protocol.message.ReconnectionRequestMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Collections;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ClusterProtocolSenderAuthorizerTest {
    private static final String COORDINATOR_HOST = "nifi-0.nifi.example.com";

    private static final String COORDINATOR_ADDRESS = COORDINATOR_HOST + ":11443";

    private static final String NODE_HOST = "nifi-1.nifi.example.com";

    private static final String OTHER_HOST = "attacker.example.com";

    private final ReconnectionRequestMessage message = new ReconnectionRequestMessage();

    @Mock
    private ClusterCoordinator clusterCoordinator;

    @Test
    void testAuthorizeUnsecuredAllowed() {
        final ClusterProtocolSenderAuthorizer authorizer = new ClusterProtocolSenderAuthorizer(clusterCoordinator, Optional::empty, false);

        assertDoesNotThrow(() -> authorizer.authorize(message, Collections.emptySet()));
    }

    @Test
    void testAuthorizeElectedCoordinator() {
        final ClusterProtocolSenderAuthorizer authorizer = getSecuredAuthorizer(Set.of());

        assertDoesNotThrow(() -> authorizer.authorize(message, Set.of(COORDINATOR_HOST)));
    }

    @Test
    void testAuthorizeElectedCoordinatorCaseInsensitive() {
        final ClusterProtocolSenderAuthorizer authorizer = getSecuredAuthorizer(Set.of());

        assertDoesNotThrow(() -> authorizer.authorize(message, Set.of(COORDINATOR_HOST.toUpperCase())));
    }

    @Test
    void testAuthorizeKnownNode() {
        final ClusterProtocolSenderAuthorizer authorizer = getSecuredAuthorizer(Set.of(createNodeIdentifier(NODE_HOST)));

        assertDoesNotThrow(() -> authorizer.authorize(message, Set.of(OTHER_HOST, NODE_HOST)));
    }

    @Test
    void testAuthorizeWildcard() {
        final ClusterProtocolSenderAuthorizer authorizer = getSecuredAuthorizer(Set.of());

        assertDoesNotThrow(() -> authorizer.authorize(message, Set.of("*.nifi.example.com")));
    }

    @Test
    void testAuthorizeWildcardNotMatchedAcrossLabels() {
        final ClusterProtocolSenderAuthorizer authorizer = getSecuredAuthorizer(Set.of());

        final ProtocolException exception = assertThrows(ProtocolException.class, () -> authorizer.authorize(message, Set.of("*.example.com")));
        assertTrue(exception.getMessage().contains("do not match"));
    }

    @Test
    void testAuthorizeUnknownSenderRejected() {
        final ClusterProtocolSenderAuthorizer authorizer = getSecuredAuthorizer(Set.of(createNodeIdentifier(NODE_HOST)));

        final ProtocolException exception = assertThrows(ProtocolException.class, () -> authorizer.authorize(message, Set.of(OTHER_HOST)));
        assertTrue(exception.getMessage().contains("do not match"));
    }

    @Test
    void testAuthorizeSecuredWithoutIdentitiesRejected() {
        final ClusterProtocolSenderAuthorizer authorizer = getSecuredAuthorizer(Set.of(createNodeIdentifier(NODE_HOST)));

        final ProtocolException exception = assertThrows(ProtocolException.class, () -> authorizer.authorize(message, Collections.emptySet()));
        assertTrue(exception.getMessage().contains("does not contain DNS Subject Alternative Names"));
    }

    @Test
    void testAuthorizeNoCoordinatorElectedRejected() {
        when(clusterCoordinator.getNodeIdentifiers()).thenReturn(Set.of());
        final ClusterProtocolSenderAuthorizer authorizer = new ClusterProtocolSenderAuthorizer(clusterCoordinator, Optional::empty, true);

        assertThrows(ProtocolException.class, () -> authorizer.authorize(message, Set.of(COORDINATOR_HOST)));
    }

    private ClusterProtocolSenderAuthorizer getSecuredAuthorizer(final Set<NodeIdentifier> nodeIdentifiers) {
        lenient().when(clusterCoordinator.getNodeIdentifiers()).thenReturn(nodeIdentifiers);
        return new ClusterProtocolSenderAuthorizer(clusterCoordinator, () -> Optional.of(COORDINATOR_ADDRESS), true);
    }

    private NodeIdentifier createNodeIdentifier(final String host) {
        return new NodeIdentifier("node-id", host, 8443, host, 11443, host, 6342, host, 10443, 10443, true);
    }
}
