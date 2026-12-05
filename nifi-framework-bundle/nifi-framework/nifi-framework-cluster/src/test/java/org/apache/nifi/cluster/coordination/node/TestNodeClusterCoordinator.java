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
package org.apache.nifi.cluster.coordination.node;

import org.apache.nifi.cluster.coordination.ClusterTopologyEventListener;
import org.apache.nifi.cluster.coordination.flow.FlowElection;
import org.apache.nifi.cluster.coordination.heartbeat.NodeHeartbeat;
import org.apache.nifi.cluster.manager.exception.IllegalNodeDisconnectionException;
import org.apache.nifi.cluster.protocol.ConnectionRequest;
import org.apache.nifi.cluster.protocol.ConnectionResponse;
import org.apache.nifi.cluster.protocol.DataFlow;
import org.apache.nifi.cluster.protocol.NodeIdentifier;
import org.apache.nifi.cluster.protocol.ProtocolException;
import org.apache.nifi.cluster.protocol.StandardDataFlow;
import org.apache.nifi.cluster.protocol.impl.ClusterCoordinationProtocolSenderListener;
import org.apache.nifi.cluster.protocol.message.ConnectionRequestMessage;
import org.apache.nifi.cluster.protocol.message.ConnectionResponseMessage;
import org.apache.nifi.cluster.protocol.message.NodeStatusChangeMessage;
import org.apache.nifi.cluster.protocol.message.ProtocolMessage;
import org.apache.nifi.cluster.protocol.message.ReconnectionRequestMessage;
import org.apache.nifi.components.state.Scope;
import org.apache.nifi.components.state.StateManager;
import org.apache.nifi.components.state.StateManagerProvider;
import org.apache.nifi.events.EventReporter;
import org.apache.nifi.services.FlowService;
import org.apache.nifi.state.MockStateMap;
import org.apache.nifi.util.NiFiProperties;
import org.apache.nifi.web.revision.RevisionManager;
import org.apache.nifi.web.revision.RevisionSnapshot;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TestNodeClusterCoordinator {

    private NodeClusterCoordinator coordinator;
    private ClusterCoordinationProtocolSenderListener senderListener;
    private List<NodeConnectionStatus> nodeStatuses;
    private StateManagerProvider stateManagerProvider;
    private RevisionManager revisionManager;
    private final RevisionSnapshot emptyRevisionSnapshot = new RevisionSnapshot(Collections.emptyList(), 0L);

    private NiFiProperties createProperties() {
        return NiFiProperties.createBasicNiFiProperties(null, Map.of());
    }

    @BeforeEach
    public void setup() throws IOException {
        System.setProperty(NiFiProperties.PROPERTIES_FILE_PATH, "src/test/resources/conf/nifi.properties");

        senderListener = mock(ClusterCoordinationProtocolSenderListener.class);
        nodeStatuses = Collections.synchronizedList(new ArrayList<>());
        stateManagerProvider = mock(StateManagerProvider.class);

        final StateManager stateManager = mock(StateManager.class);
        when(stateManager.getState(any(Scope.class))).thenReturn(new MockStateMap(Collections.emptyMap(), 1));
        when(stateManagerProvider.getStateManager(anyString())).thenReturn(stateManager);

        final EventReporter eventReporter = mock(EventReporter.class);
        revisionManager = mock(RevisionManager.class);
        when(revisionManager.getAllRevisions()).thenReturn(emptyRevisionSnapshot);

        coordinator = new NodeClusterCoordinator(senderListener, eventReporter, null, new FirstVoteWinsFlowElection(), null, revisionManager, createProperties(), null, stateManagerProvider) {
            @Override
            void notifyOthersOfNodeStatusChange(NodeConnectionStatus updatedStatus, boolean notifyAllNodes, boolean waitForCoordinator) {
                nodeStatuses.add(updatedStatus);
            }
        };

        final FlowService flowService = mock(FlowService.class);
        final StandardDataFlow dataFlow = new StandardDataFlow(new byte[50], new byte[50], new byte[50], new HashSet<>());
        when(flowService.createDataFlow()).thenReturn(dataFlow);
        coordinator.setFlowService(flowService);
    }

    @Test
    public void testConnectionResponseIndicatesAllNodes() {
        // Add a disconnected node
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(1), DisconnectionCode.LACK_OF_HEARTBEAT));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(2), NodeConnectionState.DISCONNECTING));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(3), NodeConnectionState.CONNECTING));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(4), NodeConnectionState.CONNECTED));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(5), NodeConnectionState.CONNECTED));

        // Create a connection request message and send to the coordinator
        final NodeIdentifier requestedNodeId = createNodeId(6);
        final ProtocolMessage protocolResponse = requestConnection(requestedNodeId, coordinator);
        assertNotNull(protocolResponse);
        assertInstanceOf(ConnectionResponseMessage.class, protocolResponse);

        final ConnectionResponse response = ((ConnectionResponseMessage) protocolResponse).getConnectionResponse();
        assertNotNull(response);

        assertEquals(requestedNodeId, response.getNodeIdentifier());
        assertNull(response.getRejectionReason());

        final List<NodeConnectionStatus> statuses = response.getNodeConnectionStatuses();
        assertNotNull(statuses);
        assertEquals(6, statuses.size());
        final Map<NodeIdentifier, NodeConnectionStatus> statusMap = statuses.stream().collect(
                Collectors.toMap(status -> status.getNodeIdentifier(), status -> status));

        assertEquals(DisconnectionCode.LACK_OF_HEARTBEAT, statusMap.get(createNodeId(1)).getDisconnectCode());
        assertEquals(NodeConnectionState.DISCONNECTING, statusMap.get(createNodeId(2)).getState());
        assertEquals(NodeConnectionState.CONNECTING, statusMap.get(createNodeId(3)).getState());
        assertEquals(NodeConnectionState.CONNECTED, statusMap.get(createNodeId(4)).getState());
        assertEquals(NodeConnectionState.CONNECTED, statusMap.get(createNodeId(5)).getState());
        assertEquals(NodeConnectionState.CONNECTING, statusMap.get(createNodeId(6)).getState());

        assertEquals(Set.of(requestedNodeId), coordinator.getElectedFlowNodeIdentifiers());
    }

    @Test
    public void testTryAgainIfNoFlowServiceSet() throws IOException {
        final ClusterCoordinationProtocolSenderListener senderListener = mock(ClusterCoordinationProtocolSenderListener.class);
        final EventReporter eventReporter = mock(EventReporter.class);
        final RevisionManager revisionManager = mock(RevisionManager.class);
        when(revisionManager.getAllRevisions()).thenReturn(emptyRevisionSnapshot);

        final NodeClusterCoordinator coordinator = new NodeClusterCoordinator(senderListener, eventReporter, null, new FirstVoteWinsFlowElection(),
                null, revisionManager, createProperties(), null, stateManagerProvider) {
            @Override
            void notifyOthersOfNodeStatusChange(NodeConnectionStatus updatedStatus, boolean notifyAllNodes, boolean waitForCoordinator) {
            }
        };

        final NodeIdentifier requestedNodeId = createNodeId(6);
        final ConnectionRequest request = new ConnectionRequest(requestedNodeId, new StandardDataFlow(new byte[0], new byte[0], new byte[0], new HashSet<>()));
        final ConnectionRequestMessage requestMsg = new ConnectionRequestMessage();
        requestMsg.setConnectionRequest(request);

        coordinator.setConnected(true);

        final ProtocolMessage protocolResponse = coordinator.handle(requestMsg, Collections.emptySet());
        assertNotNull(protocolResponse);
        assertInstanceOf(ConnectionResponseMessage.class, protocolResponse);

        final ConnectionResponse response = ((ConnectionResponseMessage) protocolResponse).getConnectionResponse();
        assertNotNull(response);
        assertEquals(5, response.getTryLaterSeconds());
    }

    @Test
    @Timeout(value = 5)
    public void testUnknownNodeAskedToConnectOnAttemptedConnectionComplete() throws IOException, InterruptedException {
        final ClusterCoordinationProtocolSenderListener senderListener = mock(ClusterCoordinationProtocolSenderListener.class);
        final AtomicReference<ReconnectionRequestMessage> requestRef = new AtomicReference<>();

        when(senderListener.requestReconnection(any(ReconnectionRequestMessage.class))).thenAnswer(invocation -> {
            final ReconnectionRequestMessage msg = invocation.getArgument(0);
            requestRef.set(msg);
            return null;
        });

        final EventReporter eventReporter = mock(EventReporter.class);
        final RevisionManager revisionManager = mock(RevisionManager.class);
        when(revisionManager.getAllRevisions()).thenReturn(emptyRevisionSnapshot);

        final NodeClusterCoordinator coordinator = new NodeClusterCoordinator(senderListener, eventReporter, null, new FirstVoteWinsFlowElection(),
                null, revisionManager, createProperties(), null, stateManagerProvider) {
            @Override
            void notifyOthersOfNodeStatusChange(NodeConnectionStatus updatedStatus, boolean notifyAllNodes, boolean waitForCoordinator) {
            }
        };

        final FlowService flowService = mock(FlowService.class);
        final StandardDataFlow dataFlow = new StandardDataFlow(new byte[50], new byte[50], new byte[50], new HashSet<>());
        when(flowService.createDataFlowFromController()).thenReturn(dataFlow);
        coordinator.setFlowService(flowService);
        coordinator.setConnected(true);

        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.finishNodeConnection(nodeId);

        while (requestRef.get() == null) {
            Thread.sleep(10L);
        }

        final ReconnectionRequestMessage msg = requestRef.get();
        assertEquals(nodeId, msg.getNodeId());

        final StandardDataFlow df = msg.getDataFlow();
        assertNotNull(df);
        assertArrayEquals(dataFlow.getFlow(), df.getFlow());
        assertArrayEquals(dataFlow.getSnippets(), df.getSnippets());
    }

    @Test
    @Timeout(value = 5)
    public void testFinishNodeConnectionResultsInConnectedState() throws InterruptedException {
        final NodeIdentifier nodeId = createNodeId(1);

        // Create a connection request message and send to the coordinator
        requestConnection(createNodeId(1), coordinator);

        while (nodeStatuses.isEmpty()) {
            Thread.sleep(20L);
        }
        assertEquals(NodeConnectionState.CONNECTING, nodeStatuses.get(0).getState());
        nodeStatuses.clear();

        // Finish connecting. This should notify all that the status is now 'CONNECTED'
        coordinator.finishNodeConnection(nodeId);

        while (nodeStatuses.isEmpty()) {
            Thread.sleep(20L);
        }
        assertEquals(NodeConnectionState.CONNECTED, nodeStatuses.get(0).getState());
        assertEquals(NodeConnectionState.CONNECTED, coordinator.getConnectionStatus(nodeId).getState());
    }

    @Test
    @Timeout(value = 5)
    public void testStatusChangesReplicated() throws InterruptedException {
        final RevisionManager revisionManager = mock(RevisionManager.class);
        when(revisionManager.getAllRevisions()).thenReturn(emptyRevisionSnapshot);

        // Create a connection request message and send to the coordinator
        final NodeIdentifier requestedNodeId = createNodeId(1);
        requestConnection(requestedNodeId, coordinator);

        // The above connection request should trigger a 'CONNECTING' state transition to be replicated
        while (nodeStatuses.isEmpty()) {
            Thread.sleep(20L);
        }
        final NodeConnectionStatus connectingStatus = nodeStatuses.get(0);
        assertEquals(NodeConnectionState.CONNECTING, connectingStatus.getState());
        assertEquals(requestedNodeId, connectingStatus.getNodeIdentifier());

        // set node status to connected
        coordinator.finishNodeConnection(requestedNodeId);

        // the above method will result in the node identifier becoming 'CONNECTED'. Wait for this to happen and clear the map
        while (nodeStatuses.isEmpty()) {
            Thread.sleep(20L);
        }
        nodeStatuses.clear();

        coordinator.disconnectionRequestedByNode(requestedNodeId, DisconnectionCode.NODE_SHUTDOWN, "Unit Test");

        while (nodeStatuses.isEmpty()) {
            Thread.sleep(20L);
        }

        assertEquals(1, nodeStatuses.size());
        final NodeConnectionStatus statusChange = nodeStatuses.get(0);
        assertNotNull(statusChange);
        assertEquals(createNodeId(1), statusChange.getNodeIdentifier());
        assertEquals(DisconnectionCode.NODE_SHUTDOWN, statusChange.getDisconnectCode());
        assertEquals("Unit Test", statusChange.getReason());
    }

    @Test
    public void testGetConnectionStates() {
        // Add a disconnected node
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(1), DisconnectionCode.LACK_OF_HEARTBEAT));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(2), NodeConnectionState.DISCONNECTING));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(3), NodeConnectionState.CONNECTING));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(4), NodeConnectionState.CONNECTED));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(5), NodeConnectionState.CONNECTED));

        final Map<NodeConnectionState, List<NodeIdentifier>> stateMap = coordinator.getConnectionStates();
        assertEquals(4, stateMap.size());

        final List<NodeIdentifier> connectedIds = stateMap.get(NodeConnectionState.CONNECTED);
        assertEquals(2, connectedIds.size());
        assertTrue(connectedIds.contains(createNodeId(4)));
        assertTrue(connectedIds.contains(createNodeId(5)));

        final List<NodeIdentifier> connectingIds = stateMap.get(NodeConnectionState.CONNECTING);
        assertEquals(1, connectingIds.size());
        assertTrue(connectingIds.contains(createNodeId(3)));

        final List<NodeIdentifier> disconnectingIds = stateMap.get(NodeConnectionState.DISCONNECTING);
        assertEquals(1, disconnectingIds.size());
        assertTrue(disconnectingIds.contains(createNodeId(2)));

        final List<NodeIdentifier> disconnectedIds = stateMap.get(NodeConnectionState.DISCONNECTED);
        assertEquals(1, disconnectedIds.size());
        assertTrue(disconnectedIds.contains(createNodeId(1)));
    }

    @Test
    public void testGetNodeIdentifiers() {
        // Add a disconnected node
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(1), DisconnectionCode.LACK_OF_HEARTBEAT));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(2), NodeConnectionState.DISCONNECTING));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(3), NodeConnectionState.CONNECTING));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(4), NodeConnectionState.CONNECTED));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(5), NodeConnectionState.CONNECTED));

        final Set<NodeIdentifier> connectedIds = coordinator.getNodeIdentifiers(NodeConnectionState.CONNECTED);
        assertEquals(2, connectedIds.size());
        assertTrue(connectedIds.contains(createNodeId(4)));
        assertTrue(connectedIds.contains(createNodeId(5)));

        final Set<NodeIdentifier> connectingIds = coordinator.getNodeIdentifiers(NodeConnectionState.CONNECTING);
        assertEquals(1, connectingIds.size());
        assertTrue(connectingIds.contains(createNodeId(3)));

        final Set<NodeIdentifier> disconnectingIds = coordinator.getNodeIdentifiers(NodeConnectionState.DISCONNECTING);
        assertEquals(1, disconnectingIds.size());
        assertTrue(disconnectingIds.contains(createNodeId(2)));

        final Set<NodeIdentifier> disconnectedIds = coordinator.getNodeIdentifiers(NodeConnectionState.DISCONNECTED);
        assertEquals(1, disconnectedIds.size());
        assertTrue(disconnectedIds.contains(createNodeId(1)));
    }

    @Test
    @Timeout(value = 5)
    public void testRequestNodeDisconnect() throws InterruptedException {
        // Add a connected node
        final NodeIdentifier nodeId1 = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId1, NodeConnectionState.CONNECTED));
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(2), NodeConnectionState.CONNECTED));

        // wait for the status change message and clear it
        while (nodeStatuses.isEmpty()) {
            Thread.sleep(10L);
        }
        nodeStatuses.clear();

        coordinator.requestNodeDisconnect(nodeId1, DisconnectionCode.USER_DISCONNECTED, "Unit Test");
        assertEquals(NodeConnectionState.DISCONNECTED, coordinator.getConnectionStatus(nodeId1).getState());

        while (nodeStatuses.isEmpty()) {
            Thread.sleep(10L);
        }
        final NodeConnectionStatus status = nodeStatuses.get(0);
        assertEquals(nodeId1, status.getNodeIdentifier());
        assertEquals(NodeConnectionState.DISCONNECTED, status.getState());
    }

    @Test
    @Timeout(value = 5)
    public void testCannotDisconnectLastNode() throws InterruptedException {
        // Add a connected node
        final NodeIdentifier nodeId1 = createNodeId(1);
        final NodeIdentifier nodeId2 = createNodeId(2);
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId1, NodeConnectionState.CONNECTED));
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId2, NodeConnectionState.CONNECTED));

        // wait for the status change message and clear it
        while (nodeStatuses.isEmpty()) {
            Thread.sleep(10L);
        }
        nodeStatuses.clear();

        coordinator.requestNodeDisconnect(nodeId2, DisconnectionCode.USER_DISCONNECTED, "Unit Test");

        assertThrows(IllegalNodeDisconnectionException.class, () -> {
            coordinator.requestNodeDisconnect(nodeId1, DisconnectionCode.USER_DISCONNECTED, "Unit Test");
        });

        // Should still be able to request that node 2 disconnect, since it's not the node that is connected
        coordinator.requestNodeDisconnect(nodeId2, DisconnectionCode.USER_DISCONNECTED, "Unit Test");
    }

    @Test
    public void testRepeatedDisconnectRequestKeepsUpdateIdentifierOfDisconnectedNode() {
        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(2), NodeConnectionState.CONNECTED));
        coordinator.requestNodeDisconnect(nodeId, DisconnectionCode.USER_DISCONNECTED, "Unit Test");

        final NodeConnectionStatus disconnectedStatus = coordinator.getConnectionStatus(nodeId);
        assertEquals(NodeConnectionState.DISCONNECTED, disconnectedStatus.getState());

        // This is what happens when a heartbeat that was sent before the node disconnected is received
        coordinator.requestNodeDisconnect(nodeId, DisconnectionCode.USER_DISCONNECTED, "Unit Test");

        final NodeConnectionStatus statusAfterRepeatedRequest = coordinator.getConnectionStatus(nodeId);
        assertEquals(NodeConnectionState.DISCONNECTED, statusAfterRepeatedRequest.getState());
        assertEquals(disconnectedStatus.getUpdateIdentifier(), statusAfterRepeatedRequest.getUpdateIdentifier(),
            "Repeating a disconnect request must not create a newer status that other nodes do not know about");
    }

    @Test
    public void testDisconnectRequestWithDifferentCodeReplacesDisconnectedStatus() {
        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(2), NodeConnectionState.CONNECTED));
        coordinator.requestNodeDisconnect(nodeId, DisconnectionCode.USER_DISCONNECTED, "Unit Test");
        final long firstUpdateId = coordinator.getConnectionStatus(nodeId).getUpdateIdentifier();

        coordinator.requestNodeDisconnect(nodeId, DisconnectionCode.LACK_OF_HEARTBEAT, "No heartbeat");

        final NodeConnectionStatus status = coordinator.getConnectionStatus(nodeId);
        assertEquals(DisconnectionCode.LACK_OF_HEARTBEAT, status.getDisconnectCode());
        assertTrue(status.getUpdateIdentifier() > firstUpdateId);
    }

    @Test
    public void testOffloadRequestAfterRepeatedDisconnectRequestIsAppliedByDisconnectedNode() {
        // The disconnected node (and former Cluster Coordinator) receives a late heartbeat from itself and repeats the disconnect request.
        // The new Cluster Coordinator, which only knows the first Disconnected status, then requests the offload with an update identifier
        // that is not newer than that status. The disconnected node must still apply it.
        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(createNodeId(2), NodeConnectionState.CONNECTED));
        coordinator.requestNodeDisconnect(nodeId, DisconnectionCode.USER_DISCONNECTED, "Unit Test");
        final long knownUpdateId = coordinator.getConnectionStatus(nodeId).getUpdateIdentifier();
        coordinator.requestNodeDisconnect(nodeId, DisconnectionCode.USER_DISCONNECTED, "Unit Test");

        final NodeConnectionStatus offloadingStatus = new NodeConnectionStatus(knownUpdateId, nodeId, NodeConnectionState.OFFLOADING,
            OffloadCode.OFFLOADED, null, "Unit Test", null);
        final NodeStatusChangeMessage message = new NodeStatusChangeMessage();
        message.setNodeId(nodeId);
        message.setNodeConnectionStatus(offloadingStatus);
        coordinator.handle(message, Collections.emptySet());

        assertEquals(NodeConnectionState.OFFLOADING, coordinator.getConnectionStatus(nodeId).getState());
    }

    @Test
    public void testLocallyCreatedStatusIsNewerThanReceivedStatus() {
        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId, DisconnectionCode.USER_DISCONNECTED));

        final long receivedUpdateId = 1_000_000L;
        final NodeConnectionStatus receivedStatus = new NodeConnectionStatus(receivedUpdateId, nodeId, NodeConnectionState.DISCONNECTED,
            null, DisconnectionCode.USER_DISCONNECTED, "Unit Test", null);
        final NodeStatusChangeMessage message = new NodeStatusChangeMessage();
        message.setNodeId(nodeId);
        message.setNodeConnectionStatus(receivedStatus);
        coordinator.handle(message, Collections.emptySet());
        assertEquals(receivedUpdateId, coordinator.getConnectionStatus(nodeId).getUpdateIdentifier());

        coordinator.requestNodeOffload(nodeId, OffloadCode.OFFLOADED, "Unit Test");

        final NodeConnectionStatus offloadingStatus = coordinator.getConnectionStatus(nodeId);
        assertEquals(NodeConnectionState.OFFLOADING, offloadingStatus.getState());
        assertTrue(offloadingStatus.getUpdateIdentifier() > receivedUpdateId,
            "Status created after receiving update " + receivedUpdateId + " must have a newer update identifier but was " + offloadingStatus.getUpdateIdentifier());
    }

    @Test
    @Timeout(value = 5)
    public void testUpdateNodeStatusOutOfOrder() throws InterruptedException {
        // Add a connected node
        final NodeIdentifier nodeId1 = createNodeId(1);
        final NodeIdentifier nodeId2 = createNodeId(2);

        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId1, NodeConnectionState.CONNECTED));
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId2, NodeConnectionState.CONNECTED));

        // wait for the status change message and clear it
        while (nodeStatuses.size() < 2) {
            Thread.sleep(10L);
        }
        nodeStatuses.clear();

        final NodeConnectionStatus oldStatus = new NodeConnectionStatus(-1L, nodeId1, NodeConnectionState.DISCONNECTED,
            null, DisconnectionCode.BLOCKED_BY_FIREWALL, null, 0L);
        final NodeStatusChangeMessage msg = new NodeStatusChangeMessage();
        msg.setNodeId(nodeId1);
        msg.setNodeConnectionStatus(oldStatus);
        coordinator.handle(msg, Collections.emptySet());

        // Ensure that no status change message was send
        Thread.sleep(1000);
        assertTrue(nodeStatuses.isEmpty());
    }

    @Test
    public void testProposedIdentifierResolvedIfConflict() {
        final NodeIdentifier id1 = new NodeIdentifier("1234", "localhost", 8000, "localhost", 9000, "localhost", 10000, 11000, false);
        final NodeIdentifier conflictingId = new NodeIdentifier("1234", "localhost", 8001, "localhost", 9000, "localhost", 10000, 11000, false);

        final ConnectionRequest connectionRequest = new ConnectionRequest(id1, new StandardDataFlow(new byte[0], new byte[0], new byte[0], new HashSet<>()));
        final ConnectionRequestMessage crm = new ConnectionRequestMessage();
        crm.setConnectionRequest(connectionRequest);

        final ProtocolMessage response = coordinator.handle(crm, Collections.emptySet());
        assertNotNull(response);
        assertInstanceOf(ConnectionResponseMessage.class, response);
        final ConnectionResponseMessage responseMessage = (ConnectionResponseMessage) response;
        final NodeIdentifier resolvedNodeId = responseMessage.getConnectionResponse().getNodeIdentifier();
        assertEquals(id1, resolvedNodeId);

        final ConnectionRequest conRequest2 = new ConnectionRequest(conflictingId, new StandardDataFlow(new byte[0], new byte[0], new byte[0], new HashSet<>()));
        final ConnectionRequestMessage crm2 = new ConnectionRequestMessage();
        crm2.setConnectionRequest(conRequest2);

        final ProtocolMessage conflictingResponse = coordinator.handle(crm2, Collections.emptySet());
        assertNotNull(conflictingResponse);
        assertInstanceOf(ConnectionResponseMessage.class, conflictingResponse);
        final ConnectionResponseMessage conflictingResponseMessage = (ConnectionResponseMessage) conflictingResponse;
        final NodeIdentifier conflictingNodeId = conflictingResponseMessage.getConnectionResponse().getNodeIdentifier();
        assertEquals(id1.getId(), conflictingNodeId.getId());
        assertEquals(conflictingId.getApiAddress(), conflictingNodeId.getApiAddress());
        assertEquals(conflictingId.getApiPort(), conflictingNodeId.getApiPort());
        assertEquals(conflictingId.getSiteToSiteAddress(), conflictingNodeId.getSiteToSiteAddress());
        assertEquals(conflictingId.getSiteToSitePort(), conflictingNodeId.getSiteToSitePort());
        assertEquals(conflictingId.getSocketAddress(), conflictingNodeId.getSocketAddress());
        assertEquals(conflictingId.getSocketPort(), conflictingNodeId.getSocketPort());
    }

    @Test
    public void testAddNodeIdentifierWithSameAddressDifferentLoadBalanceEndpoint() {
        // Add Node 1 to the cluster
        final NodeIdentifier id1 = new NodeIdentifier("1234", "localhost", 8000, "localhost", 9000, "localhost", 10000, 11000, false);

        final ConnectionRequest connectionRequest = new ConnectionRequest(id1, new StandardDataFlow(new byte[0], new byte[0], new byte[0], new HashSet<>()));
        final ConnectionRequestMessage crm = new ConnectionRequestMessage();
        crm.setConnectionRequest(connectionRequest);

        final ProtocolMessage response = coordinator.handle(crm, Collections.emptySet());
        assertNotNull(response);
        assertInstanceOf(ConnectionResponseMessage.class, response);
        final ConnectionResponseMessage responseMessage = (ConnectionResponseMessage) response;
        final NodeIdentifier resolvedNodeId = responseMessage.getConnectionResponse().getNodeIdentifier();
        assertEquals(id1, resolvedNodeId);

        // Add in a conflicting ID
        final NodeIdentifier conflictingId = new NodeIdentifier("1234", "localhost", 8001, "localhost", 9000, "loadbalance-2", 4848, "localhost", 10000, 11000, false, null);
        final ConnectionRequest conRequest2 = new ConnectionRequest(conflictingId, new StandardDataFlow(new byte[0], new byte[0], new byte[0], new HashSet<>()));
        final ConnectionRequestMessage crm2 = new ConnectionRequestMessage();
        crm2.setConnectionRequest(conRequest2);

        final ProtocolMessage conflictingResponse = coordinator.handle(crm2, Collections.emptySet());
        assertNotNull(conflictingResponse);
        assertInstanceOf(ConnectionResponseMessage.class, conflictingResponse);
        final ConnectionResponseMessage conflictingResponseMessage = (ConnectionResponseMessage) conflictingResponse;
        final NodeIdentifier conflictingNodeId = conflictingResponseMessage.getConnectionResponse().getNodeIdentifier();
        assertEquals(id1.getId(), conflictingNodeId.getId());
        assertEquals(conflictingId.getApiAddress(), conflictingNodeId.getApiAddress());
        assertEquals(conflictingId.getApiPort(), conflictingNodeId.getApiPort());
        assertEquals(conflictingId.getSiteToSiteAddress(), conflictingNodeId.getSiteToSiteAddress());
        assertEquals(conflictingId.getSiteToSitePort(), conflictingNodeId.getSiteToSitePort());
        assertEquals(conflictingId.getSocketAddress(), conflictingNodeId.getSocketAddress());
        assertEquals(conflictingId.getSocketPort(), conflictingNodeId.getSocketPort());

        // Ensure that the values were updated
        final Set<NodeIdentifier> registeredNodeIds = coordinator.getNodeIdentifiers();
        assertEquals(1, registeredNodeIds.size());

        final NodeIdentifier registeredId = registeredNodeIds.iterator().next();
        assertEquals("loadbalance-2", registeredId.getLoadBalanceAddress());
        assertEquals(4848, registeredId.getLoadBalancePort());
    }

    @Test
    @Timeout(value = 10)
    public void testConnectionRequestCancelsPendingDisconnect() throws InterruptedException {
        final NodeIdentifier nodeId1 = createNodeId(1);
        final NodeIdentifier nodeId2 = createNodeId(2);
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId1, NodeConnectionState.CONNECTED));
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId2, NodeConnectionState.CONNECTED));

        while (nodeStatuses.size() < 2) {
            Thread.sleep(10L);
        }
        nodeStatuses.clear();

        doThrow(new ProtocolException("Simulated")).when(senderListener).disconnect(any());
        coordinator.requestNodeDisconnect(nodeId2, DisconnectionCode.USER_DISCONNECTED, "Unit Test");

        final Thread disconnectThread = coordinator.getPendingDisconnectionThread(nodeId2);
        assertNotNull(disconnectThread);
        assertTrue(disconnectThread.isAlive());

        requestConnection(nodeId2, coordinator);

        assertNull(coordinator.getPendingDisconnectionThread(nodeId2));
        disconnectThread.join(5000);
        assertFalse(disconnectThread.isAlive());
    }

    @Test
    public void testNotifyNodeStatusListenersReportsCurrentStatesWithoutChangingThem() {
        final NodeIdentifier connectedNodeId = createNodeId(1);
        final NodeIdentifier offloadingNodeId = createNodeId(2);
        coordinator.updateNodeStatus(new NodeConnectionStatus(connectedNodeId, NodeConnectionState.CONNECTED));
        coordinator.updateNodeStatus(new NodeConnectionStatus(offloadingNodeId, NodeConnectionState.OFFLOADING));
        final NodeConnectionStatus connectedStatusBefore = coordinator.getConnectionStatus(connectedNodeId);
        final NodeConnectionStatus offloadingStatusBefore = coordinator.getConnectionStatus(offloadingNodeId);

        final ClusterTopologyEventListener listener = mock(ClusterTopologyEventListener.class);
        coordinator.registerEventListener(listener);

        coordinator.notifyNodeStatusListeners();

        verify(listener, times(1)).onNodeStateChange(connectedNodeId, NodeConnectionState.CONNECTED);
        verify(listener, times(1)).onNodeStateChange(offloadingNodeId, NodeConnectionState.OFFLOADING);
        verify(listener, times(2)).onNodeStateChange(any(), any());
        verify(listener, never()).onNodeAdded(any());
        verify(listener, never()).onNodeRemoved(any());

        final NodeConnectionStatus connectedStatusAfter = coordinator.getConnectionStatus(connectedNodeId);
        final NodeConnectionStatus offloadingStatusAfter = coordinator.getConnectionStatus(offloadingNodeId);
        assertEquals(NodeConnectionState.CONNECTED, connectedStatusAfter.getState());
        assertEquals(connectedStatusBefore.getUpdateIdentifier(), connectedStatusAfter.getUpdateIdentifier());
        assertEquals(NodeConnectionState.OFFLOADING, offloadingStatusAfter.getState());
        assertEquals(offloadingStatusBefore.getUpdateIdentifier(), offloadingStatusAfter.getUpdateIdentifier());
    }

    @Test
    public void testHeartbeatWithRevisionUpdateCountAheadWhileUpdateInProgressDoesNotRequestReconnect() {
        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId, NodeConnectionState.CONNECTED));

        // The node completed an update that is still in progress on the coordinator, no matter how many heartbeats are checked in the meantime
        setLocalRevisionState(10L, true);
        for (int i = 0; i < 5; i++) {
            coordinator.validateHeartbeat(createHeartbeat(nodeId, 11L));
        }

        assertEquals(NodeConnectionState.CONNECTED, coordinator.getConnectionStatus(nodeId).getState());
    }

    @Test
    public void testHeartbeatWithRevisionUpdateCountAheadOnceDoesNotRequestReconnect() {
        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId, NodeConnectionState.CONNECTED));

        setLocalRevisionState(10L, false);
        coordinator.validateHeartbeat(createHeartbeat(nodeId, 11L));

        assertEquals(NodeConnectionState.CONNECTED, coordinator.getConnectionStatus(nodeId).getState());
    }

    @Test
    public void testHeartbeatWithRevisionUpdateCountAheadOnConsecutiveChecksRequestsReconnect() {
        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId, NodeConnectionState.CONNECTED));

        // No update in progress and the node is still ahead: the node does not have the appropriate set of revisions
        setLocalRevisionState(10L, false);
        coordinator.validateHeartbeat(createHeartbeat(nodeId, 11L));
        assertEquals(NodeConnectionState.CONNECTED, coordinator.getConnectionStatus(nodeId).getState());

        coordinator.validateHeartbeat(createHeartbeat(nodeId, 11L));
        assertEquals(NodeConnectionState.CONNECTING, coordinator.getConnectionStatus(nodeId).getState());
    }

    @Test
    public void testHeartbeatWithRevisionUpdateCountFarAheadRequestsReconnectWithoutLocalUpdates() {
        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId, NodeConnectionState.CONNECTED));

        // A node that is far ahead of an idle coordinator, such as after a change of Cluster Coordinator, must still be reconnected
        setLocalRevisionState(3L, false);
        coordinator.validateHeartbeat(createHeartbeat(nodeId, 250L));
        coordinator.validateHeartbeat(createHeartbeat(nodeId, 250L));

        assertEquals(NodeConnectionState.CONNECTING, coordinator.getConnectionStatus(nodeId).getState());
    }

    @Test
    public void testHeartbeatWithRevisionUpdateCountCaughtUpClearsPreviousObservation() {
        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId, NodeConnectionState.CONNECTED));

        setLocalRevisionState(10L, false);
        coordinator.validateHeartbeat(createHeartbeat(nodeId, 11L));

        // The coordinator completes the update before the next check
        setLocalRevisionState(11L, false);
        coordinator.validateHeartbeat(createHeartbeat(nodeId, 11L));

        // A later and unrelated lead of the node is a new observation, which does not request a reconnect by itself
        setLocalRevisionState(11L, false);
        coordinator.validateHeartbeat(createHeartbeat(nodeId, 12L));

        assertEquals(NodeConnectionState.CONNECTED, coordinator.getConnectionStatus(nodeId).getState());
    }

    @Test
    public void testHeartbeatWithRevisionUpdateCountAheadWhileUpdateInProgressKeepsPreviousObservation() {
        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId, NodeConnectionState.CONNECTED));

        setLocalRevisionState(10L, false);
        coordinator.validateHeartbeat(createHeartbeat(nodeId, 11L));

        // An update that does not resolve the difference does not prevent the next check from acting on the previous observation
        setLocalRevisionState(10L, true);
        coordinator.validateHeartbeat(createHeartbeat(nodeId, 11L));
        assertEquals(NodeConnectionState.CONNECTED, coordinator.getConnectionStatus(nodeId).getState());

        setLocalRevisionState(10L, false);
        coordinator.validateHeartbeat(createHeartbeat(nodeId, 11L));
        assertEquals(NodeConnectionState.CONNECTING, coordinator.getConnectionStatus(nodeId).getState());
    }

    @Test
    public void testHeartbeatWithRevisionUpdateCountNotAheadDoesNotRequestReconnect() {
        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId, NodeConnectionState.CONNECTED));

        setLocalRevisionState(10L, false);
        for (int i = 0; i < 3; i++) {
            coordinator.validateHeartbeat(createHeartbeat(nodeId, 10L));
            coordinator.validateHeartbeat(createHeartbeat(nodeId, 4L));
        }

        assertEquals(NodeConnectionState.CONNECTED, coordinator.getConnectionStatus(nodeId).getState());
    }

    @Test
    public void testHeartbeatWithRevisionUpdateCountAheadIsTrackedPerNode() {
        final NodeIdentifier firstNodeId = createNodeId(1);
        final NodeIdentifier secondNodeId = createNodeId(2);
        coordinator.updateNodeStatus(new NodeConnectionStatus(firstNodeId, NodeConnectionState.CONNECTED));
        coordinator.updateNodeStatus(new NodeConnectionStatus(secondNodeId, NodeConnectionState.CONNECTED));

        // One observation for each node is not an observation on consecutive checks for either node
        setLocalRevisionState(10L, false);
        coordinator.validateHeartbeat(createHeartbeat(firstNodeId, 11L));
        coordinator.validateHeartbeat(createHeartbeat(secondNodeId, 11L));
        assertEquals(NodeConnectionState.CONNECTED, coordinator.getConnectionStatus(firstNodeId).getState());
        assertEquals(NodeConnectionState.CONNECTED, coordinator.getConnectionStatus(secondNodeId).getState());

        // Only the node that is still ahead on its next check is reconnected
        coordinator.validateHeartbeat(createHeartbeat(firstNodeId, 11L));
        coordinator.validateHeartbeat(createHeartbeat(secondNodeId, 10L));
        assertEquals(NodeConnectionState.CONNECTING, coordinator.getConnectionStatus(firstNodeId).getState());
        assertEquals(NodeConnectionState.CONNECTED, coordinator.getConnectionStatus(secondNodeId).getState());
    }

    @Test
    public void testNodeStatusChangeClearsPreviousRevisionUpdateCountObservation() {
        final NodeIdentifier nodeId = createNodeId(1);
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId, NodeConnectionState.CONNECTED));

        setLocalRevisionState(10L, false);
        coordinator.validateHeartbeat(createHeartbeat(nodeId, 11L));

        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId, DisconnectionCode.LACK_OF_HEARTBEAT));
        coordinator.updateNodeStatus(new NodeConnectionStatus(nodeId, NodeConnectionState.CONNECTED));

        coordinator.validateHeartbeat(createHeartbeat(nodeId, 11L));

        assertEquals(NodeConnectionState.CONNECTED, coordinator.getConnectionStatus(nodeId).getState());
    }

    private void setLocalRevisionState(final long revisionUpdateCount, final boolean updateInProgress) {
        when(revisionManager.getRevisionUpdateCount()).thenReturn(revisionUpdateCount);
        when(revisionManager.isRevisionUpdateInProgress()).thenReturn(updateInProgress);
    }

    private NodeHeartbeat createHeartbeat(final NodeIdentifier nodeId, final long revisionUpdateCount) {
        final NodeHeartbeat heartbeat = mock(NodeHeartbeat.class);
        when(heartbeat.getNodeIdentifier()).thenReturn(nodeId);
        when(heartbeat.getRevisionUpdateCount()).thenReturn(revisionUpdateCount);
        return heartbeat;
    }

    private NodeIdentifier createNodeId(final int index) {
        return new NodeIdentifier(String.valueOf(index), "localhost", 8000 + index, "localhost", 9000 + index, "localhost", 10000 + index, 11000 + index, false);
    }

    private ProtocolMessage requestConnection(final NodeIdentifier requestedNodeId, final NodeClusterCoordinator coordinator) {
        final ConnectionRequest request = new ConnectionRequest(requestedNodeId, new StandardDataFlow(new byte[0], new byte[0], new byte[0], new HashSet<>()));
        final ConnectionRequestMessage requestMsg = new ConnectionRequestMessage();
        requestMsg.setConnectionRequest(request);
        return coordinator.handle(requestMsg, Collections.emptySet());
    }

    private static class FirstVoteWinsFlowElection implements FlowElection {
        private DataFlow dataFlow;
        private NodeIdentifier voter;

        @Override
        public boolean isElectionComplete() {
            return dataFlow != null;
        }

        @Override
        public synchronized DataFlow castVote(DataFlow candidate, NodeIdentifier nodeIdentifier) {
            if (dataFlow == null) {
                dataFlow = candidate;
                voter = nodeIdentifier;
            }

            return dataFlow;
        }

        @Override
        public DataFlow getElectedDataFlow() {
            return dataFlow;
        }

        @Override
        public Set<NodeIdentifier> getElectedFlowNodeIdentifiers() {
            return voter == null ? Set.of() : Set.of(voter);
        }

        @Override
        public String getStatusDescription() {
            return "First Vote Wins";
        }

        @Override
        public boolean isVoteCounted(NodeIdentifier nodeIdentifier) {
            return voter != null && voter.equals(nodeIdentifier);
        }
    }
}
