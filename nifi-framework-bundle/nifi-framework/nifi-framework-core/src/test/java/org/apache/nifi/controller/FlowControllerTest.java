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
package org.apache.nifi.controller;

import org.apache.nifi.admin.service.AuditService;
import org.apache.nifi.authorization.Authorizer;
import org.apache.nifi.cluster.coordination.ClusterCoordinator;
import org.apache.nifi.cluster.coordination.heartbeat.HeartbeatMonitor;
import org.apache.nifi.cluster.coordination.node.ClusterRoles;
import org.apache.nifi.cluster.coordination.node.NodeConnectionStatus;
import org.apache.nifi.cluster.protocol.DataFlow;
import org.apache.nifi.cluster.protocol.NodeIdentifier;
import org.apache.nifi.cluster.protocol.NodeProtocolSender;
import org.apache.nifi.components.connector.ConnectorNode;
import org.apache.nifi.components.connector.ConnectorRequestReplicator;
import org.apache.nifi.components.connector.FrameworkFlowContext;
import org.apache.nifi.components.state.StateManagerProvider;
import org.apache.nifi.controller.leader.election.LeaderElectionManager;
import org.apache.nifi.controller.metrics.ComponentMetricReporter;
import org.apache.nifi.controller.repository.FlowFileEventRepository;
import org.apache.nifi.controller.repository.metrics.RingBufferEventRepository;
import org.apache.nifi.controller.serialization.FlowSynchronizer;
import org.apache.nifi.controller.status.history.StatusHistoryRepository;
import org.apache.nifi.events.VolatileBulletinRepository;
import org.apache.nifi.groups.BundleUpdateStrategy;
import org.apache.nifi.groups.ProcessGroup;
import org.apache.nifi.groups.RemoteProcessGroup;
import org.apache.nifi.nar.ExtensionDiscoveringManager;
import org.apache.nifi.nar.StandardExtensionDiscoveringManager;
import org.apache.nifi.nar.SystemBundle;
import org.apache.nifi.provenance.MockProvenanceRepository;
import org.apache.nifi.security.encryption.InternalPassThroughPropertyEncryptionProvider;
import org.apache.nifi.security.encryption.PropertyEncryptionProvider;
import org.apache.nifi.services.FlowService;
import org.apache.nifi.util.NiFiProperties;
import org.apache.nifi.web.revision.RevisionManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opentest4j.AssertionFailedError;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FlowControllerTest {

    private static final String CLUSTERED_NODE = "clustered-node";
    private static final String STANDALONE_NODE = "standalone-node";
    private static final String LOCALHOST = "localhost";
    private static final String JOINING_NODE = "joining-node";
    private static final String JOINING_HOST = "joining-host";
    private static final String CLUSTER_INSTANCE_ID = "1dd3e2c2-ddee-493a-ab0a-d1192abb2499";

    private final List<FlowController> flowControllers = new ArrayList<>();
    private final AtomicInteger controllerCounter = new AtomicInteger();

    @Mock
    private Authorizer authorizer;

    @Mock
    private AuditService auditService;

    @Mock
    private ComponentMetricReporter componentMetricReporter;

    @Mock
    private StatusHistoryRepository statusHistoryRepository;

    @Mock
    private ClusterCoordinator clusterCoordinator;

    @Mock
    private HeartbeatMonitor heartbeatMonitor;

    @Mock
    private LeaderElectionManager leaderElectionManager;

    @Mock
    private ConnectorRequestReplicator connectorRequestReplicator;

    @TempDir
    private Path tempDir;

    @Test
    void testRemainStandaloneWhenConnectionStatusIsAssigned() {
        final FlowController flowController = createStandaloneFlowController();

        assertEquals(NodeConnectionState.STANDALONE, flowController.getNodeConnectionState());

        flowController.setConnectionStatus(new NodeConnectionStatus(createNodeIdentifier(STANDALONE_NODE), org.apache.nifi.cluster.coordination.node.NodeConnectionState.CONNECTED));

        assertEquals(NodeConnectionState.STANDALONE, flowController.getNodeConnectionState());
        assertEquals(Set.of(), flowController.getClusterMembers());
    }

    @Test
    void testReportDisconnectedForNewClusteredController() {
        final FlowController flowController = createClusteredFlowController();

        assertEquals(NodeConnectionState.DISCONNECTED, flowController.getNodeConnectionState());

        flowController.setConnectionStatus(null);
        assertEquals(NodeConnectionState.DISCONNECTED, flowController.getNodeConnectionState());
    }

    @ParameterizedTest
    @MethodSource("supportedClusterProtocolStates")
    void testMapClusterProtocolNodeStatesToApiNodeStates(
            final org.apache.nifi.cluster.coordination.node.NodeConnectionState protocolState,
            final NodeConnectionState apiState) {
        final FlowController flowController = createClusteredFlowController();

        flowController.setConnectionStatus(new NodeConnectionStatus(createNodeIdentifier(CLUSTERED_NODE), protocolState));

        assertEquals(apiState, flowController.getNodeConnectionState());
    }

    @Test
    void testProvideNodeConnectionStateDuringFlowSynchronization() throws Exception {
        final FlowController flowController = createClusteredFlowController();
        final NodeConnectionStatus localNodeStatus = new NodeConnectionStatus(
                createNodeIdentifier(CLUSTERED_NODE),
                org.apache.nifi.cluster.coordination.node.NodeConnectionState.CONNECTING
        );
        final NodeConnectionStatus joiningNodeStatus = new NodeConnectionStatus(
                new NodeIdentifier(JOINING_NODE, JOINING_HOST, 8443, JOINING_HOST, 9090, JOINING_HOST, 10000, 10001, true),
                org.apache.nifi.cluster.coordination.node.NodeConnectionState.CONNECTING
        );
        when(clusterCoordinator.getConnectionStatuses()).thenReturn(List.of(localNodeStatus, joiningNodeStatus));
        flowController.setConnectionStatus(localNodeStatus);

        final ExecutorService lifecycleExecutor = Executors.newSingleThreadExecutor();
        final AtomicReference<Future<NodeConnectionState>> nodeStateFutureReference = new AtomicReference<>();

        try {
            final FlowSynchronizer synchronizer = (controller, dataFlow, flowService, bundleUpdateStrategy) -> {
                final Future<NodeConnectionState> nodeStateFuture = lifecycleExecutor.submit(controller::getNodeConnectionState);
                nodeStateFutureReference.set(nodeStateFuture);

                try {
                    assertEquals(NodeConnectionState.CONNECTING, nodeStateFuture.get(5, TimeUnit.SECONDS));
                    assertEquals(Set.of(LOCALHOST, JOINING_HOST), controller.getClusterMembers());
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionFailedError("Interrupted while waiting for node connection state", e);
                } catch (final ExecutionException | TimeoutException e) {
                    throw new AssertionFailedError("Failed to obtain node connection state", e);
                }
            };

            flowController.synchronize(
                    synchronizer,
                    mock(DataFlow.class),
                    mock(FlowService.class),
                    BundleUpdateStrategy.USE_SPECIFIED_OR_GHOST
            );
        } finally {
            final Future<NodeConnectionState> nodeStateFuture = nodeStateFutureReference.get();
            if (nodeStateFuture != null) {
                nodeStateFuture.cancel(true);
            }

            lifecycleExecutor.shutdownNow();
            lifecycleExecutor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void testClusterRolesOnStandalone() {
        final FlowController flowController = createStandaloneFlowController();

        assertFalse(flowController.isPrimary());
        assertFalse(flowController.isClusterCoordinator());
    }

    @Test
    void testClusterRolesPrimary() {
        final FlowController flowController = createClusteredFlowController();
        when(leaderElectionManager.isLeader(ClusterRoles.PRIMARY_NODE)).thenReturn(true);
        when(leaderElectionManager.isLeader(ClusterRoles.CLUSTER_COORDINATOR)).thenReturn(false);

        assertTrue(flowController.isPrimary());
        assertFalse(flowController.isClusterCoordinator());
    }

    @Test
    void testClusterRolesClusterCoordinator() {
        final FlowController flowController = createClusteredFlowController();
        when(leaderElectionManager.isLeader(ClusterRoles.PRIMARY_NODE)).thenReturn(false);
        when(leaderElectionManager.isLeader(ClusterRoles.CLUSTER_COORDINATOR)).thenReturn(true);

        assertFalse(flowController.isPrimary());
        assertTrue(flowController.isClusterCoordinator());
    }

    @Test
    void testClusterRolesLeaderElectionManagerFailure() {
        final FlowController flowController = createClusteredFlowController();
        when(leaderElectionManager.isLeader(ClusterRoles.PRIMARY_NODE)).thenThrow(new RuntimeException());
        when(leaderElectionManager.isLeader(ClusterRoles.CLUSTER_COORDINATOR)).thenThrow(new RuntimeException());

        assertFalse(flowController.isPrimary());
        assertFalse(flowController.isClusterCoordinator());
    }

    @Test
    void testFindAllRemoteProcessGroupsIncludesConnectorActiveFlows() {
        final RemoteProcessGroup rootRemoteProcessGroup = mock(RemoteProcessGroup.class);
        final ProcessGroup rootGroup = mock(ProcessGroup.class);
        when(rootGroup.findAllRemoteProcessGroups()).thenReturn(List.of(rootRemoteProcessGroup));

        final RemoteProcessGroup managedRemoteProcessGroup = mock(RemoteProcessGroup.class);
        final ProcessGroup managedGroup = mock(ProcessGroup.class);
        when(managedGroup.findAllRemoteProcessGroups()).thenReturn(List.of(managedRemoteProcessGroup));
        final FrameworkFlowContext activeFlowContext = mock(FrameworkFlowContext.class);
        when(activeFlowContext.getManagedProcessGroup()).thenReturn(managedGroup);
        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getActiveFlowContext()).thenReturn(activeFlowContext);

        final ConnectorNode connectorWithoutActiveFlow = mock(ConnectorNode.class);

        final List<RemoteProcessGroup> remoteProcessGroups = FlowController.findAllRemoteProcessGroups(rootGroup, List.of(connector, connectorWithoutActiveFlow));

        assertEquals(List.of(rootRemoteProcessGroup, managedRemoteProcessGroup), remoteProcessGroups);
    }

    private FlowController createStandaloneFlowController() {
        return createStandaloneFlowController(Map.of());
    }

    @Test
    void testStandaloneInstanceUsesConfiguredInstanceId() {
        final String expectedInstanceId = "standalone-nifi-01";
        final FlowController flowController = createStandaloneFlowController(
                Map.of(NiFiProperties.FLOW_CONTROLLER_INSTANCE_ID, "  " + expectedInstanceId + "  ")
        );

        assertEquals(expectedInstanceId, flowController.getInstanceId());
    }

    @Test
    void testStandaloneInstanceGeneratesIdWhenBlank() {
        final FlowController flowController = createStandaloneFlowController(
                Map.of(NiFiProperties.FLOW_CONTROLLER_INSTANCE_ID, "   ")
        );

        assertNotNull(flowController.getInstanceId());
        assertFalse(flowController.getInstanceId().isBlank());
    }

    @Test
    void testClusteredInstanceIgnoresConfiguredInstanceId() {
        final String configuredInstanceId = "standalone-nifi-01";
        final FlowController flowController = createClusteredFlowController(
                Map.of(NiFiProperties.FLOW_CONTROLLER_INSTANCE_ID, configuredInstanceId)
        );

        assertNotEquals(configuredInstanceId, flowController.getInstanceId());
    }

    private FlowController createStandaloneFlowController(final Map<String, String> overrides) {
        final NiFiProperties nifiProperties = createNiFiProperties(false, overrides);
        final FlowFileEventRepository flowFileEventRepository = new RingBufferEventRepository(5);
        final ExtensionDiscoveringManager extensionManager = createExtensionManager(nifiProperties);
        final StateManagerProvider stateManagerProvider = new MockStateManagerProvider();
        final PropertyEncryptionProvider propertyEncryptionProvider = new InternalPassThroughPropertyEncryptionProvider();
        final FlowController flowController = FlowController.createStandaloneInstance(
                flowFileEventRepository,
                null,
                nifiProperties,
                authorizer,
                auditService,
                componentMetricReporter,
                propertyEncryptionProvider,
                new VolatileBulletinRepository(),
                extensionManager,
                statusHistoryRepository,
                null,
                stateManagerProvider,
                connectorRequestReplicator
        );
        flowControllers.add(flowController);
        return flowController;
    }

    private FlowController createClusteredFlowController() {
        return createClusteredFlowController(Map.of());
    }

    private FlowController createClusteredFlowController(final Map<String, String> overrides) {
        final NiFiProperties nifiProperties = createNiFiProperties(true, overrides);
        final FlowFileEventRepository flowFileEventRepository = new RingBufferEventRepository(5);
        final ExtensionDiscoveringManager extensionManager = createExtensionManager(nifiProperties);
        final StateManagerProvider stateManagerProvider = new MockStateManagerProvider();
        final PropertyEncryptionProvider propertyEncryptionProvider = new InternalPassThroughPropertyEncryptionProvider();
        final FlowController flowController = FlowController.createClusteredInstance(
                flowFileEventRepository,
                null,
                nifiProperties,
                authorizer,
                auditService,
                componentMetricReporter,
                propertyEncryptionProvider,
                mock(NodeProtocolSender.class),
                new VolatileBulletinRepository(),
                clusterCoordinator,
                heartbeatMonitor,
                leaderElectionManager,
                extensionManager,
                mock(RevisionManager.class),
                statusHistoryRepository,
                null,
                stateManagerProvider,
                connectorRequestReplicator
        );
        flowController.setClustered(true, CLUSTER_INSTANCE_ID);
        flowControllers.add(flowController);
        return flowController;
    }

    @AfterEach
    void tearDownFlowControllers() {
        for (int index = flowControllers.size() - 1; index >= 0; index--) {
            final FlowController flowController = flowControllers.get(index);
            if (!flowController.isTerminated()) {
                flowController.shutdown(true);
            }
        }

        flowControllers.clear();
    }

    private static Stream<Arguments> supportedClusterProtocolStates() {
        return Stream.of(
                arguments(org.apache.nifi.cluster.coordination.node.NodeConnectionState.CONNECTING, NodeConnectionState.CONNECTING),
                arguments(org.apache.nifi.cluster.coordination.node.NodeConnectionState.CONNECTED, NodeConnectionState.CONNECTED),
                arguments(org.apache.nifi.cluster.coordination.node.NodeConnectionState.OFFLOADING, NodeConnectionState.OFFLOADING),
                arguments(org.apache.nifi.cluster.coordination.node.NodeConnectionState.DISCONNECTING, NodeConnectionState.DISCONNECTING),
                arguments(org.apache.nifi.cluster.coordination.node.NodeConnectionState.OFFLOADED, NodeConnectionState.OFFLOADED),
                arguments(org.apache.nifi.cluster.coordination.node.NodeConnectionState.DISCONNECTED, NodeConnectionState.DISCONNECTED),
                arguments(org.apache.nifi.cluster.coordination.node.NodeConnectionState.REMOVED, NodeConnectionState.REMOVED)
        );
    }

    private ExtensionDiscoveringManager createExtensionManager(final NiFiProperties nifiProperties) {
        final StandardExtensionDiscoveringManager extensionManager = new StandardExtensionDiscoveringManager();
        extensionManager.discoverExtensions(SystemBundle.create(nifiProperties), Set.of());
        return extensionManager;
    }

    private NodeIdentifier createNodeIdentifier(final String id) {
        return new NodeIdentifier(id, LOCALHOST, 8443, LOCALHOST, 9090, LOCALHOST, 10000, 10001, true);
    }

    private NiFiProperties createNiFiProperties(final boolean clustered) {
        return createNiFiProperties(clustered, Map.of());
    }

    private NiFiProperties createNiFiProperties(final boolean clustered, final Map<String, String> overrides) {
        final Path controllerDirectory = tempDir.resolve("controller-" + controllerCounter.incrementAndGet());
        final Map<String, String> properties = new HashMap<>(Map.ofEntries(
                Map.entry(NiFiProperties.CONTENT_ARCHIVE_ENABLED, "false"),
                Map.entry(NiFiProperties.FLOW_CONFIGURATION_ARCHIVE_ENABLED, "false"),
                Map.entry(NiFiProperties.FLOW_CONFIGURATION_FILE, controllerDirectory.resolve("flow.json.gz").toString()),
                Map.entry(NiFiProperties.FLOW_CONTROLLER_GRACEFUL_SHUTDOWN_PERIOD, "10 secs"),
                Map.entry(NiFiProperties.FLOWFILE_REPOSITORY_DIRECTORY, controllerDirectory.resolve("flowfile_repository").toString()),
                Map.entry(NiFiProperties.NAR_LIBRARY_DIRECTORY, controllerDirectory.resolve("lib").toString()),
                Map.entry(NiFiProperties.NAR_WORKING_DIRECTORY, controllerDirectory.resolve("work").resolve("nar").toString()),
                Map.entry(NiFiProperties.PROVENANCE_REPO_IMPLEMENTATION_CLASS, MockProvenanceRepository.class.getName()),
                Map.entry(NiFiProperties.PROVENANCE_REPO_DIRECTORY_PREFIX + "default", controllerDirectory.resolve("provenance_repository").toString()),
                Map.entry(NiFiProperties.QUEUE_SWAP_THRESHOLD, String.valueOf(NiFiProperties.DEFAULT_QUEUE_SWAP_THRESHOLD)),
                Map.entry(NiFiProperties.REPOSITORY_CONTENT_PREFIX + "default", controllerDirectory.resolve("content_repository").toString()),
                Map.entry(NiFiProperties.REPOSITORY_DATABASE_DIRECTORY, controllerDirectory.resolve("database_repository").toString()),
                Map.entry(NiFiProperties.WEB_HTTPS_HOST, LOCALHOST),
                Map.entry(NiFiProperties.WEB_HTTPS_PORT, "8443")
        ));

        if (clustered) {
            properties.put(NiFiProperties.CLUSTER_NODE_ADDRESS, LOCALHOST);
            properties.put(NiFiProperties.CLUSTER_NODE_PROTOCOL_PORT, "9090");
            properties.put(NiFiProperties.LOAD_BALANCE_HOST, LOCALHOST);
            properties.put(NiFiProperties.LOAD_BALANCE_PORT, "6342");
        }

        properties.putAll(overrides);
        return NiFiProperties.createBasicNiFiProperties(null, properties);
    }

}
