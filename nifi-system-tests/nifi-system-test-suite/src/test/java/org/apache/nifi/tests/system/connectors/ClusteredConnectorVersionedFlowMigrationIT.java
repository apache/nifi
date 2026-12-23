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
package org.apache.nifi.tests.system.connectors;

import org.apache.nifi.cluster.coordination.node.ClusterRoles;
import org.apache.nifi.tests.system.NiFiInstanceFactory;
import org.apache.nifi.toolkit.client.NiFiClientException;
import org.apache.nifi.web.api.dto.NodeEventDTO;
import org.apache.nifi.web.api.entity.ConnectorEntity;
import org.apache.nifi.web.api.entity.FlowRegistryClientEntity;
import org.apache.nifi.web.api.entity.MigrationPayloadEntity;
import org.apache.nifi.web.api.entity.MigrationRequestEntity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.io.IOException;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Two-node clustered system tests for migrating a versioned Process Group into a Connector. Beyond confirming that the
 * end-to-end migration works on a cluster, this covers the cluster-specific concerns: rejecting a payload whose LOCAL
 * state carries more node states than the destination cluster has connected nodes, and surfacing a per-node migration
 * failure in the merged cluster response.
 */
public class ClusteredConnectorVersionedFlowMigrationIT extends AbstractConnectorVersionedFlowMigrationIT {
    private static final String RECONNECT_REQUEST_EVENT = "Requesting that node connect to cluster";

    @Override
    public NiFiInstanceFactory getInstanceFactory() {
        return createTwoNodeInstanceFactory();
    }

    @Test
    public void testMigrateConnectorFromVersionedFlow() throws Exception {
        verifyMigrationFromVersionedFlow(new File("target/migration/cluster-output.txt"));
    }

    @Test
    public void testUploadedPayloadWithTooManyLocalNodeStatesFails() throws Exception {
        final File outputFile = new File("target/migration/cluster-topology-output.txt");
        final File exportFile = new File("target/migration/cluster-topology-export.json");
        deleteFile(outputFile);
        deleteFile(exportFile);

        final SourceFixture sourceFixture = createSourceFixture(MIGRATABLE_FLOW_NAME, registerClient(), false, outputFile, false);
        runSource(sourceFixture, outputFile);
        exportSource(sourceFixture.processGroup().getId(), exportFile);

        // Inflate the LOCAL state to three node states even though the destination cluster only has two
        // connected nodes; the cluster-topology rule must reject the payload.
        getClientUtil().rewriteMigrationPayloadWithNodeStates(exportFile, "StatefulCountProcessor", List.of("1", "2", "3"));

        final ConnectorEntity connector = getClientUtil().createConnector("MigrationTargetConnector");
        final MigrationPayloadEntity payloadEntity = getClientUtil().uploadMigrationPayload(connector.getId(), exportFile);
        final MigrationRequestEntity requestEntity = getClientUtil().startMigrationFromPayload(connector.getId(), payloadEntity.getPayload().getPayloadId());
        final MigrationRequestEntity completedRequest = getClientUtil().waitForMigrationFailure(connector.getId(), requestEntity.getRequest().getRequestId());
        assertTrue(completedRequest.getRequest().getFailureReason().contains("connected node"));

        assertConnectorFresh(connector.getId());
    }

    @Test
    @Timeout(240)
    public void testAsymmetricPerNodeMigrationFailureSurfacesInMergedResponse() throws Exception {
        final File outputFile = new File("target/migration/asymmetric-failure-output.txt");
        deleteFile(outputFile);

        final FlowRegistryClientEntity registryClient = registerClient();
        final SourceFixture sourceFixture = createSourceFixture("AsymmetricFailureSource", registryClient, false, outputFile, true);
        prepareSourceForMigration(sourceFixture, outputFile);

        // AsymmetricFailureMigrationConnector throws on node 2 only; node 1 succeeds. The merged response
        // returned by the migration-request endpoint must surface node 2's failure, otherwise an operator polling
        // the cluster would mistakenly see success.
        final ConnectorEntity connector = getClientUtil().createConnector("AsymmetricFailureMigrationConnector");
        final String connectorId = connector.getId();
        final Set<Date> previousReconnectRequestTimes = getNodeOneReconnectRequestTimes();

        final MigrationRequestEntity requestEntity = getClientUtil().startMigrationFromLocalSource(connectorId, sourceFixture.processGroup().getId());
        final MigrationRequestEntity completedRequest = getClientUtil().waitForMigrationFailure(connectorId, requestEntity.getRequest().getRequestId());

        final String failureReason = completedRequest.getRequest().getFailureReason();
        assertNotNull(failureReason);
        assertTrue(failureReason.contains("node 2"), failureReason);

        // Node 1 committed the migration while node 2 failed, so node 1 now reports a larger Revision Update Count than node 2.
        // The Cluster Coordinator requests a reconnect only for a node that is ahead of it, and only after that node has been ahead
        // at two consecutive heartbeat checks, which can take longer than the stability window. So when node 2 is the Cluster Coordinator,
        // wait for the reconnect of node 1 to be requested and to complete so that it does not race this test's teardown or the next test's
        // flow-mutating requests.
        if (getNodeDtoByNodeIndex(2).getRoles().contains(ClusterRoles.CLUSTER_COORDINATOR)) {
            waitFor(() -> !previousReconnectRequestTimes.containsAll(getNodeOneReconnectRequestTimes()), 500L, "reconnect of node 1 to be requested");
            waitForAllNodesConnected();
        }

        waitForClusterToStabilizeAfterMigration();
    }

    private Set<Date> getNodeOneReconnectRequestTimes() throws NiFiClientException, IOException {
        return getNodeDtoByNodeIndex(1).getEvents().stream()
            .filter(event -> event.getMessage().startsWith(RECONNECT_REQUEST_EVENT))
            .map(NodeEventDTO::getTimestamp)
            .collect(Collectors.toSet());
    }
}
