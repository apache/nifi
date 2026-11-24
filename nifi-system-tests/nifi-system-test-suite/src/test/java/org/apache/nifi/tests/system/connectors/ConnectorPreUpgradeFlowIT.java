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

import org.apache.nifi.components.connector.ConnectorState;
import org.apache.nifi.flow.VersionedConnectorState;
import org.apache.nifi.tests.system.FlowDefinitionFiles;
import org.apache.nifi.toolkit.client.NiFiClientException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.io.IOException;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies a restart onto a new Connector version when flow.json.gz holds no managed flow for the Connector, as a runtime that does not
 * persist managed flows saves it. The version 2 Connector supplies the flow that version 1 installed, so FlowFiles queued on the
 * connection that version 2 removes rejoin that connection and are drained before the upgrade completes.
 */
public class ConnectorPreUpgradeFlowIT extends AbstractConnectorUpgradeDrainIT {

    private static final String COMMENT = "original";
    private static final String RESTORE_FAILED = "could not be restored";

    @Override
    protected String createOutgoingConnector(final Map<String, String> properties) throws Exception {
        return createDrainConnector(DRAIN_V1, properties);
    }

    @Override
    protected ExpectedBundle outgoingBundle() {
        return new ExpectedBundle(DRAIN_BUNDLE_ARTIFACT, DRAIN_V1);
    }

    @Override
    protected ExpectedBundle incomingBundle() {
        return new ExpectedBundle(DRAIN_BUNDLE_ARTIFACT, DRAIN_V2);
    }

    @Test
    @Timeout(300)
    public void testRestartWithoutManagedFlowDrainsPreUpgradeQueue() throws Exception {
        final QueuedUpgrade upgrade = queueAndRestartWithoutManagedFlow();

        assertEquals(upgrade.queued(), getConnectionQueuedCount(upgrade.connectorId(), REMOVED_CONNECTION));
        assertEquals(COMMENT, findProcessor(upgrade.connectorId(), "GenerateFlowFile").getComponent().getConfig().getComments());

        drainAndCompleteUpgrade(upgrade.connectorId());
    }

    /**
     * The version 2 Connector fails to supply the pre-upgrade flow on the first restart, so the Connector cannot start. The startup save
     * keeps the version that saved the Connector, so the next restart installs the pre-upgrade flow and the queued FlowFiles rejoin it.
     */
    @Test
    @Timeout(360)
    public void testRestartRetriesPreUpgradeFlowAfterInstallFailure() throws Exception {
        final QueuedUpgrade upgrade = queueAndRestartWithoutManagedFlow(UpgradeDrainFault.PRE_UPGRADE_FLOW_THROWS);
        final String connectorId = upgrade.connectorId();

        waitFor(() -> getNifiClient().getConnectorClient().getConnector(connectorId).getComponent().getValidationErrors().toString().contains(RESTORE_FAILED));
        final NiFiClientException startFailure = assertThrows(NiFiClientException.class, () -> requestStart(connectorId));
        assertTrue(startFailure.getMessage().contains(RESTORE_FAILED), startFailure.getMessage());

        clearFault(UpgradeDrainFault.PRE_UPGRADE_FLOW_THROWS);
        restartKeepingIncomingVersion();

        assertEquals(upgrade.queued(), getConnectionQueuedCount(connectorId, REMOVED_CONNECTION));
        drainAndCompleteUpgrade(connectorId);
    }

    /**
     * Queues FlowFiles on the connection that version 2 removes, then restarts the stopped node with only version 2 installed and with
     * the Connector's managed flow removed from flow.json.gz.
     */
    private QueuedUpgrade queueAndRestartWithoutManagedFlow(final UpgradeDrainFault... faults) throws Exception {
        uploadDrainNars(DRAIN_V1, DRAIN_V2);
        final String connectorId = queueStoppedUpgrade("DRAIN", true, COMMENT);
        final int queued = getConnectionQueuedCount(connectorId, REMOVED_CONNECTION);
        assertTrue(queued > 0);
        waitForPersistedConnector(1, connectorId, connector -> connector.getScheduledState() == VersionedConnectorState.ENABLED);

        getNiFiInstance().stop();
        FlowDefinitionFiles.removeManagedFlow(getNiFiInstance(), connectorId);
        installOnlyDrainVersionTwo();
        for (final UpgradeDrainFault fault : faults) {
            injectFault(fault);
        }
        getNiFiInstance().start(true);

        return new QueuedUpgrade(connectorId, queued);
    }

    private void drainAndCompleteUpgrade(final String connectorId) throws Exception {
        requestStart(connectorId);
        waitUntilDraining(connectorId);
        releaseFlowFiles();
        getClientUtil().waitForConnectorState(connectorId, ConnectorState.RUNNING);
        waitUntilUpgradedFlowSaved(connectorId);
    }

    /**
     * Leaves the uploaded version 2 NAR as the only bundle that provides the drain Connector on the stopped node, so the Connector
     * saved by version 1 loads with version 2. The system test extensions NAR also packages version 1 of the Connector.
     */
    private void installOnlyDrainVersionTwo() throws IOException {
        final File instanceDirectory = nodeDirectory(1);
        final File installedVersionOne = new File(instanceDirectory, String.join(File.separator, "nar_repository", "installed", DRAIN_BUNDLE_GROUP, DRAIN_BUNDLE_ARTIFACT, DRAIN_V1));
        assertTrue(installedVersionOne.isDirectory(), installedVersionOne.getAbsolutePath());
        deleteRecursively(installedVersionOne);

        final File lib = new File(instanceDirectory, "lib");
        moveNars(lib, "nifi-system-test-extensions-nar-.*", new File(lib, "alternate-config"));
    }

    private record QueuedUpgrade(String connectorId, int queued) {
    }
}
