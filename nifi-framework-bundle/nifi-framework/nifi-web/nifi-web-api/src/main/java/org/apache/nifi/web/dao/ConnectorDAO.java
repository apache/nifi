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
package org.apache.nifi.web.dao;

import org.apache.nifi.asset.Asset;
import org.apache.nifi.bundle.BundleCoordinate;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.DescribedValue;
import org.apache.nifi.components.connector.ConnectorMigrationSource;
import org.apache.nifi.components.connector.ConnectorNode;
import org.apache.nifi.components.connector.ConnectorSyncMode;
import org.apache.nifi.components.connector.ConnectorUpdateContext;
import org.apache.nifi.flow.VersionedExternalFlow;
import org.apache.nifi.web.api.dto.ConfigurationStepConfigurationDTO;
import org.apache.nifi.web.api.dto.ConnectorDTO;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;

public interface ConnectorDAO {

    void verifyCreate(ConnectorDTO connectorDTO);

    boolean hasConnector(String id);

    ConnectorNode getConnector(String id);

    ConnectorNode getConnector(String id, ConnectorSyncMode syncMode);

    List<ConnectorNode> getConnectors();

    ConnectorNode createConnector(String type, String id, BundleCoordinate bundleCoordinate, boolean firstTimeAdded, boolean registerLogObserver);

    void verifyUpdateConnector(ConnectorDTO connectorDTO);

    void updateConnector(ConnectorDTO connectorDTO);

    void verifyDelete(String id);

    void deleteConnector(String id);

    void startConnector(String id, ConnectorUpdateContext persistenceContext);

    void stopConnector(String id);

    void drainFlowFiles(String id);

    void cancelDrainFlowFiles(String id);

    void verifyCancelDrainFlowFile(String id);

    void verifyEnterTroubleshooting(String id);

    void enterTroubleshooting(String id);

    void verifyEndTroubleshooting(String id);

    void endTroubleshooting(String id);

    void verifyPurgeFlowFiles(String id);

    void purgeFlowFiles(String id, String requestor);

    void verifyUpdateConnectorConfigurationStep(String id);

    void updateConnectorConfigurationStep(String id, String configurationStepName, ConfigurationStepConfigurationDTO configurationStepConfiguration);

    void verifyApplyConnectorUpdate(String id);

    void applyConnectorUpdate(String id, ConnectorUpdateContext updateContext);

    void verifyDiscardWorkingConfiguration(String id);

    void discardWorkingConfiguration(String id);

    void verifyCanVerifyConfigurationStep(String id, String configurationStepName);

    List<ConfigVerificationResult> verifyConfigurationStep(String id, String configurationStepName, ConfigurationStepConfigurationDTO configurationStepConfiguration);

    List<DescribedValue> fetchAllowableValues(String id, String stepName, String propertyName, String filter);

    void verifyCreateAsset(String id);

    Asset createAsset(String id, String assetId, String assetName, InputStream content) throws IOException;

    List<Asset> getAssets(String id);

    Optional<Asset> getAsset(String assetId);

    List<ConnectorMigrationSource> getMigrationSources(String id);

    void verifyCanMigrateFromVersionedFlow(String connectorId, String processGroupId);

    void verifyConnectorReadyForMigration(String connectorId);

    void migrateFromVersionedFlow(String connectorId, String processGroupId, VersionedExternalFlow sourceFlow, BooleanSupplier cancellationCheck);

}

