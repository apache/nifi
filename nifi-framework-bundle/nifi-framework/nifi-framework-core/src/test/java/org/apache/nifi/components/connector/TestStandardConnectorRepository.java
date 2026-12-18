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

package org.apache.nifi.components.connector;

import org.apache.nifi.asset.Asset;
import org.apache.nifi.asset.AssetManager;
import org.apache.nifi.bundle.BundleCoordinate;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.connector.components.FlowContext;
import org.apache.nifi.components.connector.components.FlowContextType;
import org.apache.nifi.components.connector.components.ProcessGroupFacade;
import org.apache.nifi.components.connector.components.ProcessGroupLifecycle;
import org.apache.nifi.components.connector.secrets.SecretsManager;
import org.apache.nifi.connectable.Position;
import org.apache.nifi.controller.MockStateManagerProvider;
import org.apache.nifi.controller.ParameterProviderNode;
import org.apache.nifi.controller.flow.FlowManager;
import org.apache.nifi.controller.queue.QueueSize;
import org.apache.nifi.controller.service.ControllerServiceProvider;
import org.apache.nifi.flow.Bundle;
import org.apache.nifi.flow.ComponentType;
import org.apache.nifi.flow.ExecutionEngine;
import org.apache.nifi.flow.VersionedConfigurationStep;
import org.apache.nifi.flow.VersionedConnector;
import org.apache.nifi.flow.VersionedConnectorState;
import org.apache.nifi.flow.VersionedConnectorValueReference;
import org.apache.nifi.flow.VersionedControllerService;
import org.apache.nifi.flow.VersionedExternalFlow;
import org.apache.nifi.flow.VersionedProcessGroup;
import org.apache.nifi.flow.VersionedProcessor;
import org.apache.nifi.groups.FlowFileConcurrency;
import org.apache.nifi.groups.FlowFileOutboundPolicy;
import org.apache.nifi.groups.ProcessGroup;
import org.apache.nifi.groups.ResumeComponentState;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.migration.ConnectorPropertyConfiguration;
import org.apache.nifi.nar.ExtensionManager;
import org.apache.nifi.security.encryption.InternalPassThroughPropertyEncryptionProvider;
import org.apache.nifi.util.MockComponentLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class TestStandardConnectorRepository {

    private static final ConnectorUpdateContext NO_OP_PERSISTENCE = () -> { };

    @Test
    public void testAddAndGetConnectors() {
        final StandardConnectorRepository repository = new StandardConnectorRepository();

        final ConnectorNode connector1 = mock(ConnectorNode.class);
        final ConnectorNode connector2 = mock(ConnectorNode.class);
        when(connector1.getIdentifier()).thenReturn("connector-1");
        when(connector2.getIdentifier()).thenReturn("connector-2");

        repository.addConnector(connector1);
        repository.addConnector(connector2);

        final List<ConnectorNode> connectors = repository.getConnectors(ConnectorSyncMode.SYNC_WITH_PROVIDER);
        assertEquals(2, connectors.size());
        assertTrue(connectors.contains(connector1));
        assertTrue(connectors.contains(connector2));
    }

    @Test
    public void testRemoveConnector() {
        final StandardConnectorRepository repository = new StandardConnectorRepository();

        final ConnectorRepositoryInitializationContext initContext = mock(ConnectorRepositoryInitializationContext.class);
        final ExtensionManager extensionManager = mock(ExtensionManager.class);
        when(initContext.getExtensionManager()).thenReturn(extensionManager);
        repository.initialize(initContext);

        final Connector mockConnector = mock(Connector.class);
        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getConnector()).thenReturn(mockConnector);

        repository.addConnector(connector);
        repository.removeConnector("connector-1");

        assertEquals(0, repository.getConnectors(ConnectorSyncMode.SYNC_WITH_PROVIDER).size());
        assertNull(repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER));
    }

    @Test
    public void testRestoreConnector() {
        final StandardConnectorRepository repository = new StandardConnectorRepository();

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");

        repository.restoreConnector(connector);
        assertEquals(1, repository.getConnectors(ConnectorSyncMode.SYNC_WITH_PROVIDER).size());
        assertEquals(connector, repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER));
    }

    @Test
    public void testRestoreConnectorDoesNotCleanUpAssetsBeforeSynchronization() {
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        // At restore time the Connector's managed flow has not yet been synchronized: its Managed Process Group
        // and managed Parameter Context are empty, so its flow contexts reference no assets. Deleting assets here
        // would discard assets that the Connector's not-yet-restored flow still references. A Connector restored in
        // Troubleshooting mode relies on these assets surviving until the persisted managed flow re-establishes the
        // references, so restoreConnector must not delete any assets.
        final Asset asset = mock(Asset.class);
        when(asset.getIdentifier()).thenReturn("asset-1");
        when(asset.getName()).thenReturn("asset-1.txt");

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(assetManager.getAssets("connector-1")).thenReturn(List.of(asset));

        repository.restoreConnector(connector);

        verify(assetManager, never()).deleteAsset(anyString());
    }

    @Test
    public void testSyncConnectorCleansUpUnreferencedAssets() {
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        final Asset referencedAsset = mock(Asset.class);
        when(referencedAsset.getIdentifier()).thenReturn("referenced-asset");
        when(referencedAsset.getName()).thenReturn("referenced.txt");

        final Asset unreferencedAsset = mock(Asset.class);
        when(unreferencedAsset.getIdentifier()).thenReturn("unreferenced-asset");
        when(unreferencedAsset.getName()).thenReturn("unreferenced.txt");

        final MutableConnectorConfigurationContext activeConfigContext = mock(MutableConnectorConfigurationContext.class);
        final ConnectorConfiguration activeConfiguration = new ConnectorConfiguration(Set.of(
            new NamedStepConfiguration("step1", new StepConfiguration(Map.of("property", new AssetReference(Set.of("referenced-asset")))))
        ));
        when(activeConfigContext.toConnectorConfiguration()).thenReturn(activeConfiguration);

        final FrameworkFlowContext activeFlowContext = mock(FrameworkFlowContext.class);
        when(activeFlowContext.getConfigurationContext()).thenReturn(activeConfigContext);

        final MutableConnectorConfigurationContext workingConfigContext = mock(MutableConnectorConfigurationContext.class);
        when(workingConfigContext.toConnectorConfiguration()).thenReturn(new ConnectorConfiguration(Set.of()));

        final FrameworkFlowContext workingFlowContext = mock(FrameworkFlowContext.class);
        when(workingFlowContext.getConfigurationContext()).thenReturn(workingConfigContext);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connector.getActiveFlowContext()).thenReturn(activeFlowContext);
        when(connector.getWorkingFlowContext()).thenReturn(workingFlowContext);

        repository.restoreConnector(connector);

        when(assetManager.getAssets("connector-1")).thenReturn(List.of(referencedAsset, unreferencedAsset));

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());
        repository.syncConnector(versioned);

        verify(assetManager).deleteAsset("unreferenced-asset");
        verify(assetManager, never()).deleteAsset("referenced-asset");
    }

    @Test
    public void testSyncConnectorSkipsAssetCleanupWhileMigrationInProgress() {
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        final Asset unreferencedAsset = mock(Asset.class);
        when(unreferencedAsset.getIdentifier()).thenReturn("copied-during-migration");
        when(unreferencedAsset.getName()).thenReturn("copied.txt");

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        repository.restoreConnector(connector);

        when(assetManager.getAssets("connector-1")).thenReturn(List.of(unreferencedAsset));

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        // While a migration is in progress, a sync must not reclaim assets the migration may have copied before the
        // managed Process Group is rebuilt to reference them, even though they appear unreferenced.
        repository.beginMigration("connector-1");
        repository.syncConnector(versioned);
        verify(assetManager, never()).deleteAsset(anyString());

        // Once the migration completes, the next sync reclaims the now-genuinely-unreferenced asset.
        repository.endMigration("connector-1");
        repository.syncConnector(versioned);
        verify(assetManager).deleteAsset("copied-during-migration");
    }

    @Test
    public void testSyncConnectorInTroubleshootingDoesNotCleanUpAssets() {
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        // An Asset uploaded while in Troubleshooting mode may not be referenced by the experimental flow yet, and the
        // user may have temporarily overridden the authoritative Asset reference. Restoring the Connector in
        // Troubleshooting mode must therefore retain every Asset rather than deleting those that appear unreferenced.
        final Asset unreferencedAsset = mock(Asset.class);
        when(unreferencedAsset.getIdentifier()).thenReturn("uploaded-during-troubleshooting");
        when(unreferencedAsset.getName()).thenReturn("uploaded.txt");

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        repository.restoreConnector(connector);

        when(assetManager.getAssets("connector-1")).thenReturn(List.of(unreferencedAsset));

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.TROUBLESHOOTING, List.of());
        repository.syncConnector(versioned);

        verify(assetManager, never()).deleteAsset(anyString());
    }

    @Test
    public void testGetConnectorsReturnsNewListInstances() {
        final StandardConnectorRepository repository = new StandardConnectorRepository();

        final ConnectorNode connector1 = mock(ConnectorNode.class);
        final ConnectorNode connector2 = mock(ConnectorNode.class);
        when(connector1.getIdentifier()).thenReturn("connector-1");
        when(connector2.getIdentifier()).thenReturn("connector-2");

        repository.addConnector(connector1);
        repository.addConnector(connector2);

        final List<ConnectorNode> connectors1 = repository.getConnectors(ConnectorSyncMode.SYNC_WITH_PROVIDER);
        final List<ConnectorNode> connectors2 = repository.getConnectors(ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertEquals(2, connectors1.size());
        assertEquals(2, connectors2.size());
        assertEquals(connectors1, connectors2);
        assertNotSame(connectors1, connectors2);
    }

    @Test
    public void testAddConnectorWithDuplicateIdReplaces() {
        final StandardConnectorRepository repository = new StandardConnectorRepository();

        final ConnectorNode connector1 = mock(ConnectorNode.class);
        final ConnectorNode connector2 = mock(ConnectorNode.class);
        when(connector1.getIdentifier()).thenReturn("same-id");
        when(connector2.getIdentifier()).thenReturn("same-id");

        repository.addConnector(connector1);
        repository.addConnector(connector2);

        final List<ConnectorNode> connectors = repository.getConnectors(ConnectorSyncMode.SYNC_WITH_PROVIDER);
        assertEquals(1, connectors.size());
        assertEquals(connector2, repository.getConnector("same-id", ConnectorSyncMode.SYNC_WITH_PROVIDER));
    }

    @Test
    public void testDiscardWorkingConfigurationPreservesWorkingAssets() {
        final String connectorId = "test-connector";
        final String activeAssetId = "active-asset-id";
        final String workingAssetId = "working-asset-id";
        final String unreferencedAssetId = "unreferenced-asset-id";

        final StandardConnectorRepository repository = new StandardConnectorRepository();

        final AssetManager assetManager = mock(AssetManager.class);
        final ConnectorRepositoryInitializationContext initContext = mock(ConnectorRepositoryInitializationContext.class);
        when(initContext.getExtensionManager()).thenReturn(mock(ExtensionManager.class));
        when(initContext.getAssetManager()).thenReturn(assetManager);
        repository.initialize(initContext);

        final Asset activeAsset = mock(Asset.class);
        when(activeAsset.getIdentifier()).thenReturn(activeAssetId);
        when(activeAsset.getName()).thenReturn("active-asset.jar");

        final Asset workingAsset = mock(Asset.class);
        when(workingAsset.getIdentifier()).thenReturn(workingAssetId);
        when(workingAsset.getName()).thenReturn("working-asset.jar");

        final Asset unreferencedAsset = mock(Asset.class);
        when(unreferencedAsset.getIdentifier()).thenReturn(unreferencedAssetId);
        when(unreferencedAsset.getName()).thenReturn("unreferenced-asset.jar");

        final MutableConnectorConfigurationContext activeConfigContext = mock(MutableConnectorConfigurationContext.class);
        final StepConfiguration activeStepConfig = new StepConfiguration(
            Map.of("prop1", new AssetReference(Set.of(activeAssetId)))
        );
        final ConnectorConfiguration activeConfig = new ConnectorConfiguration(
            Set.of(new NamedStepConfiguration("step1", activeStepConfig))
        );
        when(activeConfigContext.toConnectorConfiguration()).thenReturn(activeConfig);

        final MutableConnectorConfigurationContext workingConfigContext = mock(MutableConnectorConfigurationContext.class);
        final StepConfiguration workingStepConfig = new StepConfiguration(
            Map.of("prop1", new AssetReference(Set.of(workingAssetId)))
        );
        final ConnectorConfiguration workingConfig = new ConnectorConfiguration(
            Set.of(new NamedStepConfiguration("step1", workingStepConfig))
        );
        when(workingConfigContext.toConnectorConfiguration()).thenReturn(workingConfig);

        final FrameworkFlowContext activeFlowContext = mock(FrameworkFlowContext.class);
        when(activeFlowContext.getConfigurationContext()).thenReturn(activeConfigContext);

        final FrameworkFlowContext workingFlowContext = mock(FrameworkFlowContext.class);
        when(workingFlowContext.getConfigurationContext()).thenReturn(workingConfigContext);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn(connectorId);
        when(connector.getActiveFlowContext()).thenReturn(activeFlowContext);
        when(connector.getWorkingFlowContext()).thenReturn(workingFlowContext);

        when(assetManager.getAssets(connectorId)).thenReturn(List.of(activeAsset, workingAsset, unreferencedAsset));

        repository.addConnector(connector);
        repository.discardWorkingConfiguration(connector);

        verify(assetManager, never()).deleteAsset(activeAssetId);
        verify(assetManager, never()).deleteAsset(workingAssetId);
        verify(assetManager).deleteAsset(unreferencedAssetId);
    }

    @Test
    public void testGetConnectorWithProviderOverridesWorkingConfig() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final MutableConnectorConfigurationContext workingConfigContext = mock(MutableConnectorConfigurationContext.class);
        final ConnectorNode connector = createConnectorNodeWithWorkingConfig("connector-1", "Original Name", workingConfigContext);
        repository.addConnector(connector);

        final ConnectorWorkingConfiguration externalConfig = new ConnectorWorkingConfiguration();
        externalConfig.setName("External Name");
        final VersionedConfigurationStep externalStep = createVersionedStep("step1", Map.of("prop1", createStringLiteralRef("external-value")));
        externalConfig.setWorkingFlowConfiguration(List.of(externalStep));
        when(provider.load("connector-1")).thenReturn(Optional.of(externalConfig));

        final ConnectorNode result = repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertNotNull(result);
        verify(connector).setName("External Name");
        verify(connector).replaceWorkingConfiguration(List.of(externalStep));
        verify(provider, never()).save(anyString(), any(ConnectorWorkingConfiguration.class));
    }

    @Test
    public void testGetConnectorWithProviderReturnsEmpty() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Original Name");
        repository.addConnector(connector);

        when(provider.load("connector-1")).thenReturn(Optional.empty());

        final ConnectorNode result = repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertNotNull(result);
        verify(connector, never()).setName(anyString());
    }

    @Test
    public void testGetConnectorToleratesProviderException() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Original Name");
        repository.addConnector(connector);

        when(provider.load("connector-1")).thenThrow(new ConnectorConfigurationProviderException("Provider failure"));

        // A configuration-load failure on a read must not propagate: the connector must remain readable
        // (and therefore deletable). The node is returned with its existing state untouched -- in particular
        // it is NOT marked invalid, so a transient failure does not leave a healthy connector permanently
        // invalid (markInvalid is not cleared by a subsequent successful read).
        final ConnectorNode result = repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertNotNull(result);
        assertEquals(connector, result);
        verify(connector, never()).markInvalid(anyString(), anyString());
        verify(connector, never()).setName(anyString());
    }

    @Test
    public void testGetConnectorToleratesProviderNormalizationException() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);
        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Original Name");
        repository.restoreConnector(connector);

        final VersionedConfigurationStep externalStep = createVersionedStep(
            "step1", Map.of("Legacy Property", createStringLiteralRef("configured-value")));
        final ConnectorWorkingConfiguration externalConfig = new ConnectorWorkingConfiguration();
        externalConfig.setName("External Name");
        externalConfig.setWorkingFlowConfiguration(List.of(externalStep));
        when(provider.load("connector-1")).thenReturn(Optional.of(externalConfig));
        doThrow(new FlowUpdateException("Migration failed"))
            .when(connector).replaceWorkingConfiguration(List.of(externalStep));

        final ConnectorNode result = repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertEquals(connector, result);
        verify(connector).replaceWorkingConfiguration(List.of(externalStep));
        verify(connector, never()).setName(anyString());
        verify(connector, never()).markInvalid(anyString(), anyString());
    }

    @Test
    public void testGetConnectorAppliesProviderNameWithoutWorkingConfiguration() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);
        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Original Name");
        repository.restoreConnector(connector);

        final ConnectorWorkingConfiguration externalConfig = new ConnectorWorkingConfiguration();
        externalConfig.setName("External Name");
        when(provider.load("connector-1")).thenReturn(Optional.of(externalConfig));

        final ConnectorNode result = repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertEquals(connector, result);
        verify(connector).setName("External Name");
        verify(connector, never()).replaceWorkingConfiguration(any());
    }

    @Test
    public void testGetConnectorsToleratesProviderException() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Original Name");
        repository.addConnector(connector);

        when(provider.load("connector-1")).thenThrow(new ConnectorConfigurationProviderException("Provider failure"));

        final List<ConnectorNode> results = repository.getConnectors(ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertEquals(1, results.size());
        assertTrue(results.contains(connector));
        verify(connector, never()).markInvalid(anyString(), anyString());
        verify(connector, never()).setName(anyString());
    }

    @Test
    public void testAddConnectorPropagatesProviderException() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Original Name");
        when(provider.load("connector-1")).thenThrow(new ConnectorConfigurationProviderException("Provider failure"));

        // Write paths must remain strict: a configuration-load failure during create must propagate so that
        // create/apply-config does not silently proceed on a bad configuration (only reads are made tolerant).
        assertThrows(ConnectorConfigurationProviderException.class, () -> repository.addConnector(connector));
        verify(connector, never()).markInvalid(anyString(), anyString());
    }

    @Test
    public void testAddConnectorPropagatesProviderNormalizationException() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);
        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Original Name");
        final VersionedConfigurationStep externalStep = createVersionedStep(
            "step1", Map.of("Legacy Property", createStringLiteralRef("configured-value")));
        final ConnectorWorkingConfiguration externalConfig = new ConnectorWorkingConfiguration();
        externalConfig.setName("External Name");
        externalConfig.setWorkingFlowConfiguration(List.of(externalStep));
        when(provider.load("connector-1")).thenReturn(Optional.of(externalConfig));
        doThrow(new FlowUpdateException("Migration failed"))
            .when(connector).replaceWorkingConfiguration(List.of(externalStep));

        final ConnectorConfigurationProviderException exception = assertThrows(
            ConnectorConfigurationProviderException.class, () -> repository.addConnector(connector));

        assertInstanceOf(FlowUpdateException.class, exception.getCause());
        assertNull(repository.getConnector("connector-1", ConnectorSyncMode.LOCAL_ONLY));
        verify(connector, never()).setName(anyString());
    }

    @Test
    public void testGetConnectorWithNullProvider() {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Original Name");
        repository.addConnector(connector);

        final ConnectorNode result = repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertNotNull(result);
        verify(connector, never()).setName(anyString());
    }

    @Test
    public void testGetConnectorLocalOnlyDoesNotCallProvider() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Local Name");
        repository.restoreConnector(connector);

        // Restoring the connector sources provider-supplied logging attributes; reset so that the assertions
        // below verify only that the LOCAL_ONLY get path does not consult the provider.
        reset(provider);

        final ConnectorNode result = repository.getConnector("connector-1", ConnectorSyncMode.LOCAL_ONLY);

        assertNotNull(result);
        verifyNoInteractions(provider);
        verify(connector, never()).setName(anyString());

        when(connector.getCurrentState()).thenReturn(ConnectorState.DRAINING);
        reset(provider);
        final ConnectorNode draining = repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertNotNull(draining);
        verifyNoInteractions(provider);
    }

    @Test
    public void testGetConnectorsLocalOnlyDoesNotCallProvider() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector1 = createSimpleConnectorNode("connector-1", "Local Name 1");
        final ConnectorNode connector2 = createSimpleConnectorNode("connector-2", "Local Name 2");
        repository.restoreConnector(connector1);
        repository.restoreConnector(connector2);

        // Restoring the connectors sources provider-supplied logging attributes; reset so that the assertions
        // below verify only that the LOCAL_ONLY get path does not consult the provider.
        reset(provider);

        final List<ConnectorNode> results = repository.getConnectors(ConnectorSyncMode.LOCAL_ONLY);

        assertEquals(2, results.size());
        verifyNoInteractions(provider);
        verify(connector1, never()).setName(anyString());
        verify(connector2, never()).setName(anyString());
    }

    @Test
    public void testGetConnectorsWithProviderOverrides() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final MutableConnectorConfigurationContext workingConfig1 = mock(MutableConnectorConfigurationContext.class);
        final MutableConnectorConfigurationContext workingConfig2 = mock(MutableConnectorConfigurationContext.class);
        final ConnectorNode connector1 = createConnectorNodeWithWorkingConfig("connector-1", "Name 1", workingConfig1);
        final ConnectorNode connector2 = createConnectorNodeWithWorkingConfig("connector-2", "Name 2", workingConfig2);
        repository.addConnector(connector1);
        repository.addConnector(connector2);

        final ConnectorWorkingConfiguration externalConfig1 = new ConnectorWorkingConfiguration();
        externalConfig1.setName("External Name 1");
        externalConfig1.setWorkingFlowConfiguration(List.of());
        when(provider.load("connector-1")).thenReturn(Optional.of(externalConfig1));
        when(provider.load("connector-2")).thenReturn(Optional.empty());

        final List<ConnectorNode> results = repository.getConnectors(ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertEquals(2, results.size());
        verify(connector1).setName("External Name 1");
        verify(connector2, never()).setName(anyString());
    }

    @Test
    public void testConfigureConnectorSavesToProviderBeforeModifyingNode() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getConfigurationSteps()).thenReturn(List.of(declaredConfigurationStep("step1", "prop1")));
        repository.addConnector(connector);

        when(provider.load("connector-1")).thenReturn(Optional.empty());

        final StepConfiguration incomingConfig = new StepConfiguration(Map.of("prop1", new StringLiteralValue("new-value")));
        repository.configureConnector(connector, "step1", incomingConfig);

        final ArgumentCaptor<ConnectorWorkingConfiguration> configCaptor = ArgumentCaptor.forClass(ConnectorWorkingConfiguration.class);
        verify(provider).save(eq("connector-1"), configCaptor.capture());

        final ConnectorWorkingConfiguration savedConfig = configCaptor.getValue();
        assertNotNull(savedConfig);
        assertEquals("Test Connector", savedConfig.getName());

        final List<VersionedConfigurationStep> savedSteps = savedConfig.getWorkingFlowConfiguration();
        assertNotNull(savedSteps);
        final VersionedConfigurationStep savedStep = savedSteps.stream()
            .filter(s -> "step1".equals(s.getName())).findFirst().orElse(null);
        assertNotNull(savedStep);
        assertEquals("STRING_LITERAL", savedStep.getProperties().get("prop1").getValueType());
        assertEquals("new-value", savedStep.getProperties().get("prop1").getValue());

        verify(connector).setConfiguration("step1", incomingConfig);
    }

    @Test
    public void testConfigureConnectorProviderSaveFailsDoesNotModifyNode() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getConfigurationSteps()).thenReturn(List.of(declaredConfigurationStep("step1", "prop1")));
        repository.addConnector(connector);

        when(provider.load("connector-1")).thenReturn(Optional.empty());
        doThrow(new RuntimeException("Save failed")).when(provider).save(anyString(), any(ConnectorWorkingConfiguration.class));

        final StepConfiguration incomingConfig = new StepConfiguration(Map.of("prop1", new StringLiteralValue("new-value")));

        assertThrows(RuntimeException.class, () -> repository.configureConnector(connector, "step1", incomingConfig));

        verify(connector, never()).setConfiguration(anyString(), any(StepConfiguration.class));
    }

    @Test
    public void testConfigureConnectorMigrationFailureDoesNotSaveOrModifyNode() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final VersionedConfigurationStep persistedStep = createVersionedStep("step1",
            Map.of("Legacy Property", createStringLiteralRef("configured-value")));
        final ConnectorWorkingConfiguration providerConfig = new ConnectorWorkingConfiguration();
        providerConfig.setWorkingFlowConfiguration(List.of(persistedStep));
        when(provider.load("connector-1")).thenReturn(Optional.of(providerConfig));
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.migrateConfiguration(List.of(persistedStep))).thenThrow(new IllegalStateException("Migration failed"));
        repository.restoreConnector(connector);
        final StepConfiguration incomingConfig =
            new StepConfiguration(Map.of("Current Property", new StringLiteralValue("new-value")));

        assertThrows(IllegalStateException.class,
            () -> repository.configureConnector(connector, "step1", incomingConfig));

        verify(provider, never()).save(anyString(), any(ConnectorWorkingConfiguration.class));
        verify(connector, never()).setConfiguration(anyString(), any(StepConfiguration.class));
    }

    @Test
    public void testConfigureConnectorMergesPartialStepConfig() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getConfigurationSteps()).thenReturn(List.of(declaredConfigurationStep("step1", "propA", "propB", "propC")));
        repository.addConnector(connector);

        final VersionedConfigurationStep existingStep = createVersionedStep("step1",
            Map.of("propA", createStringLiteralRef("old-A"), "propB", createStringLiteralRef("old-B")));
        final ConnectorWorkingConfiguration existingConfig = new ConnectorWorkingConfiguration();
        existingConfig.setName("Test Connector");
        existingConfig.setWorkingFlowConfiguration(new ArrayList<>(List.of(existingStep)));
        when(provider.load("connector-1")).thenReturn(Optional.of(existingConfig));

        final Map<String, ConnectorValueReference> incomingProps = new HashMap<>();
        incomingProps.put("propA", new StringLiteralValue("new-A"));
        incomingProps.put("propC", new StringLiteralValue("new-C"));
        final StepConfiguration incomingConfig = new StepConfiguration(incomingProps);

        repository.configureConnector(connector, "step1", incomingConfig);

        final ArgumentCaptor<ConnectorWorkingConfiguration> configCaptor = ArgumentCaptor.forClass(ConnectorWorkingConfiguration.class);
        verify(provider).save(eq("connector-1"), configCaptor.capture());

        final ConnectorWorkingConfiguration savedConfig = configCaptor.getValue();
        final VersionedConfigurationStep savedStep = savedConfig.getWorkingFlowConfiguration().stream()
            .filter(s -> "step1".equals(s.getName())).findFirst().orElse(null);
        assertNotNull(savedStep);

        final Map<String, VersionedConnectorValueReference> savedProps = savedStep.getProperties();
        assertEquals("new-A", savedProps.get("propA").getValue());
        assertEquals("old-B", savedProps.get("propB").getValue());
        assertEquals("new-C", savedProps.get("propC").getValue());

        verify(connector).setConfiguration("step1", incomingConfig);
    }

    @Test
    public void testConfigureConnectorDropsUndeclaredExternalProperties() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getConfigurationSteps()).thenReturn(List.of(declaredConfigurationStep("step1", "propA", "propC")));
        repository.addConnector(connector);

        final VersionedConfigurationStep existingStep = createVersionedStep("step1",
            Map.of("propA", createStringLiteralRef("old-A"), "propB", createStringLiteralRef("old-B"), "propC", createStringLiteralRef("old-C")));
        final VersionedConfigurationStep undeclaredStep = createVersionedStep("legacy",
            Map.of("obsolete", createStringLiteralRef("gone")));
        final ConnectorWorkingConfiguration existingConfig = new ConnectorWorkingConfiguration();
        existingConfig.setName("Test Connector");
        existingConfig.setWorkingFlowConfiguration(new ArrayList<>(List.of(existingStep, undeclaredStep)));
        when(provider.load("connector-1")).thenReturn(Optional.of(existingConfig));

        final Map<String, ConnectorValueReference> incomingProps = new HashMap<>();
        incomingProps.put("propA", new StringLiteralValue("new-A"));
        incomingProps.put("propD", new StringLiteralValue("not-declared"));
        final StepConfiguration incomingConfig = new StepConfiguration(incomingProps);

        repository.configureConnector(connector, "step1", incomingConfig);

        final ArgumentCaptor<ConnectorWorkingConfiguration> configCaptor = ArgumentCaptor.forClass(ConnectorWorkingConfiguration.class);
        verify(provider).save(eq("connector-1"), configCaptor.capture());

        final ConnectorWorkingConfiguration savedConfig = configCaptor.getValue();
        assertEquals(1, savedConfig.getWorkingFlowConfiguration().size());
        final VersionedConfigurationStep savedStep = savedConfig.getWorkingFlowConfiguration().getFirst();
        assertEquals("step1", savedStep.getName());

        final Map<String, VersionedConnectorValueReference> savedProps = savedStep.getProperties();
        assertEquals("new-A", savedProps.get("propA").getValue());
        assertEquals("old-C", savedProps.get("propC").getValue());
        assertFalse(savedProps.containsKey("propB"));
        assertFalse(savedProps.containsKey("propD"));
    }

    @Test
    public void testDiscardWorkingConfigurationCallsProviderDiscard() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        repository.addConnector(connector);

        repository.discardWorkingConfiguration(connector);

        verify(provider).discard("connector-1");
        verify(provider, never()).save(anyString(), any(ConnectorWorkingConfiguration.class));
        verify(connector).discardWorkingConfiguration();
    }

    @Test
    public void testDiscardWorkingConfigurationProviderThrowsException() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        repository.addConnector(connector);

        doThrow(new ConnectorConfigurationProviderException("Discard failed")).when(provider).discard("connector-1");

        assertThrows(ConnectorConfigurationProviderException.class, () -> repository.discardWorkingConfiguration(connector));
    }

    @Test
    public void testRemoveConnectorCallsProviderDelete() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final Connector mockConnector = mock(Connector.class);
        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getConnector()).thenReturn(mockConnector);
        repository.addConnector(connector);

        repository.removeConnector("connector-1");

        verify(provider).delete("connector-1");
    }

    @Test
    public void testRemoveConnectorProviderThrowsException() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final Connector mockConnector = mock(Connector.class);
        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getConnector()).thenReturn(mockConnector);
        repository.addConnector(connector);

        doThrow(new ConnectorConfigurationProviderException("Delete failed")).when(provider).delete("connector-1");

        assertThrows(ConnectorConfigurationProviderException.class, () -> repository.removeConnector("connector-1"));
    }

    @Test
    public void testUpdateConnectorSavesNameToProvider() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Old Name");
        repository.addConnector(connector);

        repository.updateConnector(connector, "New Name");

        final ArgumentCaptor<ConnectorWorkingConfiguration> configCaptor = ArgumentCaptor.forClass(ConnectorWorkingConfiguration.class);
        verify(provider).save(eq("connector-1"), configCaptor.capture());
        assertEquals("New Name", configCaptor.getValue().getName());

        verify(connector).setName("New Name");
    }

    @Test
    public void testUpdateConnectorMigratesProviderConfigurationBeforeSavingName() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final VersionedConfigurationStep persistedStep = createVersionedStep("settings",
            Map.of("Legacy Property", createStringLiteralRef("configured-value")));
        final VersionedConfigurationStep migratedStep = createVersionedStep("settings",
            Map.of("Current Property", createStringLiteralRef("configured-value")));
        final ConnectorWorkingConfiguration providerConfig = new ConnectorWorkingConfiguration();
        providerConfig.setName("Old Name");
        providerConfig.setWorkingFlowConfiguration(List.of(persistedStep));
        when(provider.load("connector-1")).thenReturn(Optional.of(providerConfig));
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Old Name");
        when(connector.migrateConfiguration(List.of(persistedStep))).thenReturn(List.of(migratedStep));
        repository.restoreConnector(connector);

        repository.updateConnector(connector, "New Name");

        final ArgumentCaptor<ConnectorWorkingConfiguration> configCaptor = ArgumentCaptor.forClass(ConnectorWorkingConfiguration.class);
        verify(provider).save(eq("connector-1"), configCaptor.capture());
        assertEquals("New Name", configCaptor.getValue().getName());
        final VersionedConfigurationStep savedStep = configCaptor.getValue().getWorkingFlowConfiguration().getFirst();
        assertEquals(Set.of("Current Property"), savedStep.getProperties().keySet());
        assertEquals("configured-value", savedStep.getProperties().get("Current Property").getValue());
    }

    @Test
    public void testUpdateGhostConnectorPreservesProviderConfigurationWhenSavingName() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final VersionedConfigurationStep persistedStep = createVersionedStep("settings",
            Map.of("Unknown Property", createStringLiteralRef("configured-value")));
        final ConnectorWorkingConfiguration providerConfig = new ConnectorWorkingConfiguration();
        providerConfig.setName("Old Name");
        providerConfig.setWorkingFlowConfiguration(List.of(persistedStep));
        when(provider.load("connector-1")).thenReturn(Optional.of(providerConfig));
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final GhostConnector ghostConnector = new GhostConnector(
            "connector-1", "org.example.MissingConnector", new IllegalStateException("Missing extension"));
        final StandardConnectorNode connectorNode = createRealConnectorNode("connector-1", ghostConnector);
        repository.restoreConnector(connectorNode);

        repository.updateConnector(connectorNode, "New Name");

        final ArgumentCaptor<ConnectorWorkingConfiguration> configCaptor = ArgumentCaptor.forClass(ConnectorWorkingConfiguration.class);
        verify(provider).save(eq("connector-1"), configCaptor.capture());
        assertEquals("New Name", configCaptor.getValue().getName());
        final VersionedConfigurationStep savedStep = configCaptor.getValue().getWorkingFlowConfiguration().getFirst();
        assertEquals(Set.of("Unknown Property"), savedStep.getProperties().keySet());
        assertEquals("configured-value", savedStep.getProperties().get("Unknown Property").getValue());
    }

    @Test
    public void testInheritConfigurationDoesNotCallProvider() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        when(provider.load("connector-1")).thenReturn(Optional.empty());

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        repository.addConnector(connector);

        // Reset interactions so we can verify that inheritConfiguration itself does not call the provider
        reset(provider);

        repository.inheritConfiguration(connector, List.of(), List.of(), null);

        verifyNoInteractions(provider);
    }

    @Test
    public void testVerifyCreateWithExistingConnectorThrows() {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Test Connector");
        repository.addConnector(connector);

        assertThrows(IllegalStateException.class, () -> repository.verifyCreate("connector-1"));
    }

    @Test
    public void testVerifyCreateWithNewConnectorSucceeds() {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        repository.verifyCreate("connector-1");
    }

    @Test
    public void testVerifyCreateDelegatesToProvider() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        repository.verifyCreate("connector-1");

        verify(provider).verifyCreate("connector-1");
    }

    @Test
    public void testVerifyCreateProviderRejectsThrows() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        doThrow(new ConnectorConfigurationProviderException("Create not supported")).when(provider).verifyCreate("connector-1");

        assertThrows(ConnectorConfigurationProviderException.class, () -> repository.verifyCreate("connector-1"));
    }

    @Test
    public void testVerifyEnterTroubleshootingDelegatesToConnectorAndProvider() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        repository.restoreConnector(connector);

        repository.verifyEnterTroubleshooting(connector);

        verify(connector).verifyCanEnterTroubleshooting();
        verify(provider).verifyEnterTroubleshooting("connector-1");
    }

    @Test
    public void testVerifyEnterTroubleshootingWithoutProvider() {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        repository.restoreConnector(connector);

        repository.verifyEnterTroubleshooting(connector);

        verify(connector).verifyCanEnterTroubleshooting();
    }

    @Test
    public void testVerifyEnterTroubleshootingProviderVetoThrows() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        repository.restoreConnector(connector);

        doThrow(new IllegalStateException("External system does not permit troubleshooting at this time"))
                .when(provider).verifyEnterTroubleshooting("connector-1");

        final IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> repository.verifyEnterTroubleshooting(connector));
        assertEquals("External system does not permit troubleshooting at this time", thrown.getMessage());

        verify(connector).verifyCanEnterTroubleshooting();
    }

    @Test
    public void testVerifyEnterTroubleshootingConnectorVetoDoesNotCallProvider() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        doThrow(new IllegalStateException("Connector is currently UPDATING"))
                .when(connector).verifyCanEnterTroubleshooting();
        repository.restoreConnector(connector);

        assertThrows(IllegalStateException.class, () -> repository.verifyEnterTroubleshooting(connector));
        verify(provider, never()).verifyEnterTroubleshooting(anyString());
    }

    @Test
    public void testEnterTroubleshootingInvokesVerifyThenTransition() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        repository.restoreConnector(connector);

        repository.enterTroubleshooting(connector);

        verify(connector).verifyCanEnterTroubleshooting();
        verify(provider).verifyEnterTroubleshooting("connector-1");
        verify(connector).enterTroubleshooting();
    }

    @Test
    public void testVerifyCreateExistingConnectorDoesNotCallProvider() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        when(provider.load("connector-1")).thenReturn(Optional.empty());

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Test Connector");
        repository.addConnector(connector);

        assertThrows(IllegalStateException.class, () -> repository.verifyCreate("connector-1"));
        verify(provider, never()).verifyCreate(anyString());
    }

    // --- Asset Lifecycle Tests ---

    @Test
    public void testStoreAssetDelegatesToProviderAndReturnsStoredAsset() throws IOException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(provider, assetManager);

        final Asset storedAsset = mock(Asset.class);
        when(storedAsset.getIdentifier()).thenReturn("nifi-uuid-1");
        // After the provider stores the asset locally, the framework retrieves it via getAsset()
        when(assetManager.getAsset("nifi-uuid-1")).thenReturn(Optional.of(storedAsset));

        final InputStream content = new ByteArrayInputStream("test-content".getBytes());
        final Asset result = repository.storeAsset("connector-1", "nifi-uuid-1", "driver.jar", content);

        assertNotNull(result);
        assertEquals("nifi-uuid-1", result.getIdentifier());
        // Provider handles both local storage and external upload -- no direct assetManager.saveAsset() call
        verify(provider).storeAsset(eq("connector-1"), eq("nifi-uuid-1"), eq("driver.jar"), any(InputStream.class));
        verify(assetManager, never()).saveAsset(any(), any(), any(), any());
    }

    @Test
    public void testStoreAssetWrapsProviderFailureAsIOException() throws IOException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(provider, assetManager);

        doThrow(new RuntimeException("Provider upload failed"))
                .when(provider).storeAsset(eq("connector-1"), eq("nifi-uuid-1"), eq("driver.jar"), any(InputStream.class));

        final InputStream content = new ByteArrayInputStream("test-content".getBytes());
        assertThrows(IOException.class, () -> repository.storeAsset("connector-1", "nifi-uuid-1", "driver.jar", content));

        // Rollback of local storage is the provider's responsibility; the framework does not call deleteAsset
        verify(assetManager, never()).deleteAsset(anyString());
    }

    @Test
    public void testStoreAssetWithoutProviderDelegatesToAssetManagerOnly() throws IOException {
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        final Asset localAsset = mock(Asset.class);
        when(localAsset.getIdentifier()).thenReturn("nifi-uuid-1");
        when(assetManager.saveAsset(eq("connector-1"), eq("nifi-uuid-1"), eq("driver.jar"), any(InputStream.class)))
                .thenReturn(localAsset);

        final Asset result = repository.storeAsset("connector-1", "nifi-uuid-1", "driver.jar",
                new ByteArrayInputStream("content".getBytes()));
        assertNotNull(result);
        verify(assetManager).saveAsset(eq("connector-1"), eq("nifi-uuid-1"), eq("driver.jar"), any(InputStream.class));
    }

    @Test
    public void testGetAssetDelegatesToAssetManager() {
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        final Asset mockAsset = mock(Asset.class);
        when(mockAsset.getIdentifier()).thenReturn("asset-1");
        when(assetManager.getAsset("asset-1")).thenReturn(Optional.of(mockAsset));

        final Optional<Asset> result = repository.getAsset("asset-1");
        assertTrue(result.isPresent());
        assertEquals("asset-1", result.get().getIdentifier());
    }

    @Test
    public void testGetAssetsDelegatesToAssetManager() {
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        final Asset asset1 = mock(Asset.class);
        final Asset asset2 = mock(Asset.class);
        when(assetManager.getAssets("connector-1")).thenReturn(List.of(asset1, asset2));

        final List<Asset> result = repository.getAssets("connector-1");
        assertEquals(2, result.size());
    }

    @Test
    public void testDeleteAssetsDelegatesToProviderByNifiUuid() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(provider, assetManager);

        final Asset asset = mock(Asset.class);
        when(asset.getIdentifier()).thenReturn("nifi-uuid-1");
        when(assetManager.getAssets("connector-1")).thenReturn(List.of(asset));

        repository.deleteAssets("connector-1");

        // Provider receives NiFi UUID; provider handles external cleanup and local deletion
        verify(provider).deleteAsset("connector-1", "nifi-uuid-1");
        verify(assetManager, never()).deleteAsset(anyString());
    }

    @Test
    public void testDeleteAssetsWithoutProviderDelegatesToAssetManager() {
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        final Asset asset = mock(Asset.class);
        when(asset.getIdentifier()).thenReturn("nifi-uuid-1");
        when(assetManager.getAssets("connector-1")).thenReturn(List.of(asset));

        repository.deleteAssets("connector-1");

        verify(assetManager).deleteAsset("nifi-uuid-1");
    }

    @Test
    public void testSyncFromProviderAppliesNifiUuidsDirectly() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final MutableConnectorConfigurationContext workingConfigContext = mock(MutableConnectorConfigurationContext.class);
        final ConnectorNode connector = createConnectorNodeWithWorkingConfig("connector-1", "Test Connector", workingConfigContext);
        repository.addConnector(connector);

        // Provider returns config with NiFi UUIDs (no translation needed in framework)
        final VersionedConnectorValueReference assetRef = new VersionedConnectorValueReference();
        assetRef.setValueType("ASSET_REFERENCE");
        assetRef.setAssetIds(Set.of("nifi-uuid-from-provider"));
        final VersionedConfigurationStep step = createVersionedStep("step1", Map.of("driver", assetRef));

        final ConnectorWorkingConfiguration config = new ConnectorWorkingConfiguration();
        config.setName("Test Connector");
        config.setWorkingFlowConfiguration(List.of(step));
        when(provider.load("connector-1")).thenReturn(Optional.of(config));

        repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER);

        // Working config is replaced with NiFi UUIDs as-is -- no translation in the repository
        verify(connector).replaceWorkingConfiguration(List.of(step));
    }

    @Test
    public void testGetConnectorTriggersOnConfigurationStepConfiguredWhenValuesChange() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final TrackingConnector trackingConnector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createRealConnectorNode("connector-1", trackingConnector);
        seedWorkingConfiguration(connectorNode, "step1", Map.of("prop1", "initial-value"));
        repository.restoreConnector(connectorNode);

        trackingConnector.reset();

        final VersionedConfigurationStep externalStep = createVersionedStep("step1",
                Map.of("prop1", createStringLiteralRef("updated-value")));
        final ConnectorWorkingConfiguration externalConfig = new ConnectorWorkingConfiguration();
        externalConfig.setName("connector-1");
        externalConfig.setWorkingFlowConfiguration(List.of(externalStep));
        when(provider.load("connector-1")).thenReturn(Optional.of(externalConfig));

        final ConnectorNode result = repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertNotNull(result);
        assertTrue(trackingConnector.wasOnStepConfiguredCalled("step1"));
    }

    @Test
    public void testGetConnectorDoesNotTriggerOnConfigurationStepConfiguredWhenValuesUnchanged() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final TrackingConnector trackingConnector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createRealConnectorNode("connector-1", trackingConnector);
        seedWorkingConfiguration(connectorNode, "step1", Map.of("prop1", "same-value"));
        repository.restoreConnector(connectorNode);

        trackingConnector.reset();

        final VersionedConfigurationStep externalStep = createVersionedStep("step1",
                Map.of("prop1", createStringLiteralRef("same-value")));
        final ConnectorWorkingConfiguration externalConfig = new ConnectorWorkingConfiguration();
        externalConfig.setName("connector-1");
        externalConfig.setWorkingFlowConfiguration(List.of(externalStep));
        when(provider.load("connector-1")).thenReturn(Optional.of(externalConfig));

        final ConnectorNode result = repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertNotNull(result);
        assertFalse(trackingConnector.wasOnStepConfiguredCalled("step1"));
    }

    @Test
    public void testGetConnectorContinuesWhenWorkingConfigurationReplacementFails() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        repository.addConnector(connector);

        final VersionedConfigurationStep stepOne = createVersionedStep("step1",
                Map.of("prop1", createStringLiteralRef("value1")));
        final VersionedConfigurationStep stepTwo = createVersionedStep("step2",
                Map.of("prop2", createStringLiteralRef("value2")));
        final List<VersionedConfigurationStep> steps = List.of(stepOne, stepTwo);
        doThrow(new FlowUpdateException("Simulated replacement failure"))
                .when(connector).replaceWorkingConfiguration(steps);
        final ConnectorWorkingConfiguration externalConfig = new ConnectorWorkingConfiguration();
        externalConfig.setName("connector-1");
        externalConfig.setWorkingFlowConfiguration(steps);
        when(provider.load("connector-1")).thenReturn(Optional.of(externalConfig));

        final ConnectorNode result = repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER);

        assertNotNull(result);
        verify(connector).replaceWorkingConfiguration(steps);
    }

    @Test
    public void testSyncAssetsFromProviderCallsSyncAssetsThenReloads() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final MutableConnectorConfigurationContext workingConfigContext = mock(MutableConnectorConfigurationContext.class);
        final ConnectorNode connector = createConnectorNodeWithWorkingConfig("connector-1", "Test Connector", workingConfigContext);
        repository.addConnector(connector);

        final ConnectorWorkingConfiguration config = new ConnectorWorkingConfiguration();
        config.setName("Test Connector");
        config.setWorkingFlowConfiguration(List.of());
        when(provider.load("connector-1")).thenReturn(Optional.of(config));

        repository.syncAssetsFromProvider(connector);

        // Step 1: provider.syncAssets() called
        verify(provider).syncAssets("connector-1");
        // Step 2: provider.load() called to reload updated config (may also have been called during addConnector)
        verify(provider, atLeastOnce()).load("connector-1");
    }

    @Test
    public void testSyncAssetsFromProviderNoOpWithoutProvider() {
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Test");
        repository.addConnector(connector);

        repository.syncAssetsFromProvider(connector);

        verifyNoInteractions(assetManager);
    }

    @Test
    public void testCleanUpAssetsWaitsForAssetSyncInProgress() throws Exception {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(provider, assetManager);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        repository.restoreConnector(connector);

        // The sync has downloaded an Asset that no configuration references yet, because it has not loaded the
        // configuration that references it. Cleanup run in that window would delete it.
        final Asset syncedAsset = mock(Asset.class);
        when(syncedAsset.getIdentifier()).thenReturn("synced-asset");
        when(syncedAsset.getName()).thenReturn("driver.jar");
        when(assetManager.getAssets("connector-1")).thenReturn(List.of(syncedAsset));

        final CountDownLatch assetsDownloaded = new CountDownLatch(1);
        final CountDownLatch releaseSync = new CountDownLatch(1);
        doAnswer(invocation -> {
            assetsDownloaded.countDown();
            releaseSync.await(5, TimeUnit.SECONDS);
            return null;
        }).when(provider).syncAssets("connector-1");

        final CompletableFuture<Void> sync = CompletableFuture.runAsync(() -> repository.syncAssetsFromProvider(connector));
        assertTrue(assetsDownloaded.await(5, TimeUnit.SECONDS));

        final CompletableFuture<Void> discard = CompletableFuture.runAsync(() -> repository.discardWorkingConfiguration(connector));
        assertThrows(TimeoutException.class, () -> discard.get(500, TimeUnit.MILLISECONDS));
        verify(provider, never()).deleteAsset(anyString(), anyString());

        releaseSync.countDown();
        sync.get(5, TimeUnit.SECONDS);
        discard.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void testCleanUpAssetsCallsProviderDeleteForUnreferencedAssets() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(provider, assetManager);

        final String connectorId = "connector-1";
        final String referencedAssetId = "referenced-uuid";
        final String unreferencedAssetId = "unreferenced-uuid";

        final Asset referencedAsset = mock(Asset.class);
        when(referencedAsset.getIdentifier()).thenReturn(referencedAssetId);
        when(referencedAsset.getName()).thenReturn("referenced.jar");

        final Asset unreferencedAsset = mock(Asset.class);
        when(unreferencedAsset.getIdentifier()).thenReturn(unreferencedAssetId);
        when(unreferencedAsset.getName()).thenReturn("unreferenced.jar");

        final MutableConnectorConfigurationContext activeConfigContext = mock(MutableConnectorConfigurationContext.class);
        final ConnectorConfiguration activeConfig = new ConnectorConfiguration(Set.of(
            new NamedStepConfiguration("step1", new StepConfiguration(
                Map.of("prop", new AssetReference(Set.of(referencedAssetId)))))
        ));
        when(activeConfigContext.toConnectorConfiguration()).thenReturn(activeConfig);
        final FrameworkFlowContext activeFlowContext = mock(FrameworkFlowContext.class);
        when(activeFlowContext.getConfigurationContext()).thenReturn(activeConfigContext);

        final MutableConnectorConfigurationContext workingConfigContext = mock(MutableConnectorConfigurationContext.class);
        final ConnectorConfiguration workingConfig = new ConnectorConfiguration(Set.of());
        when(workingConfigContext.toConnectorConfiguration()).thenReturn(workingConfig);
        final FrameworkFlowContext workingFlowContext = mock(FrameworkFlowContext.class);
        when(workingFlowContext.getConfigurationContext()).thenReturn(workingConfigContext);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn(connectorId);
        when(connector.getActiveFlowContext()).thenReturn(activeFlowContext);
        when(connector.getWorkingFlowContext()).thenReturn(workingFlowContext);

        when(assetManager.getAssets(connectorId)).thenReturn(List.of(referencedAsset, unreferencedAsset));
        when(provider.load(connectorId)).thenReturn(Optional.empty());
        repository.addConnector(connector);

        repository.discardWorkingConfiguration(connector);

        // Provider.deleteAsset called with NiFi UUID for unreferenced asset
        verify(provider).deleteAsset(connectorId, unreferencedAssetId);
        // Referenced asset is not deleted
        verify(provider, never()).deleteAsset(connectorId, referencedAssetId);
        // AssetManager.deleteAsset NOT called directly since provider handles local deletion
        verify(assetManager, never()).deleteAsset(anyString());
    }

    @Test
    public void testInheritConfigurationFailureCallsAbortUpdateAndMarkInvalid() throws FlowUpdateException {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        doThrow(new FlowUpdateException("Simulated failure"))
            .when(connector).inheritConfiguration(any(), any(), any());

        repository.addConnector(connector);

        assertThrows(FlowUpdateException.class, () -> repository.inheritConfiguration(connector, List.of(), List.of(), null));

        verify(connector).abortUpdate(any(FlowUpdateException.class));
        verify(connector).markInvalid(eq("Flow Update Failure"), eq("The flow could not be updated: Simulated failure"));
    }

    @Test
    public void testApplyUpdatePropagatesProviderNormalizationFailureBeforeLifecycleTransition() throws FlowUpdateException, IOException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);
        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Original Name");
        final ConnectorUpdateContext updateContext = mock(ConnectorUpdateContext.class);
        final VersionedConfigurationStep externalStep = createVersionedStep(
            "step1", Map.of("Legacy Property", createStringLiteralRef("configured-value")));
        final ConnectorWorkingConfiguration externalConfig = new ConnectorWorkingConfiguration();
        externalConfig.setName("External Name");
        externalConfig.setWorkingFlowConfiguration(List.of(externalStep));
        when(provider.shouldApplyUpdate("connector-1")).thenReturn(true);
        when(provider.load("connector-1")).thenReturn(Optional.of(externalConfig));
        doThrow(new FlowUpdateException("Migration failed"))
            .when(connector).replaceWorkingConfiguration(List.of(externalStep));
        repository.restoreConnector(connector);

        final ConnectorConfigurationProviderException exception = assertThrows(
            ConnectorConfigurationProviderException.class, () -> repository.applyUpdate(connector, updateContext));

        assertInstanceOf(FlowUpdateException.class, exception.getCause());
        verify(provider).syncAssets("connector-1");
        verify(connector, never()).setName(anyString());
        verify(connector, never()).transitionStateForUpdating();
        verify(connector, never()).prepareForUpdate();
        verify(connector, never()).applyUpdate();
        verify(connector, never()).abortUpdate(any());
        verify(updateContext, never()).saveFlow();
    }

    @Test
    public void testApplyUpdateFailureCallsAbortUpdateButNotMarkInvalid() throws FlowUpdateException {
        final AssetManager assetManager = mock(AssetManager.class);
        when(assetManager.getAssets("connector-1")).thenReturn(List.of());
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getDesiredState()).thenReturn(ConnectorState.STOPPED);
        doThrow(new FlowUpdateException("Simulated failure"))
            .when(connector).prepareForUpdate();

        repository.addConnector(connector);

        repository.applyUpdate(connector, mock(ConnectorUpdateContext.class));

        verify(connector, timeout(5000)).abortUpdate(any(FlowUpdateException.class));
        verify(connector, never()).markInvalid(anyString(), anyString());
    }

    @Test
    public void testApplyUpdateAbortsWhenClusterStateRepeatedlyUnavailable() throws Exception {
        final StandardConnectorRepository repository = new StandardConnectorRepository();
        final ConnectorRepositoryInitializationContext initContext = mock(ConnectorRepositoryInitializationContext.class);
        when(initContext.getFlowManager()).thenReturn(mock(FlowManager.class));
        when(initContext.getExtensionManager()).thenReturn(mock(ExtensionManager.class));

        final AssetManager assetManager = mock(AssetManager.class);
        when(assetManager.getAssets("connector-1")).thenReturn(List.of());
        when(initContext.getAssetManager()).thenReturn(assetManager);

        final ConnectorRequestReplicator requestReplicator = mock(ConnectorRequestReplicator.class);
        when(requestReplicator.getState(anyString())).thenThrow(new IOException("cluster state unavailable"));
        when(initContext.getRequestReplicator()).thenReturn(requestReplicator);
        repository.initialize(initContext);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getDesiredState()).thenReturn(ConnectorState.STOPPED);
        repository.addConnector(connector);

        repository.applyUpdate(connector, mock(ConnectorUpdateContext.class));

        // An inability to read cluster state must abort the update rather than retry indefinitely. The IOException
        // propagates out of waitForState and is handed to abortUpdate, rather than being swallowed by a retry loop.
        verify(connector, timeout(5000)).abortUpdate(any(IOException.class));
    }

    @Test
    public void testApplyUpdateInTroubleshootingThrowsBeforeProviderConsultation() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.TROUBLESHOOTING);
        repository.restoreConnector(connector);

        final IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> repository.applyUpdate(connector, mock(ConnectorUpdateContext.class)));
        assertTrue(thrown.getMessage().contains("Troubleshooting"),
                "Exception message should reference Troubleshooting: " + thrown.getMessage());

        // Provider must not be consulted; allowing shouldApplyUpdate to silently veto would let the framework return
        // success while the Connector was still in Troubleshooting.
        verify(provider, never()).shouldApplyUpdate(anyString());
        verify(connector, never()).transitionStateForUpdating();
    }

    @ParameterizedTest
    @EnumSource(value = ConnectorState.class, names = {"PREPARING_FOR_UPDATE", "UPDATING", "DRAINING"})
    public void testApplyUpdateWhileUpdateInProgressThrowsBeforeProviderConsultation(final ConnectorState inProgressState) {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(inProgressState);
        repository.restoreConnector(connector);

        assertThrows(IllegalStateException.class, () -> repository.verifyApplyUpdate(connector));
        assertThrows(IllegalStateException.class, () -> repository.applyUpdate(connector, mock(ConnectorUpdateContext.class)));

        verify(provider, never()).shouldApplyUpdate(anyString());
        verify(provider, never()).syncAssets(anyString());
        verify(connector, never()).transitionStateForUpdating();
    }

    @Test
    public void testApplyUpdateRejectedWhileEarlierUpdateTaskIsRunning() throws Exception {
        final AssetManager assetManager = mock(AssetManager.class);
        when(assetManager.getAssets("connector-1")).thenReturn(List.of());
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        // The mock never leaves its stubbed state, so the update task in flight is the only sign of the first update.
        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.RUNNING);
        when(connector.getDesiredState()).thenReturn(ConnectorState.RUNNING);
        final CountDownLatch updateTaskStarted = new CountDownLatch(1);
        final CountDownLatch releaseUpdateTask = new CountDownLatch(1);
        doAnswer(invocation -> {
            updateTaskStarted.countDown();
            releaseUpdateTask.await(5, TimeUnit.SECONDS);
            throw new FlowUpdateException("Simulated failure after the second apply was attempted");
        }).when(connector).prepareForUpdate();
        repository.addConnector(connector);

        repository.applyUpdate(connector, mock(ConnectorUpdateContext.class));
        assertTrue(updateTaskStarted.await(5, TimeUnit.SECONDS));

        assertThrows(IllegalStateException.class, () -> repository.verifyApplyUpdate(connector));
        assertThrows(IllegalStateException.class, () -> repository.applyUpdate(connector, mock(ConnectorUpdateContext.class)));
        verify(connector, times(1)).transitionStateForUpdating();

        releaseUpdateTask.countDown();
        verify(connector, timeout(5000)).abortUpdate(any(FlowUpdateException.class));

        // Once the first update task has finished, a new apply is accepted. The connector still fails to prepare, so
        // this second update ends the same way.
        assertDoesNotThrowEventually(() -> repository.verifyApplyUpdate(connector));
        repository.applyUpdate(connector, mock(ConnectorUpdateContext.class));
        verify(connector, times(2)).transitionStateForUpdating();
    }

    @Test
    public void testConcurrentApplyUpdateRejectedWhileProviderIsConsulted() throws Exception {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.RUNNING);
        repository.restoreConnector(connector);

        final CountDownLatch providerConsulted = new CountDownLatch(1);
        final CountDownLatch releaseProvider = new CountDownLatch(1);
        when(provider.shouldApplyUpdate("connector-1")).thenAnswer(invocation -> {
            providerConsulted.countDown();
            releaseProvider.await(5, TimeUnit.SECONDS);
            return false;
        });

        final CompletableFuture<Void> firstApply = CompletableFuture.runAsync(() -> {
            try {
                repository.applyUpdate(connector, mock(ConnectorUpdateContext.class));
            } catch (final FlowUpdateException e) {
                throw new RuntimeException(e);
            }
        });
        assertTrue(providerConsulted.await(5, TimeUnit.SECONDS));

        assertThrows(IllegalStateException.class, () -> repository.applyUpdate(connector, mock(ConnectorUpdateContext.class)));

        releaseProvider.countDown();
        firstApply.get(5, TimeUnit.SECONDS);
        verify(provider, times(1)).shouldApplyUpdate("connector-1");
    }

    @Test
    public void testApplyUpdateAcceptedAgainAfterProviderDeclines() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.RUNNING);
        when(provider.shouldApplyUpdate("connector-1")).thenReturn(false);
        repository.restoreConnector(connector);

        repository.applyUpdate(connector, mock(ConnectorUpdateContext.class));
        repository.applyUpdate(connector, mock(ConnectorUpdateContext.class));

        verify(provider, times(2)).shouldApplyUpdate("connector-1");
        verify(connector, never()).transitionStateForUpdating();
    }

    @Test
    public void testApplyUpdateAcceptedAgainAfterAssetSyncFails() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.RUNNING);
        when(provider.shouldApplyUpdate("connector-1")).thenReturn(true);
        doThrow(new ConnectorConfigurationProviderException("Stage unavailable")).when(provider).syncAssets("connector-1");
        repository.restoreConnector(connector);

        assertThrows(ConnectorConfigurationProviderException.class, () -> repository.applyUpdate(connector, mock(ConnectorUpdateContext.class)));
        assertThrows(ConnectorConfigurationProviderException.class, () -> repository.applyUpdate(connector, mock(ConnectorUpdateContext.class)));

        verify(provider, times(2)).syncAssets("connector-1");
        verify(connector, never()).transitionStateForUpdating();
    }

    @Test
    public void testApplyUpdateAcceptedAgainAfterStateTransitionFails() throws FlowUpdateException {
        final AssetManager assetManager = mock(AssetManager.class);
        when(assetManager.getAssets("connector-1")).thenReturn(List.of());
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.RUNNING);
        doThrow(new IllegalStateException("Simulated transition failure")).when(connector).transitionStateForUpdating();
        repository.addConnector(connector);

        assertThrows(IllegalStateException.class, () -> repository.applyUpdate(connector, mock(ConnectorUpdateContext.class)));
        assertThrows(IllegalStateException.class, () -> repository.applyUpdate(connector, mock(ConnectorUpdateContext.class)));

        // Both calls reached the transition, so the first released its reservation.
        verify(connector, times(2)).transitionStateForUpdating();
        verify(connector, never()).prepareForUpdate();
    }

    @Test
    public void testApplyUpdateAcceptedFromUpdatedState() throws FlowUpdateException {
        final AssetManager assetManager = mock(AssetManager.class);
        when(assetManager.getAssets("connector-1")).thenReturn(List.of());
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.UPDATED);
        when(connector.getDesiredState()).thenReturn(ConnectorState.UPDATED);
        doThrow(new FlowUpdateException("Simulated failure")).when(connector).prepareForUpdate();
        repository.addConnector(connector);

        repository.verifyApplyUpdate(connector);
        repository.applyUpdate(connector, mock(ConnectorUpdateContext.class));

        verify(connector).transitionStateForUpdating();
    }

    @Test
    public void testApplyUpdateAcceptedOnceConnectorIsRestoredWhileFlowIsStillSaving() throws Exception {
        final StandardConnectorRepository repository = new StandardConnectorRepository();
        final ConnectorRepositoryInitializationContext initContext = mock(ConnectorRepositoryInitializationContext.class);
        when(initContext.getFlowManager()).thenReturn(mock(FlowManager.class));
        when(initContext.getExtensionManager()).thenReturn(mock(ExtensionManager.class));
        final AssetManager assetManager = mock(AssetManager.class);
        when(assetManager.getAssets("connector-1")).thenReturn(List.of());
        when(initContext.getAssetManager()).thenReturn(assetManager);
        final ConnectorRequestReplicator requestReplicator = mock(ConnectorRequestReplicator.class);
        when(requestReplicator.getState("connector-1")).thenReturn(ConnectorState.UPDATING, ConnectorState.UPDATED);
        when(initContext.getRequestReplicator()).thenReturn(requestReplicator);
        repository.initialize(initContext);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.RUNNING);
        when(connector.getDesiredState()).thenReturn(ConnectorState.RUNNING);
        repository.addConnector(connector);

        // The update saves the flow once after applying and again after restoring the Connector; hold the second save.
        final CountDownLatch restoredFlowSaveStarted = new CountDownLatch(1);
        final CountDownLatch releaseRestoredFlowSave = new CountDownLatch(1);
        final AtomicInteger saves = new AtomicInteger();
        final ConnectorUpdateContext updateContext = mock(ConnectorUpdateContext.class);
        doAnswer(invocation -> {
            if (saves.incrementAndGet() == 2) {
                restoredFlowSaveStarted.countDown();
                releaseRestoredFlowSave.await(5, TimeUnit.SECONDS);
            }
            return null;
        }).when(updateContext).saveFlow();

        repository.applyUpdate(connector, updateContext);
        assertTrue(restoredFlowSaveStarted.await(5, TimeUnit.SECONDS));

        verify(connector).start(any());
        repository.verifyApplyUpdate(connector);

        releaseRestoredFlowSave.countDown();
    }

    @Test
    public void testApplyUpdateSyncsFromProviderBeforeChangingState() throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.RUNNING);
        repository.restoreConnector(connector);
        reset(provider);
        when(provider.shouldApplyUpdate("connector-1")).thenReturn(true);

        // applyUpdate holds its reservation while it syncs, so the sync guard must look at the state, not the reservation.
        repository.applyUpdate(connector, mock(ConnectorUpdateContext.class));

        final InOrder inOrder = inOrder(provider, connector);
        inOrder.verify(provider).syncAssets("connector-1");
        inOrder.verify(provider).load("connector-1");
        inOrder.verify(connector).transitionStateForUpdating();
    }

    @Test
    public void testConfigurationChangesRejectedWhileApplyHoldsReservation() throws Exception {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.RUNNING);
        repository.restoreConnector(connector);

        // Hold the apply after it has reserved the Connector but before it changes the Connector's state.
        final CountDownLatch providerConsulted = new CountDownLatch(1);
        final CountDownLatch releaseProvider = new CountDownLatch(1);
        when(provider.shouldApplyUpdate("connector-1")).thenAnswer(invocation -> {
            providerConsulted.countDown();
            releaseProvider.await(5, TimeUnit.SECONDS);
            return false;
        });

        final CompletableFuture<Void> apply = CompletableFuture.runAsync(() -> {
            try {
                repository.applyUpdate(connector, mock(ConnectorUpdateContext.class));
            } catch (final FlowUpdateException e) {
                throw new RuntimeException(e);
            }
        });
        assertTrue(providerConsulted.await(5, TimeUnit.SECONDS));

        assertThrows(IllegalStateException.class, () -> repository.verifyConfigureConnector(connector));
        assertThrows(IllegalStateException.class, () -> repository.verifyDiscardWorkingConfiguration(connector));
        assertThrows(IllegalStateException.class, () -> repository.verifyStoreAsset(connector));
        assertThrows(IllegalStateException.class, () -> repository.updateConnector(connector, "New Name"));

        releaseProvider.countDown();
        apply.get(5, TimeUnit.SECONDS);

        repository.verifyConfigureConnector(connector);
        repository.verifyDiscardWorkingConfiguration(connector);
        repository.verifyStoreAsset(connector);
    }

    @ParameterizedTest
    @EnumSource(value = ConnectorState.class, names = {"PREPARING_FOR_UPDATE", "UPDATING"})
    public void testGetConnectorWithProviderDoesNotSyncWhileUpdating(final ConnectorState state) {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Local Name");
        repository.restoreConnector(connector);
        reset(provider);

        when(connector.getCurrentState()).thenReturn(state);
        assertNotNull(repository.getConnector("connector-1", ConnectorSyncMode.SYNC_WITH_PROVIDER));
        assertEquals(1, repository.getConnectors(ConnectorSyncMode.SYNC_WITH_PROVIDER).size());

        verifyNoInteractions(provider);
    }

    @ParameterizedTest
    @EnumSource(value = ConnectorState.class, names = {"PREPARING_FOR_UPDATE", "UPDATING"})
    public void testSyncAssetsFromProviderSkippedWhileUpdating(final ConnectorState state) {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        repository.addConnector(connector);
        reset(provider);

        when(connector.getCurrentState()).thenReturn(state);
        repository.syncAssetsFromProvider(connector);

        verifyNoInteractions(provider);
    }

    @ParameterizedTest
    @EnumSource(value = ConnectorState.class, names = {"PREPARING_FOR_UPDATE", "UPDATING"})
    public void testConfigureConnectorWhileUpdatingThrows(final ConnectorState state) throws FlowUpdateException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        repository.addConnector(connector);
        when(connector.getCurrentState()).thenReturn(state);

        final StepConfiguration incomingConfig = new StepConfiguration(Map.of("propA", new StringLiteralValue("value-A")));
        assertThrows(IllegalStateException.class, () -> repository.configureConnector(connector, "step1", incomingConfig));

        verify(provider, never()).save(anyString(), any(ConnectorWorkingConfiguration.class));
        verify(connector, never()).setConfiguration(anyString(), any(StepConfiguration.class));
    }

    @ParameterizedTest
    @EnumSource(value = ConnectorState.class, names = {"PREPARING_FOR_UPDATE", "UPDATING", "DRAINING"})
    public void testDiscardWorkingConfigurationWhileUpdatingOrDrainingThrows(final ConnectorState state) {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        repository.addConnector(connector);
        when(connector.getCurrentState()).thenReturn(state);

        assertThrows(IllegalStateException.class, () -> repository.discardWorkingConfiguration(connector));

        verify(provider, never()).discard(anyString());
        verify(connector, never()).discardWorkingConfiguration();
    }

    @ParameterizedTest
    @EnumSource(value = ConnectorState.class, names = {"PREPARING_FOR_UPDATE", "UPDATING", "DRAINING"})
    public void testUpdateConnectorWhileUpdatingOrDrainingThrows(final ConnectorState state) {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Old Name");
        repository.addConnector(connector);
        when(connector.getCurrentState()).thenReturn(state);

        assertThrows(IllegalStateException.class, () -> repository.updateConnector(connector, "New Name"));

        verify(provider, never()).save(anyString(), any(ConnectorWorkingConfiguration.class));
        verify(connector, never()).setName(anyString());
    }

    @ParameterizedTest
    @EnumSource(value = ConnectorState.class, names = {"PREPARING_FOR_UPDATE", "UPDATING", "DRAINING"})
    public void testStoreAssetWhileUpdatingOrDrainingThrows(final ConnectorState state) throws IOException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(provider, assetManager);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        repository.addConnector(connector);
        when(connector.getCurrentState()).thenReturn(state);

        final InputStream content = new ByteArrayInputStream("test-content".getBytes());
        assertThrows(IllegalStateException.class, () -> repository.storeAsset("connector-1", "nifi-uuid-1", "driver.jar", content));

        verify(provider, never()).storeAsset(anyString(), anyString(), anyString(), any(InputStream.class));
        verify(assetManager, never()).saveAsset(any(), any(), any(), any());
    }

    @Test
    public void testStoreAssetWhileTroubleshooting() throws IOException {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(provider, assetManager);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        repository.addConnector(connector);
        when(connector.getCurrentState()).thenReturn(ConnectorState.TROUBLESHOOTING);
        when(assetManager.getAsset("nifi-uuid-1")).thenReturn(Optional.of(mock(Asset.class)));

        final InputStream content = new ByteArrayInputStream("test-content".getBytes());
        assertNotNull(repository.storeAsset("connector-1", "nifi-uuid-1", "driver.jar", content));

        verify(provider).storeAsset(eq("connector-1"), eq("nifi-uuid-1"), eq("driver.jar"), any(InputStream.class));
    }

    @ParameterizedTest
    @EnumSource(value = ConnectorState.class, names = {"STOPPED", "RUNNING", "UPDATED"})
    public void testVerifyConfigurationChangesAllowedWhileStable(final ConnectorState state) {
        final StandardConnectorRepository repository = new StandardConnectorRepository();
        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(state);

        repository.verifyConfigureConnector(connector);
        repository.verifyApplyUpdate(connector);
        repository.verifyDiscardWorkingConfiguration(connector);
        repository.verifyStoreAsset(connector);
    }

    @ParameterizedTest
    @EnumSource(value = ConnectorState.class, names = {"PREPARING_FOR_UPDATE", "UPDATING", "DRAINING", "TROUBLESHOOTING"})
    public void testVerifyConfigurationChangesRejectedWhileBusy(final ConnectorState state) {
        final StandardConnectorRepository repository = new StandardConnectorRepository();
        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(state);

        assertThrows(IllegalStateException.class, () -> repository.verifyConfigureConnector(connector));
        assertThrows(IllegalStateException.class, () -> repository.verifyDiscardWorkingConfiguration(connector));
    }

    private static void assertDoesNotThrowEventually(final Runnable assertion) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (true) {
            try {
                assertion.run();
                return;
            } catch (final IllegalStateException e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
                Thread.sleep(10);
            }
        }
    }

    /**
     * A version change can leave a stored value behind when the target version no longer declares the property. The
     * value is discarded from the configuration at that point, but the Asset it referenced is not reclaimed until the
     * user applies a configuration. Applying an update saves to the provider and reclaims every Asset that neither the
     * active nor the working configuration still references.
     */
    @Test
    public void testApplyUpdateReclaimsAssetsNoLongerReferenced() throws Exception {
        final AssetManager assetManager = mock(AssetManager.class);
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        when(provider.shouldApplyUpdate("connector-1")).thenReturn(true);

        final ConnectorRequestReplicator requestReplicator = mock(ConnectorRequestReplicator.class);
        when(requestReplicator.getState("connector-1")).thenReturn(ConnectorState.UPDATING, ConnectorState.UPDATED);

        final StandardConnectorRepository repository = new StandardConnectorRepository();
        final ConnectorRepositoryInitializationContext initContext = mock(ConnectorRepositoryInitializationContext.class);
        when(initContext.getFlowManager()).thenReturn(mock(FlowManager.class));
        when(initContext.getExtensionManager()).thenReturn(mock(ExtensionManager.class));
        when(initContext.getAssetManager()).thenReturn(assetManager);
        when(initContext.getConnectorConfigurationProvider()).thenReturn(provider);
        when(initContext.getRequestReplicator()).thenReturn(requestReplicator);
        repository.initialize(initContext);

        final Asset referencedAsset = mock(Asset.class);
        when(referencedAsset.getIdentifier()).thenReturn("referenced-asset");
        when(referencedAsset.getName()).thenReturn("referenced.txt");

        final Asset droppedAsset = mock(Asset.class);
        when(droppedAsset.getIdentifier()).thenReturn("dropped-asset");
        when(droppedAsset.getName()).thenReturn("dropped.txt");

        final MutableConnectorConfigurationContext activeConfigContext = mock(MutableConnectorConfigurationContext.class);
        when(activeConfigContext.toConnectorConfiguration()).thenReturn(new ConnectorConfiguration(Set.of(
            new NamedStepConfiguration("step1", new StepConfiguration(Map.of("property", new AssetReference(Set.of("referenced-asset"))))))));

        final FrameworkFlowContext activeFlowContext = mock(FrameworkFlowContext.class);
        when(activeFlowContext.getConfigurationContext()).thenReturn(activeConfigContext);

        final MutableConnectorConfigurationContext workingConfigContext = mock(MutableConnectorConfigurationContext.class);
        when(workingConfigContext.toConnectorConfiguration()).thenReturn(new ConnectorConfiguration(Set.of()));

        final FrameworkFlowContext workingFlowContext = mock(FrameworkFlowContext.class);
        when(workingFlowContext.getConfigurationContext()).thenReturn(workingConfigContext);

        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn("connector-1");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connector.getDesiredState()).thenReturn(ConnectorState.STOPPED);
        when(connector.getActiveFlowContext()).thenReturn(activeFlowContext);
        when(connector.getWorkingFlowContext()).thenReturn(workingFlowContext);
        repository.addConnector(connector);

        when(assetManager.getAssets("connector-1")).thenReturn(List.of(referencedAsset, droppedAsset));

        repository.applyUpdate(connector, mock(ConnectorUpdateContext.class));

        verify(provider, timeout(5000)).deleteAsset("connector-1", "dropped-asset");
        verify(provider, never()).deleteAsset("connector-1", "referenced-asset");
    }

    // --- syncConnector tests ---

    @Test
    public void testSyncConnectorStoppedWithConfigChange() throws Exception {
        final FlowManager flowManager = mock(FlowManager.class);
        final StandardConnectorRepository repository = createRepositoryWithFlowManager(null, flowManager);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(flowManager.createConnector(anyString(), eq("connector-1"), any(), anyBoolean(), anyBoolean())).thenReturn(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.RUNNING,
                List.of(createVersionedStep("step1", Map.of("prop1", createStringLiteralRef("value1")))));

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED, result.getOutcome());
        verify(connector).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorStoppedNoConfigChange() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        verify(connector, never()).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorRunningWithConfigChange() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.RUNNING);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.RUNNING,
                List.of(createVersionedStep("step1", Map.of("prop1", createStringLiteralRef("new-value")))));

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED, result.getOutcome());
        verify(connector).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorDrainingIsRejected() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.DRAINING);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.REJECTED, result.getOutcome());
        verify(connector).markInvalid(eq("Flow Synchronization Failure"), anyString());
        verify(connector, never()).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorPreparingForUpdateIsRejected() {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.PREPARING_FOR_UPDATE);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.REJECTED, result.getOutcome());
        verify(connector).markInvalid(eq("Flow Synchronization Failure"), anyString());
    }

    @Test
    public void testSyncConnectorUpdatingIsRejected() {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.UPDATING);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.REJECTED, result.getOutcome());
    }

    @Test
    public void testSyncConnectorUpdateFailedRecovery() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.UPDATE_FAILED);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED,
                List.of(createVersionedStep("step1", Map.of("prop1", createStringLiteralRef("recovery-value")))));

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED, result.getOutcome());
        verify(connector).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorUpdatedState() {
        final FlowManager flowManager = mock(FlowManager.class);
        final StandardConnectorRepository repository = createRepositoryWithFlowManager(null, flowManager);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(flowManager.createConnector(anyString(), eq("connector-1"), any(), anyBoolean(), anyBoolean())).thenReturn(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.RUNNING,
                List.of(createVersionedStep("step1", Map.of("prop1", createStringLiteralRef("value1")))));

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED, result.getOutcome());
    }

    @Test
    public void testSyncConnectorInheritConfigurationFailureWhenRunning() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.RUNNING);
        doThrow(new FlowUpdateException("Simulated failure"))
                .when(connector).inheritConfiguration(any(), any(), any());
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.RUNNING,
                List.of(createVersionedStep("step1", Map.of("prop1", createStringLiteralRef("value1")))));

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.FAILED, result.getOutcome());
        verify(connector).stop(any());
    }

    @Test
    public void testSyncConnectorInheritConfigurationFailureWhenStopped() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        doThrow(new FlowUpdateException("Simulated failure"))
                .when(connector).inheritConfiguration(any(), any(), any());
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.RUNNING,
                List.of(createVersionedStep("step1", Map.of("prop1", createStringLiteralRef("value1")))));

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.FAILED, result.getOutcome());
        verify(connector, never()).stop(any());
    }

    @Test
    public void testSyncConnectorProviderRejectsSync() throws Exception {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        when(provider.getSyncDirective(eq("connector-1"), any())).thenReturn(ConnectorSyncDirective.reject());
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.REJECTED, result.getOutcome());
        verify(connector).markInvalid(eq("Flow Synchronization Failure"), anyString());
        verify(connector, never()).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorProviderThrowsException() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        when(provider.getSyncDirective(eq("connector-1"), any()))
                .thenThrow(new ConnectorConfigurationProviderException("Provider error"));
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.FAILED, result.getOutcome());
        verify(connector).markInvalid(eq("Flow Synchronization Failure"), anyString());
    }

    @Test
    public void testSyncConnectorStartingWaitsForRunning() {
        final StandardConnectorRepository repository = createRepositoryWithShortTimeout(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState())
                .thenReturn(ConnectorState.STARTING)
                .thenReturn(ConnectorState.STARTING)
                .thenReturn(ConnectorState.RUNNING);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.RUNNING, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
    }

    @Test
    public void testSyncConnectorStartingTimesOut() {
        final StandardConnectorRepository repository = createRepositoryWithShortTimeout(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STARTING);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.RUNNING, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.REJECTED, result.getOutcome());
        verify(connector).markInvalid(eq("Flow Synchronization Failure"), anyString());
    }

    @Test
    public void testSyncConnectorProviderReturnsRemoveStopsAndRemoves() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        when(provider.getSyncDirective(eq("connector-1"), any())).thenReturn(ConnectorSyncDirective.remove());
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final Connector mockExtension = mock(Connector.class);
        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState())
                .thenReturn(ConnectorState.RUNNING)
                .thenReturn(ConnectorState.RUNNING)
                .thenReturn(ConnectorState.STOPPED);
        when(connector.getConnector()).thenReturn(mockExtension);
        when(connector.stop(any())).thenReturn(CompletableFuture.completedFuture(null));
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.REMOVED, result.getOutcome());
        verify(connector).stop(any());
        verify(connector).verifyCanDelete();
    }

    @Test
    public void testSyncConnectorProviderReturnsRemoveStoppedConnector() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        when(provider.getSyncDirective(eq("connector-1"), any())).thenReturn(ConnectorSyncDirective.remove());
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final Connector mockExtension = mock(Connector.class);
        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connector.getConnector()).thenReturn(mockExtension);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.REMOVED, result.getOutcome());
        verify(connector, never()).stop(any());
        verify(connector).verifyCanDelete();
    }

    @Test
    public void testSyncConnectorProviderReturnsRemoveForNonExistent() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        when(provider.getSyncDirective(eq("connector-1"), any())).thenReturn(ConnectorSyncDirective.remove());
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.REMOVED, result.getOutcome());
    }

    @Test
    public void testSyncConnectorProviderReturnsRejectCreatesNodeForNewConnector() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        when(provider.getSyncDirective(eq("connector-1"), any())).thenReturn(ConnectorSyncDirective.reject());

        final FlowManager flowManager = mock(FlowManager.class);
        final StandardConnectorRepository repository = createRepositoryWithFlowManagerAndProvider(provider, flowManager);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(flowManager.createConnector(anyString(), eq("connector-1"), any(), anyBoolean(), anyBoolean())).thenReturn(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.REJECTED, result.getOutcome());
        verify(flowManager).createConnector(anyString(), eq("connector-1"), any(), anyBoolean(), anyBoolean());
        verify(connector).markInvalid(eq("Flow Synchronization Failure"), anyString());
    }

    @Test
    public void testSyncConnectorProviderAllowWithScheduledStateOverride() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        when(provider.getSyncDirective(eq("connector-1"), any()))
                .thenReturn(ConnectorSyncDirective.allow(null, VersionedConnectorState.ENABLED));
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.RUNNING, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        assertEquals(VersionedConnectorState.ENABLED, result.getEffectiveScheduledState());
    }

    @Test
    public void testSyncConnectorTroubleshootingInheritsConfigurationThenOverlaysSnapshotThenEntersTroubleshooting() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        repository.restoreConnector(connector);

        final VersionedProcessGroup persistedManagedGroup = new VersionedProcessGroup();
        // Troubleshooting rebuilds the managed Parameter Context from the active configuration and current secrets.
        // Restoring the persisted flow must preserve those rebuilt values while overlaying the persisted managed group
        // before the FlowFile Repository attaches FlowFiles to its queues.
        final List<VersionedConfigurationStep> activeConfig = List.of(
                createVersionedStep("step1", Map.of("prop1", createStringLiteralRef("new-value"))));
        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector",
                VersionedConnectorState.TROUBLESHOOTING, activeConfig);
        versioned.setManagedProcessGroup(persistedManagedGroup);

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        assertEquals(VersionedConnectorState.TROUBLESHOOTING, result.getEffectiveScheduledState());

        final InOrder inOrder = inOrder(connector);
        inOrder.verify(connector).inheritConfiguration(eq(activeConfig), eq(activeConfig), any());
        inOrder.verify(connector).restoreTroubleshootingManagedFlow(versioned);
        inOrder.verify(connector).ensureAuthoritativeFlowSnapshot();
        inOrder.verify(connector).restoreTroubleshootingState();
    }

    @Test
    public void testSyncConnectorTroubleshootingPreservesExistingTroubleshootingState() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.TROUBLESHOOTING);
        repository.restoreConnector(connector);

        final VersionedProcessGroup persistedManagedGroup = new VersionedProcessGroup();
        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector",
                VersionedConnectorState.TROUBLESHOOTING, List.of());
        versioned.setManagedProcessGroup(persistedManagedGroup);

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        verify(connector).inheritConfiguration(eq(List.of()), eq(List.of()), any());
        verify(connector).restoreTroubleshootingManagedFlow(versioned);
        // Connector is already in TROUBLESHOOTING; restoreTroubleshootingState should not be invoked again.
        verify(connector, never()).restoreTroubleshootingState();
    }

    @Test
    public void testSyncConnectorTroubleshootingWithoutSnapshotLeavesManagedGroupUnchanged() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector",
                VersionedConnectorState.TROUBLESHOOTING, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        verify(connector).inheritConfiguration(eq(List.of()), eq(List.of()), any());
        verify(connector).restoreTroubleshootingManagedFlow(versioned);
        verify(connector).restoreTroubleshootingState();
    }

    @Test
    public void testSyncConnectorTroubleshootingSnapshotRestoreFailureMarksInvalid() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        doThrow(new FlowUpdateException("Snapshot restore failure")).when(connector).restoreTroubleshootingManagedFlow(any());
        repository.restoreConnector(connector);

        final VersionedProcessGroup persistedManagedGroup = new VersionedProcessGroup();
        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector",
                VersionedConnectorState.TROUBLESHOOTING, List.of());
        versioned.setManagedProcessGroup(persistedManagedGroup);

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.FAILED, result.getOutcome());
        verify(connector).markInvalid(eq("Flow Synchronization Failure"), anyString());
        verify(connector, never()).restoreTroubleshootingState();
    }

    @Test
    public void testSyncConnectorTroubleshootingInheritConfigurationFailureSkipsSnapshotRestore() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        doThrow(new FlowUpdateException("Inherit failure"))
                .when(connector).inheritConfiguration(any(), any(), any());
        repository.restoreConnector(connector);

        final VersionedProcessGroup persistedManagedGroup = new VersionedProcessGroup();
        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector",
                VersionedConnectorState.TROUBLESHOOTING, List.of());
        versioned.setManagedProcessGroup(persistedManagedGroup);

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.FAILED, result.getOutcome());
        // inheritConfiguration ran first and failed; the managed flow must not be restored and the
        // Connector must not transition into TROUBLESHOOTING.
        verify(connector, never()).restorePersistedManagedFlow(any());
        verify(connector, never()).restoreTroubleshootingManagedFlow(any());
        verify(connector, never()).restoreTroubleshootingState();
    }

    @Test
    public void testSyncConnectorProviderAllowWithWorkingConfig() throws Exception {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);

        final ConnectorWorkingConfiguration providerConfig = new ConnectorWorkingConfiguration();
        providerConfig.setName("Provider Name");
        providerConfig.setWorkingFlowConfiguration(List.of(
                createVersionedStep("step1", Map.of("prop1", createStringLiteralRef("provider-value")))));
        when(provider.getSyncDirective(eq("connector-1"), any()))
                .thenReturn(ConnectorSyncDirective.allow(providerConfig));
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED, result.getOutcome());
        verify(connector).setName("Provider Name");
        verify(connector).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorMigratesProviderConfigurationWithoutSaving() throws Exception {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final VersionedConfigurationStep persistedStep = createVersionedStep("step1",
            Map.of("Legacy Property", createStringLiteralRef("configured-value")));
        final VersionedConfigurationStep migratedStep = createVersionedStep("step1",
            Map.of("Current Property", createStringLiteralRef("configured-value")));
        final ConnectorWorkingConfiguration providerConfig = new ConnectorWorkingConfiguration();
        providerConfig.setName("Provider Name");
        providerConfig.setWorkingFlowConfiguration(List.of(persistedStep));
        when(provider.getSyncDirective(eq("connector-1"), any())).thenReturn(ConnectorSyncDirective.allow(providerConfig));
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connector.migrateConfiguration(List.of(persistedStep))).thenReturn(List.of(migratedStep));
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());
        final ConnectorSyncResult result = repository.syncConnector(versioned);
        verify(connector).inheritConfiguration(any(), eq(List.of(persistedStep)), any());

        repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED, result.getOutcome());
        verify(connector, times(2)).migrateConfiguration(List.of(persistedStep));
        verify(provider, never()).save(anyString(), any(ConnectorWorkingConfiguration.class));
    }

    @Test
    public void testConfigureConnectorSavesMigratedProviderConfigurationWhenEditingDifferentStep() throws Exception {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final VersionedConfigurationStep persistedStep = createVersionedStep("settings",
            Map.of("Legacy Property", createStringLiteralRef("configured-value")));
        final VersionedConfigurationStep unrelatedStep = createVersionedStep("destination",
            Map.of("Destination Property", createStringLiteralRef("old-value")));
        final VersionedConfigurationStep migratedStep = createVersionedStep("settings",
            Map.of("Current Property", createStringLiteralRef("configured-value")));
        final ConnectorWorkingConfiguration providerConfig = new ConnectorWorkingConfiguration();
        providerConfig.setWorkingFlowConfiguration(List.of(persistedStep, unrelatedStep));
        when(provider.load("connector-1")).thenReturn(Optional.of(providerConfig));
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.migrateConfiguration(providerConfig.getWorkingFlowConfiguration())).thenReturn(List.of(migratedStep, unrelatedStep));
        when(connector.getConfigurationSteps()).thenReturn(List.of(
            createConfigurationStep("settings", createOptionalDescriptor("Current Property")),
            createConfigurationStep("destination", createOptionalDescriptor("Destination Property"))));
        repository.restoreConnector(connector);

        repository.configureConnector(connector, "destination",
            new StepConfiguration(Map.of("Destination Property", new StringLiteralValue("new-value"))));

        final ArgumentCaptor<ConnectorWorkingConfiguration> configurationCaptor = ArgumentCaptor.forClass(ConnectorWorkingConfiguration.class);
        verify(provider).save(eq("connector-1"), configurationCaptor.capture());
        final Map<String, VersionedConfigurationStep> savedSteps = configurationCaptor.getValue().getWorkingFlowConfiguration().stream()
            .collect(Collectors.toMap(VersionedConfigurationStep::getName, Function.identity()));
        assertEquals(Set.of("Current Property"), savedSteps.get("settings").getProperties().keySet());
        assertEquals("configured-value", savedSteps.get("settings").getProperties().get("Current Property").getValue());
        assertEquals("new-value", savedSteps.get("destination").getProperties().get("Destination Property").getValue());
    }

    @Test
    public void testSyncConnectorMigrationFailureReturnsFailed() throws Exception {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final VersionedConfigurationStep persistedStep = createVersionedStep("step1",
            Map.of("Legacy Property", createStringLiteralRef("configured-value")));
        final ConnectorWorkingConfiguration providerConfig = new ConnectorWorkingConfiguration();
        providerConfig.setWorkingFlowConfiguration(List.of(persistedStep));
        when(provider.getSyncDirective(eq("connector-1"), any())).thenReturn(ConnectorSyncDirective.allow(providerConfig));
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connector.migrateConfiguration(List.of(persistedStep))).thenThrow(new IllegalStateException("Migration failed"));
        repository.restoreConnector(connector);
        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.FAILED, result.getOutcome());
        verify(connector).markInvalid(eq("Flow Synchronization Failure"), anyString());
        verify(connector, never()).inheritConfiguration(any(), any(), any());
        verify(provider, never()).save(anyString(), any(ConnectorWorkingConfiguration.class));
    }

    @Test
    public void testConfigureConnectorCurrentPropertyOverridesMigratedValue() throws Exception {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final VersionedConfigurationStep persistedStep = createVersionedStep("step1",
            Map.of("Legacy Property", createStringLiteralRef("legacy-value")));
        final VersionedConfigurationStep migratedStep = createVersionedStep("step1",
            Map.of("Current Property", createStringLiteralRef("legacy-value")));
        final ConnectorWorkingConfiguration providerConfig = new ConnectorWorkingConfiguration();
        providerConfig.setWorkingFlowConfiguration(List.of(persistedStep));
        when(provider.load("connector-1")).thenReturn(Optional.of(providerConfig));
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.migrateConfiguration(List.of(persistedStep))).thenReturn(List.of(migratedStep));
        when(connector.getConfigurationSteps()).thenReturn(List.of(
            createConfigurationStep("step1", createOptionalDescriptor("Current Property"))));
        repository.restoreConnector(connector);

        repository.configureConnector(connector, "step1",
            new StepConfiguration(Map.of("Current Property", new StringLiteralValue("user-value"))));

        final ArgumentCaptor<ConnectorWorkingConfiguration> configurationCaptor = ArgumentCaptor.forClass(ConnectorWorkingConfiguration.class);
        verify(provider).save(eq("connector-1"), configurationCaptor.capture());
        final VersionedConfigurationStep savedStep = configurationCaptor.getValue().getWorkingFlowConfiguration().getFirst();
        assertEquals(Set.of("Current Property"), savedStep.getProperties().keySet());
        assertEquals("user-value", savedStep.getProperties().get("Current Property").getValue());
    }

    @Test
    public void testSyncConnectorRetriesFailedInheritanceWithoutSavingProviderConfiguration() throws Exception {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final VersionedConfigurationStep persistedStep = createVersionedStep("step1",
            Map.of("Legacy Property", createStringLiteralRef("configured-value")));
        final ConnectorWorkingConfiguration providerConfig = new ConnectorWorkingConfiguration();
        providerConfig.setWorkingFlowConfiguration(List.of(persistedStep));
        when(provider.getSyncDirective(eq("connector-1"), any())).thenReturn(ConnectorSyncDirective.allow(providerConfig));
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final FailOnceMigratingConnector connector = new FailOnceMigratingConnector();
        connector.setMigration(configuration -> configuration.forStep("step1").renameProperty("Legacy Property", "Current Property"));
        final StandardConnectorNode connectorNode = createRealConnectorNode("connector-1", connector);
        repository.restoreConnector(connectorNode);
        final VersionedConnector versioned = createVersionedConnector(
            "connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of(persistedStep));

        final ConnectorSyncResult firstResult = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.FAILED, firstResult.getOutcome());
        assertEquals(ConnectorState.UPDATE_FAILED, connectorNode.getCurrentState());
        verify(provider, never()).save(anyString(), any(ConnectorWorkingConfiguration.class));

        final ConnectorSyncResult secondResult = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED, secondResult.getOutcome());
        assertEquals(4, connector.getConfiguredInvocations());
        verify(provider, never()).save(anyString(), any(ConnectorWorkingConfiguration.class));
    }

    @Test
    public void testSyncConnectorIgnoresFrameworkRequiredDefaultMissingFromProvider() throws Exception {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final VersionedConfigurationStep providerStep = createVersionedStep("settings",
            Map.of("Greeting", createStringLiteralRef("Welcome")));
        final ConnectorWorkingConfiguration providerConfig = new ConnectorWorkingConfiguration();
        providerConfig.setWorkingFlowConfiguration(List.of(providerStep));
        when(provider.getSyncDirective(eq("connector-1"), any())).thenReturn(ConnectorSyncDirective.allow(providerConfig));
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        final ConnectorPropertyDescriptor greeting = new ConnectorPropertyDescriptor.Builder()
            .name("Greeting")
            .description("Greeting")
            .required(true)
            .build();
        final ConnectorPropertyDescriptor repeatCount = new ConnectorPropertyDescriptor.Builder()
            .name("Repeat Count")
            .description("Repeat count")
            .required(true)
            .defaultValue("1")
            .build();
        final ConfigurationStep configurationStep = new ConfigurationStep.Builder()
            .name("settings")
            .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                .name("General")
                .description("General")
                .properties(List.of(greeting, repeatCount))
                .build()))
            .build();
        when(connector.getConfigurationSteps()).thenReturn(List.of(configurationStep));
        final ConnectorConfiguration runtimeConfiguration = new ConnectorConfiguration(Set.of(
            new NamedStepConfiguration("settings", new StepConfiguration(Map.of(
                "Greeting", new StringLiteralValue("Welcome"),
                "Repeat Count", new StringLiteralValue("1"))))));
        when(connector.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        when(connector.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of(providerStep));
        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        verify(connector, never()).inheritConfiguration(any(), any(), any());
        verify(provider, never()).save(anyString(), any(ConnectorWorkingConfiguration.class));
    }

    @Test
    public void testSyncConnectorRetainsRenamedPropertyWhoseValueMatchesDefault() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);
        final VersionedConfigurationStep persistedStep = createVersionedStep(
            "settings", Map.of("Legacy Property", createStringLiteralRef("default-value")));
        final VersionedConfigurationStep migratedStep = createVersionedStep(
            "settings", Map.of("Current Property", createStringLiteralRef("default-value")));

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connector.migrateConfiguration(List.of(persistedStep))).thenReturn(List.of(migratedStep));
        when(connector.getConfigurationSteps()).thenReturn(List.of(createConfigurationStep(
            "settings", createRequiredDefaultDescriptor("Current Property", "default-value"))));
        final ConnectorConfiguration runtimeConfiguration = new ConnectorConfiguration(Set.of(
            new NamedStepConfiguration("settings", new StepConfiguration(Map.of(
                "Current Property", new StringLiteralValue("default-value"))))));
        when(connector.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        when(connector.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector(
            "connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of(persistedStep));
        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        verify(connector, never()).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorRetainsExplicitValueMatchingRequiredDefault() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);
        final VersionedConfigurationStep persistedStep = createVersionedStep(
            "settings", Map.of("Current Property", createStringLiteralRef("default-value")));

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connector.getConfigurationSteps()).thenReturn(List.of(createConfigurationStep(
            "settings", createRequiredDefaultDescriptor("Current Property", "default-value"))));
        final ConnectorConfiguration runtimeConfiguration = new ConnectorConfiguration(Set.of(
            new NamedStepConfiguration("settings", new StepConfiguration(Map.of(
                "Current Property", new StringLiteralValue("default-value"))))));
        when(connector.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        when(connector.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector(
            "connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of(persistedStep));
        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        verify(connector, never()).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorComparesReferencesWithMixedFrameworkDefault() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);
        final VersionedConnectorValueReference secretReference = new VersionedConnectorValueReference();
        secretReference.setValueType(ConnectorValueType.SECRET_REFERENCE.name());
        secretReference.setProviderId("provider-id");
        secretReference.setProviderName("Provider");
        secretReference.setSecretName("password");
        secretReference.setFullyQualifiedSecretName("Provider.password");
        final VersionedConnectorValueReference assetReference = new VersionedConnectorValueReference();
        assetReference.setValueType(ConnectorValueType.ASSET_REFERENCE.name());
        assetReference.setAssetIds(Set.of("asset-id"));
        final VersionedConfigurationStep persistedStep = createVersionedStep("settings", Map.of(
            "Greeting", createStringLiteralRef("Welcome"),
            "Password", secretReference,
            "Asset", assetReference));

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connector.getConfigurationSteps()).thenReturn(List.of(createConfigurationStep(
            "settings", createRequiredDefaultDescriptor("Repeat Count", "1"))));
        final ConnectorConfiguration runtimeConfiguration = new ConnectorConfiguration(Set.of(
            new NamedStepConfiguration("settings", new StepConfiguration(Map.of(
                "Greeting", new StringLiteralValue("Welcome"),
                "Password", new SecretReference("provider-id", "Provider", "password", "Provider.password"),
                "Asset", new AssetReference(Set.of("asset-id")),
                "Repeat Count", new StringLiteralValue("1"))))));
        when(connector.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        when(connector.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector(
            "connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of(persistedStep));
        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        verify(connector, never()).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorRetainsMigratedEmptyStep() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);
        final VersionedConfigurationStep persistedStep = createVersionedStep(
            "settings", Map.of("Obsolete Property", createStringLiteralRef("obsolete")));
        final VersionedConfigurationStep migratedStep = createVersionedStep("settings", Map.of());

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connector.migrateConfiguration(List.of(persistedStep))).thenReturn(List.of(migratedStep));
        final ConnectorConfiguration runtimeConfiguration = new ConnectorConfiguration(Set.of(
            new NamedStepConfiguration("settings", new StepConfiguration(Map.of()))));
        when(connector.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        when(connector.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector(
            "connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of(persistedStep));
        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        verify(connector, never()).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorComparesStepAddedByMigrationFromMissingConfiguration() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);
        final VersionedConfigurationStep migratedStep = createVersionedStep(
            "settings", Map.of("Current Property", createStringLiteralRef("configured-value")));

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connector.migrateConfiguration(null)).thenReturn(List.of(migratedStep));
        final ConnectorConfiguration runtimeConfiguration = new ConnectorConfiguration(Set.of(
            new NamedStepConfiguration("settings", new StepConfiguration(Map.of(
                "Current Property", new StringLiteralValue("configured-value"))))));
        when(connector.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        when(connector.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector(
            "connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());
        versioned.setActiveFlowConfiguration(null);
        versioned.setWorkingFlowConfiguration(null);
        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        verify(connector, never()).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorRemovesEmptyStepMissingFromPersistedConfiguration() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);
        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        final ConnectorConfiguration runtimeConfiguration = new ConnectorConfiguration(Set.of(
            new NamedStepConfiguration("empty", new StepConfiguration(Map.of()))));
        when(connector.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        when(connector.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector(
            "connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());
        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED, result.getOutcome());
        verify(connector).inheritConfiguration(eq(List.of()), eq(List.of()), any(Bundle.class));
    }

    @Test
    public void testSyncConnectorRemovesMigratedStepWhoseValueMatchesRequiredDefault() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);
        final VersionedConfigurationStep legacyStep = createVersionedStep(
            "legacy", Map.of("Legacy Property", createStringLiteralRef("old")));

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connector.migrateConfiguration(List.of(legacyStep))).thenReturn(List.of());
        final ConnectorPropertyDescriptor legacyProperty = new ConnectorPropertyDescriptor.Builder()
            .name("Legacy Property")
            .description("Legacy property")
            .required(true)
            .defaultValue("old")
            .build();
        final ConfigurationStep legacyConfigurationStep = new ConfigurationStep.Builder()
            .name("legacy")
            .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                .name("General")
                .description("General")
                .properties(List.of(legacyProperty))
                .build()))
            .build();
        when(connector.getConfigurationSteps()).thenReturn(List.of(legacyConfigurationStep));
        final ConnectorConfiguration runtimeConfiguration = new ConnectorConfiguration(Set.of(
            new NamedStepConfiguration("legacy", new StepConfiguration(Map.of(
                "Legacy Property", new StringLiteralValue("old"))))));
        when(connector.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        when(connector.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector(
            "connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of(legacyStep));
        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED, result.getOutcome());
        verify(connector).inheritConfiguration(eq(List.of(legacyStep)), eq(List.of(legacyStep)), any(Bundle.class));
    }

    @Test
    public void testSyncConnectorComparesMigratedActiveAndWorkingConfiguration() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);
        final VersionedConfigurationStep persistedStep = createVersionedStep("settings", Map.of(
            "Legacy Property", createStringLiteralRef("configured-value"),
            "Obsolete Property", createStringLiteralRef("obsolete")));
        final VersionedConfigurationStep migratedStep = createVersionedStep("settings",
            Map.of("Current Property", createStringLiteralRef("configured-value")));

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        when(connector.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connector.migrateConfiguration(List.of(persistedStep))).thenReturn(List.of(migratedStep));
        final ConnectorPropertyDescriptor currentProperty = new ConnectorPropertyDescriptor.Builder()
            .name("Current Property")
            .description("Current property")
            .required(true)
            .build();
        final ConfigurationStep configurationStep = new ConfigurationStep.Builder()
            .name("settings")
            .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                .name("General")
                .description("General")
                .properties(List.of(currentProperty))
                .build()))
            .build();
        when(connector.getConfigurationSteps()).thenReturn(List.of(configurationStep));
        final ConnectorConfiguration runtimeConfiguration = new ConnectorConfiguration(Set.of(
            new NamedStepConfiguration("settings", new StepConfiguration(Map.of(
                "Current Property", new StringLiteralValue("configured-value"))))));
        when(connector.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        when(connector.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration()).thenReturn(runtimeConfiguration);
        repository.restoreConnector(connector);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of(persistedStep));
        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        verify(connector, times(2)).migrateConfiguration(List.of(persistedStep));
        verify(connector, never()).inheritConfiguration(any(), any(), any());
    }

    @Test
    public void testSyncConnectorTreatsMissingPersistedConfigurationAsEmpty() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);
        final StandardConnectorNode connectorNode = createRealConnectorNode("connector-1", new TrackingConnector());
        repository.restoreConnector(connectorNode);

        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of());
        versioned.setActiveFlowConfiguration(null);
        versioned.setWorkingFlowConfiguration(null);

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, result.getOutcome());
        assertTrue(connectorNode.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration().getNamedStepConfigurations().isEmpty());
    }

    @Test
    public void testSyncConnectorKeepsRemovedStepAbsentAcrossLaterSynchronization() throws Exception {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);
        final StandardConnectorNode connectorNode = createRealConnectorNode("connector-1", new StepRemovingConnector());
        repository.restoreConnector(connectorNode);

        final VersionedConfigurationStep settingsStep = createVersionedStep("settings", Map.of("Greeting", createStringLiteralRef("Welcome")));
        final VersionedConfigurationStep legacyStep = createVersionedStep("legacy", Map.of("Legacy Property", createStringLiteralRef("retained")));
        final VersionedConnector versioned = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of(settingsStep, legacyStep));

        final ConnectorSyncResult firstSync = repository.syncConnector(versioned);
        assertEquals(ConnectorSyncResult.Outcome.SYNCED, firstSync.getOutcome());
        assertTrue(connectorNode.getActiveFlowContext().getConfigurationContext().getPropertyNames("legacy").isEmpty());
        assertEquals("Welcome", connectorNode.getActiveFlowContext().getConfigurationContext().getProperty("settings", "Greeting").getValue());

        final VersionedConnector migrated = createVersionedConnector("connector-1", "Test Connector", VersionedConnectorState.ENABLED, List.of(settingsStep));
        final ConnectorSyncResult secondSync = repository.syncConnector(migrated);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED_CONFIG_UNCHANGED, secondSync.getOutcome());
        assertTrue(connectorNode.getActiveFlowContext().getConfigurationContext().getPropertyNames("legacy").isEmpty());
    }

    // --- findProviderIdByName ---

    @Test
    public void testFindProviderIdByNameResolvesUniqueMatch() {
        final ParameterProviderNode snowflake = mockParameterProvider("Snowflake Provider", "id-1");
        final ParameterProviderNode vault = mockParameterProvider("Vault Provider", "id-2");
        final FlowManager flowManager = mock(FlowManager.class);
        when(flowManager.getAllParameterProviders()).thenReturn(Set.of(snowflake, vault));

        final StandardConnectorRepository repository = createRepositoryWithFlowManager(mock(ConnectorConfigurationProvider.class), flowManager);

        assertEquals("id-1", repository.findProviderIdByName("Snowflake Provider"));
        assertEquals("id-2", repository.findProviderIdByName("Vault Provider"));
    }

    @Test
    public void testFindProviderIdByNameReturnsNullWhenNoMatch() {
        final ParameterProviderNode snowflake = mockParameterProvider("Snowflake Provider", "id-1");
        final FlowManager flowManager = mock(FlowManager.class);
        when(flowManager.getAllParameterProviders()).thenReturn(Set.of(snowflake));

        final StandardConnectorRepository repository = createRepositoryWithFlowManager(mock(ConnectorConfigurationProvider.class), flowManager);

        assertNull(repository.findProviderIdByName("Nonexistent Provider"));
    }

    @Test
    public void testFindProviderIdByNameReturnsNullWhenAmbiguousMatch() {
        // Two parameter providers share the same name; the resolution must be refused so that the
        // resulting SECRET_REFERENCE is surfaced as invalid in the UI rather than silently bound
        // to whichever provider happens to come first.
        final ParameterProviderNode dup1 = mockParameterProvider("Duplicate", "id-a");
        final ParameterProviderNode dup2 = mockParameterProvider("Duplicate", "id-b");
        final FlowManager flowManager = mock(FlowManager.class);
        when(flowManager.getAllParameterProviders()).thenReturn(Set.of(dup1, dup2));

        final StandardConnectorRepository repository = createRepositoryWithFlowManager(mock(ConnectorConfigurationProvider.class), flowManager);

        assertNull(repository.findProviderIdByName("Duplicate"));
    }

    @Test
    public void testFindProviderIdByNameReturnsNullForNullInput() {
        final ParameterProviderNode snowflake = mockParameterProvider("Snowflake Provider", "id-1");
        final FlowManager flowManager = mock(FlowManager.class);
        when(flowManager.getAllParameterProviders()).thenReturn(Set.of(snowflake));

        final StandardConnectorRepository repository = createRepositoryWithFlowManager(mock(ConnectorConfigurationProvider.class), flowManager);

        assertNull(repository.findProviderIdByName(null));
    }

    @Test
    public void testFindProviderIdByNameReturnsNullWhenNoProvidersRegistered() {
        final FlowManager flowManager = mock(FlowManager.class);
        when(flowManager.getAllParameterProviders()).thenReturn(Set.of());

        final StandardConnectorRepository repository = createRepositoryWithFlowManager(mock(ConnectorConfigurationProvider.class), flowManager);

        assertNull(repository.findProviderIdByName("Anything"));
    }

    private static ParameterProviderNode mockParameterProvider(final String name, final String id) {
        final ParameterProviderNode node = mock(ParameterProviderNode.class);
        when(node.getName()).thenReturn(name);
        when(node.getIdentifier()).thenReturn(id);
        return node;
    }

    // --- provider-sourced logging attribute application (add/restore) tests ---

    @Test
    public void testRestoreConnectorAppliesEmptyAttributesWhenNoProvider() {
        final StandardConnectorRepository repository = new StandardConnectorRepository();
        final ConnectorRepositoryInitializationContext initContext = mock(ConnectorRepositoryInitializationContext.class);
        when(initContext.getExtensionManager()).thenReturn(mock(ExtensionManager.class));
        when(initContext.getConnectorConfigurationProvider()).thenReturn(null);
        repository.initialize(initContext);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Connector 1");
        repository.restoreConnector(connector);

        verify(connector).setCustomLoggingAttributes(Map.of());
    }

    @Test
    public void testRestoreConnectorAppliesProviderLoggingAttributes() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final Map<String, String> expected = Map.of("connectorDefinitionId", "snowflake.runtime.postgres-cdc");
        when(provider.getLoggingAttributes("connector-1")).thenReturn(expected);

        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Connector 1");
        repository.restoreConnector(connector);

        verify(provider).getLoggingAttributes("connector-1");
        verify(connector).setCustomLoggingAttributes(expected);
    }

    @Test
    public void testAddConnectorAppliesProviderLoggingAttributes() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final Map<String, String> expected = Map.of("connectorDefinitionId", "snowflake.runtime.postgres-cdc");
        when(provider.getLoggingAttributes("connector-1")).thenReturn(expected);

        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Connector 1");
        repository.addConnector(connector);

        verify(provider).getLoggingAttributes("connector-1");
        verify(connector).setCustomLoggingAttributes(expected);
    }

    @Test
    public void testRestoreConnectorAppliesEmptyAttributesWhenProviderReturnsNull() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        when(provider.getLoggingAttributes(anyString())).thenReturn(null);

        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Connector 1");
        repository.restoreConnector(connector);

        verify(connector).setCustomLoggingAttributes(Map.of());
    }

    @Test
    public void testRestoreConnectorAppliesEmptyAttributesWhenProviderThrows() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        when(provider.getLoggingAttributes(anyString())).thenThrow(new RuntimeException("provider boom"));

        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Connector 1");
        repository.restoreConnector(connector);

        verify(connector).setCustomLoggingAttributes(Map.of());
    }

    @Test
    public void testRestoreConnectorAppliesAllAttributesWhenAboveCardinalityThreshold() {
        // More than the soft cardinality threshold (5): the framework logs a WARN but must not drop attributes.
        final Map<String, String> expected = Map.of(
                "attr1", "v1",
                "attr2", "v2",
                "attr3", "v3",
                "attr4", "v4",
                "attr5", "v5",
                "attr6", "v6"
        );
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        when(provider.getLoggingAttributes("connector-1")).thenReturn(expected);

        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createSimpleConnectorNode("connector-1", "Connector 1");
        repository.restoreConnector(connector);

        verify(connector).setCustomLoggingAttributes(expected);
    }

    @Test
    public void testVerifyMigrationDelegatesToProvider() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        repository.verifyMigration("connector-1");
        verify(provider).verifyMigration("connector-1");

        doThrow(new ConnectorConfigurationProviderException("provider rejected")).when(provider).verifyMigration("connector-1");
        assertThrows(ConnectorConfigurationProviderException.class, () -> repository.verifyMigration("connector-1"));
    }

    @Test
    public void testVerifyMigrationWithNullProviderIsNoOp() {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);
        repository.verifyMigration("connector-1");
    }

    @Test
    public void testNotifyMigrationCompleteDelegatesToProvider() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        repository.notifyMigrationComplete("connector-1", "source-group");
        verify(provider).migrationComplete("connector-1", "source-group");

        repository.notifyMigrationComplete("connector-1", null);
        verify(provider).migrationComplete("connector-1", null);
    }

    @Test
    public void testNotifyMigrationCompleteWithNullProviderIsNoOp() {
        final StandardConnectorRepository repository = createRepositoryWithProvider(null);
        repository.notifyMigrationComplete("connector-1", "source-group");
    }

    @Test
    public void testNotifyMigrationCompleteSavesWorkingConfigurationToProvider() {
        final ConnectorConfigurationProvider provider = mock(ConnectorConfigurationProvider.class);
        final StandardConnectorRepository repository = createRepositoryWithProvider(provider);

        final ConnectorNode connector = createConnectorNodeWithEmptyWorkingConfig("connector-1", "Test Connector");
        repository.addConnector(connector);

        // notifyMigrationComplete runs after commitMigratedConfiguration has already written the merged configuration
        // onto the active configuration and rebuilt the working flow context from it, so the working flow context
        // reflects the migrated configuration by the time this call is made.
        repository.notifyMigrationComplete("connector-1", "source-group");

        final ArgumentCaptor<ConnectorWorkingConfiguration> configCaptor = ArgumentCaptor.forClass(ConnectorWorkingConfiguration.class);
        verify(provider).save(eq("connector-1"), configCaptor.capture());
        assertEquals("Test Connector", configCaptor.getValue().getName());
        verify(provider).migrationComplete("connector-1", "source-group");
    }

    // --- Helper Methods ---

    private StandardConnectorRepository createRepositoryWithProviderAndAssetManager(
            final ConnectorConfigurationProvider provider, final AssetManager assetManager) {
        final StandardConnectorRepository repository = new StandardConnectorRepository();
        final ConnectorRepositoryInitializationContext initContext = mock(ConnectorRepositoryInitializationContext.class);
        when(initContext.getFlowManager()).thenReturn(mock(FlowManager.class));
        when(initContext.getExtensionManager()).thenReturn(mock(ExtensionManager.class));
        when(initContext.getAssetManager()).thenReturn(assetManager);
        when(initContext.getConnectorConfigurationProvider()).thenReturn(provider);
        repository.initialize(initContext);
        return repository;
    }

    private StandardConnectorRepository createRepositoryWithProvider(final ConnectorConfigurationProvider provider) {
        return createRepositoryWithFlowManager(provider, mock(FlowManager.class));
    }

    private StandardConnectorRepository createRepositoryWithFlowManager(final ConnectorConfigurationProvider provider, final FlowManager flowManager) {
        final StandardConnectorRepository repository = new StandardConnectorRepository();
        final ConnectorRepositoryInitializationContext initContext = mock(ConnectorRepositoryInitializationContext.class);
        when(initContext.getFlowManager()).thenReturn(flowManager);
        when(initContext.getExtensionManager()).thenReturn(mock(ExtensionManager.class));
        when(initContext.getAssetManager()).thenReturn(mock(AssetManager.class));
        when(initContext.getConnectorConfigurationProvider()).thenReturn(provider);
        repository.initialize(initContext);
        return repository;
    }

    private StandardConnectorRepository createRepositoryWithFlowManagerAndProvider(
            final ConnectorConfigurationProvider provider, final FlowManager flowManager) {
        return createRepositoryWithFlowManager(provider, flowManager);
    }

    private ConnectorNode createSimpleConnectorNode(final String id, final String name) {
        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn(id);
        when(connector.getName()).thenReturn(name);
        return connector;
    }

    private ConnectorNode createConnectorNodeWithWorkingConfig(final String id, final String name, final MutableConnectorConfigurationContext workingConfigContext) {
        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn(id);
        when(connector.getName()).thenReturn(name);
        when(connector.migrateConfiguration(any())).thenAnswer(invocation -> invocation.getArgument(0));

        final FrameworkFlowContext workingFlowContext = mock(FrameworkFlowContext.class);
        when(workingFlowContext.getConfigurationContext()).thenReturn(workingConfigContext);
        when(connector.getWorkingFlowContext()).thenReturn(workingFlowContext);

        return connector;
    }

    private ConnectorNode createConnectorNodeWithEmptyWorkingConfig(final String id, final String name) {
        final ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getIdentifier()).thenReturn(id);
        when(connector.getName()).thenReturn(name);
        when(connector.migrateConfiguration(any())).thenAnswer(invocation -> invocation.getArgument(0));

        final MutableConnectorConfigurationContext workingConfigContext = mock(MutableConnectorConfigurationContext.class);
        final ConnectorConfiguration emptyConfig = new ConnectorConfiguration(Set.of());
        when(workingConfigContext.toConnectorConfiguration()).thenReturn(emptyConfig);

        final FrameworkFlowContext workingFlowContext = mock(FrameworkFlowContext.class);
        when(workingFlowContext.getConfigurationContext()).thenReturn(workingConfigContext);
        when(connector.getWorkingFlowContext()).thenReturn(workingFlowContext);

        final FrameworkFlowContext activeFlowContext = mock(FrameworkFlowContext.class);
        final MutableConnectorConfigurationContext activeConfigContext = mock(MutableConnectorConfigurationContext.class);
        when(activeConfigContext.toConnectorConfiguration()).thenReturn(emptyConfig);
        when(activeFlowContext.getConfigurationContext()).thenReturn(activeConfigContext);
        when(connector.getActiveFlowContext()).thenReturn(activeFlowContext);

        return connector;
    }

    private ConfigurationStep declaredConfigurationStep(final String stepName, final String... propertyNames) {
        final List<ConnectorPropertyDescriptor> descriptors = new ArrayList<>();
        for (final String propertyName : propertyNames) {
            descriptors.add(new ConnectorPropertyDescriptor.Builder()
                .name(propertyName)
                .description(propertyName)
                .required(false)
                .build());
        }

        return new ConfigurationStep.Builder()
            .name(stepName)
            .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                .name("Properties")
                .description("Declared properties")
                .properties(descriptors)
                .build()))
            .build();
    }

    private VersionedConfigurationStep createVersionedStep(final String name, final Map<String, VersionedConnectorValueReference> properties) {
        final VersionedConfigurationStep step = new VersionedConfigurationStep();
        step.setName(name);
        step.setProperties(new HashMap<>(properties));
        return step;
    }

    private VersionedConnectorValueReference createStringLiteralRef(final String value) {
        final VersionedConnectorValueReference ref = new VersionedConnectorValueReference();
        ref.setValueType("STRING_LITERAL");
        ref.setValue(value);
        return ref;
    }

    private ConnectorPropertyDescriptor createRequiredDefaultDescriptor(final String name, final String defaultValue) {
        return new ConnectorPropertyDescriptor.Builder()
            .name(name)
            .description(name)
            .required(true)
            .defaultValue(defaultValue)
            .build();
    }

    private ConnectorPropertyDescriptor createOptionalDescriptor(final String name) {
        return new ConnectorPropertyDescriptor.Builder()
            .name(name)
            .description(name)
            .required(false)
            .build();
    }

    private ConfigurationStep createConfigurationStep(final String name, final ConnectorPropertyDescriptor... descriptors) {
        return new ConfigurationStep.Builder()
            .name(name)
            .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                .name("General")
                .description("General")
                .properties(List.of(descriptors))
                .build()))
            .build();
    }

    private VersionedConnector createVersionedConnector(final String id, final String name, final VersionedConnectorState scheduledState,
                                                        final List<VersionedConfigurationStep> activeConfig) {
        final VersionedConnector vc = new VersionedConnector();
        vc.setInstanceIdentifier(id);
        vc.setName(name);
        vc.setScheduledState(scheduledState);
        vc.setActiveFlowConfiguration(activeConfig);
        vc.setWorkingFlowConfiguration(activeConfig);
        final Bundle bundle = new Bundle();
        bundle.setGroup("org.apache.nifi");
        bundle.setArtifact("nifi-test-connector-nar");
        bundle.setVersion("2.0.0");
        vc.setBundle(bundle);
        vc.setType("org.apache.nifi.test.TestConnector");
        return vc;
    }

    private StandardConnectorNode createRealConnectorNode(final String identifier, final Connector connector) throws FlowUpdateException {
        return createRealConnectorNode(identifier, connector, false);
    }

    private StandardConnectorNode createRealConnectorNode(final String identifier, final Connector connector, final boolean extensionMissing) throws FlowUpdateException {
        final SecretsManager secretsManager = mock(SecretsManager.class);
        when(secretsManager.getAllSecrets()).thenReturn(List.of());
        when(secretsManager.getSecrets(anySet())).thenReturn(Collections.emptyMap());
        return createRealConnectorNode(identifier, connector, extensionMissing, secretsManager);
    }

    private StandardConnectorNode createRealConnectorNode(final String identifier, final Connector connector, final boolean extensionMissing,
            final SecretsManager secretsManager) throws FlowUpdateException {
        final ExtensionManager extensionManager = mock(ExtensionManager.class);
        final AssetManager assetManager = mock(AssetManager.class);

        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);
        when(managedProcessGroup.purge()).thenReturn(CompletableFuture.completedFuture(null));
        when(managedProcessGroup.getQueueSize()).thenReturn(new QueueSize(0, 0L));
        when(managedProcessGroup.getIdentifier()).thenReturn("managed-group");
        when(managedProcessGroup.getProcessGroupIdentifier()).thenReturn("managed-group");
        when(managedProcessGroup.getVersionedComponentId()).thenReturn(Optional.of("managed-group-versioned"));
        when(managedProcessGroup.getName()).thenReturn("Managed Group");
        when(managedProcessGroup.getPosition()).thenReturn(new Position(0, 0));
        when(managedProcessGroup.getFlowFileConcurrency()).thenReturn(FlowFileConcurrency.UNBOUNDED);
        when(managedProcessGroup.getFlowFileOutboundPolicy()).thenReturn(FlowFileOutboundPolicy.STREAM_WHEN_AVAILABLE);
        when(managedProcessGroup.getExecutionEngine()).thenReturn(ExecutionEngine.INHERITED);
        when(managedProcessGroup.getProcessors()).thenReturn(Set.of());
        when(managedProcessGroup.getProcessGroups()).thenReturn(Set.of());
        when(managedProcessGroup.getInputPorts()).thenReturn(Set.of());
        when(managedProcessGroup.getOutputPorts()).thenReturn(Set.of());
        when(managedProcessGroup.getRemoteProcessGroups()).thenReturn(Set.of());
        when(managedProcessGroup.getControllerServices(false)).thenReturn(Set.of());
        when(managedProcessGroup.getConnections()).thenReturn(Set.of());
        final ProcessGroupLifecycle lifecycle = mock(ProcessGroupLifecycle.class);
        when(lifecycle.stop()).thenReturn(CompletableFuture.completedFuture(null));
        final ProcessGroupFacade rootGroup = mock(ProcessGroupFacade.class);
        when(rootGroup.getLifecycle()).thenReturn(lifecycle);
        final ProcessGroupFacadeFactory groupFacadeFactory = mock(ProcessGroupFacadeFactory.class);
        when(groupFacadeFactory.create(any(ProcessGroup.class), any(ComponentLog.class))).thenReturn(rootGroup);

        final FlowContextFactory flowContextFactory = new FlowContextFactory() {
            @Override
            public FrameworkFlowContext createActiveFlowContext(final String connectorId, final ComponentLog connectorLogger, final Bundle bundle) {
                final MutableConnectorConfigurationContext activeConfigurationContext =
                        new StandardConnectorConfigurationContext(assetManager, secretsManager);
                return new StandardFlowContext(managedProcessGroup, activeConfigurationContext,
                        groupFacadeFactory, mock(ParameterContextFacadeFactory.class),
                        connectorLogger, FlowContextType.ACTIVE, bundle);
            }

            @Override
            public FrameworkFlowContext createWorkingFlowContext(final String connectorId, final ComponentLog connectorLogger,
                    final MutableConnectorConfigurationContext currentConfiguration, final Bundle bundle) {
                return new StandardFlowContext(managedProcessGroup, currentConfiguration,
                        groupFacadeFactory, mock(ParameterContextFacadeFactory.class),
                        connectorLogger, FlowContextType.WORKING, bundle);
            }
        };

        final ConnectorStateTransition stateTransition = new StandardConnectorStateTransition("TestConnector-" + identifier);
        final ConnectorValidationTrigger validationTrigger = new ConnectorValidationTrigger() {
            @Override
            public void triggerAsync(final ConnectorNode node) {
                node.performValidation();
            }

            @Override
            public void trigger(final ConnectorNode node) {
                node.performValidation();
            }
        };

        final ComponentLog componentLog = new MockComponentLog("TestConnector", connector);
        final BundleCoordinate bundleCoordinate = new BundleCoordinate("org.apache.nifi", "test-standard-connector-node", "1.0.0");
        final ConnectorDetails connectorDetails = new ConnectorDetails(connector, bundleCoordinate, componentLog);

        final FlowManager flowManager = mock(FlowManager.class);
        final ConnectorFlowSnapshotMapper snapshotMapper = new ConnectorFlowSnapshotMapper(
            extensionManager, mock(ControllerServiceProvider.class), new InternalPassThroughPropertyEncryptionProvider());
        final StandardConnectorNode node = new StandardConnectorNode(
                identifier, flowManager, extensionManager, new MockStateManagerProvider(), null, connectorDetails,
                "TestConnector", connector.getClass().getCanonicalName(),
                new StandardConnectorConfigurationContext(assetManager, secretsManager),
                stateTransition, flowContextFactory, snapshotMapper, validationTrigger, extensionMissing);

        final FrameworkConnectorInitializationContext initializationContext = mock(FrameworkConnectorInitializationContext.class);
        when(initializationContext.getSecretsManager()).thenReturn(secretsManager);
        when(initializationContext.getAssetManager()).thenReturn(assetManager);

        node.initializeConnector(initializationContext);
        node.loadInitialFlow();
        return node;
    }

    private void seedWorkingConfiguration(final StandardConnectorNode connectorNode, final String stepName,
            final Map<String, String> properties) throws FlowUpdateException {
        final Map<String, ConnectorValueReference> references = new HashMap<>();
        for (final Map.Entry<String, String> entry : properties.entrySet()) {
            references.put(entry.getKey(), new StringLiteralValue(entry.getValue()));
        }
        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(stepName, new StepConfiguration(references));
        connectorNode.applyUpdate();
    }

    private StandardConnectorRepository createRepositoryWithShortTimeout(final ConnectorConfigurationProvider provider) {
        final StandardConnectorRepository repository = new StandardConnectorRepository();
        final ConnectorRepositoryInitializationContext initContext = mock(ConnectorRepositoryInitializationContext.class);
        when(initContext.getFlowManager()).thenReturn(mock(FlowManager.class));
        when(initContext.getExtensionManager()).thenReturn(mock(ExtensionManager.class));
        when(initContext.getAssetManager()).thenReturn(mock(AssetManager.class));
        when(initContext.getConnectorConfigurationProvider()).thenReturn(provider);
        when(initContext.getConnectorSyncTimeout()).thenReturn(Duration.ofSeconds(5));
        repository.initialize(initContext);
        return repository;
    }

    /**
     * Test connector that tracks invocations of onStepConfigured so tests can assert which
     * configuration steps were notified of changes.
     */
    private static class TrackingConnector extends AbstractConnector {
        private final Set<String> onStepConfiguredCalls = new HashSet<>();

        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return null;
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            return List.of();
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
            onStepConfiguredCalls.add(stepName);
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }

        public boolean wasOnStepConfiguredCalled(final String stepName) {
            return onStepConfiguredCalls.contains(stepName);
        }

        public void reset() {
            onStepConfiguredCalls.clear();
        }
    }

    @Test
    public void testInheritConfigurationMigratesActiveAndWorkingIndependently() throws FlowUpdateException {
        final MigratingConnector connector = new MigratingConnector();
        connector.setMigration(config -> config.forStep("step1").renameProperty("legacy", "renamed"));
        final StandardConnectorNode node = createRealConnectorNode("connector-1", connector);

        final Bundle bundle = new Bundle();
        bundle.setGroup("org.apache.nifi");
        bundle.setArtifact("test-bundle");
        bundle.setVersion("1.0.0");

        final VersionedConfigurationStep activeStep = createVersionedStep("step1",
                Map.of("legacy", createStringLiteralRef("active-value")));
        final VersionedConfigurationStep workingStep = createVersionedStep("step1",
                Map.of("legacy", createStringLiteralRef("working-value")));

        node.transitionStateForUpdating();
        node.prepareForUpdate();
        node.inheritConfiguration(List.of(activeStep), List.of(workingStep), bundle);

        assertNotSame(node.getActiveFlowContext().getConfigurationContext(),
                node.getWorkingFlowContext().getConfigurationContext());
        assertEquals("active-value",
                node.getActiveFlowContext().getConfigurationContext().getProperty("step1", "renamed").getValue());
        assertEquals("working-value",
                node.getWorkingFlowContext().getConfigurationContext().getProperty("step1", "renamed").getValue());
        assertFalse(node.getActiveFlowContext().getConfigurationContext().getPropertyNames("step1").contains("legacy"));
        assertFalse(node.getWorkingFlowContext().getConfigurationContext().getPropertyNames("step1").contains("legacy"));
    }

    @Test
    public void testInheritConfigurationInvokesMigratePropertiesWithEmptyStepLists() throws FlowUpdateException {
        final MigratingConnector connector = new MigratingConnector();
        connector.setMigration(config -> config.forStep("added-by-migration").setProperty("prop", "value"));
        final StandardConnectorNode node = createRealConnectorNode("connector-1", connector);

        final Bundle bundle = new Bundle();
        bundle.setGroup("org.apache.nifi");
        bundle.setArtifact("test-bundle");
        bundle.setVersion("1.0.0");

        node.transitionStateForUpdating();
        node.prepareForUpdate();
        node.inheritConfiguration(List.of(), List.of(), bundle);

        assertNotSame(node.getActiveFlowContext().getConfigurationContext(),
                node.getWorkingFlowContext().getConfigurationContext());
        assertEquals("value",
                node.getActiveFlowContext().getConfigurationContext().getProperty("added-by-migration", "prop").getValue());
        assertEquals("value",
                node.getWorkingFlowContext().getConfigurationContext().getProperty("added-by-migration", "prop").getValue());
    }

    @Test
    public void testMigratePropertiesRenamePropertyPropagatesToLiveConfiguration() throws FlowUpdateException {
        final MigratingConnector connector = new MigratingConnector();
        connector.setMigration(config -> config.forStep("step1").renameProperty("legacy", "renamed"));
        final StandardConnectorNode node = createRealConnectorNode("connector-1", connector);

        final Bundle bundle = new Bundle();
        bundle.setGroup("org.apache.nifi");
        bundle.setArtifact("test-bundle");
        bundle.setVersion("1.0.0");

        final VersionedConfigurationStep step = createVersionedStep("step1", Map.of("legacy", createStringLiteralRef("kept-value")));
        node.transitionStateForUpdating();
        node.prepareForUpdate();
        node.inheritConfiguration(List.of(step), List.of(step), bundle);

        final Set<String> workingPropertyNames = node.getWorkingFlowContext().getConfigurationContext().getPropertyNames("step1");
        assertTrue(workingPropertyNames.contains("renamed"));
        assertFalse(workingPropertyNames.contains("legacy"));
        assertEquals("kept-value", node.getWorkingFlowContext().getConfigurationContext().getProperty("step1", "renamed").getValue());

        final Set<String> activePropertyNames = node.getActiveFlowContext().getConfigurationContext().getPropertyNames("step1");
        assertTrue(activePropertyNames.contains("renamed"));
        assertFalse(activePropertyNames.contains("legacy"));
    }

    @Test
    public void testMigratePropertiesRemovePropertyPropagatesToLiveConfiguration() throws FlowUpdateException {
        final MigratingConnector connector = new MigratingConnector();
        connector.setMigration(config -> config.forStep("step1").removeProperty("obsolete"));
        final StandardConnectorNode node = createRealConnectorNode("connector-1", connector);

        final Bundle bundle = new Bundle();
        bundle.setGroup("org.apache.nifi");
        bundle.setArtifact("test-bundle");
        bundle.setVersion("1.0.0");

        final VersionedConfigurationStep step = createVersionedStep("step1",
                Map.of("obsolete", createStringLiteralRef("gone"), "kept", createStringLiteralRef("value")));
        node.transitionStateForUpdating();
        node.prepareForUpdate();
        node.inheritConfiguration(List.of(step), List.of(step), bundle);

        final Set<String> propertyNames = node.getWorkingFlowContext().getConfigurationContext().getPropertyNames("step1");
        assertFalse(propertyNames.contains("obsolete"));
        assertTrue(propertyNames.contains("kept"));
    }

    @Test
    public void testMigratePropertiesAddPropertyPropagatesToLiveConfiguration() throws FlowUpdateException {
        final MigratingConnector connector = new MigratingConnector();
        connector.setMigration(config -> config.forStep("step1").setProperty("added", "new-value"));
        final StandardConnectorNode node = createRealConnectorNode("connector-1", connector);

        final Bundle bundle = new Bundle();
        bundle.setGroup("org.apache.nifi");
        bundle.setArtifact("test-bundle");
        bundle.setVersion("1.0.0");

        final VersionedConfigurationStep step = createVersionedStep("step1", Map.of("original", createStringLiteralRef("v")));
        node.transitionStateForUpdating();
        node.prepareForUpdate();
        node.inheritConfiguration(List.of(step), List.of(step), bundle);

        final Set<String> propertyNames = node.getWorkingFlowContext().getConfigurationContext().getPropertyNames("step1");
        assertTrue(propertyNames.contains("added"));
        assertEquals("new-value", node.getWorkingFlowContext().getConfigurationContext().getProperty("step1", "added").getValue());
    }

    @Test
    public void testMigratePropertiesRenameStepPreservesAllPropertiesAndFiresCallback() throws FlowUpdateException {
        final MigratingConnector connector = new MigratingConnector();
        connector.setMigration(config -> config.renameStep("old-step", "new-step"));
        final StandardConnectorNode node = createRealConnectorNode("connector-1", connector);

        final Bundle bundle = new Bundle();
        bundle.setGroup("org.apache.nifi");
        bundle.setArtifact("test-bundle");
        bundle.setVersion("1.0.0");

        final VersionedConfigurationStep step = createVersionedStep("old-step",
                Map.of("a", createStringLiteralRef("A"), "b", createStringLiteralRef("B")));
        node.transitionStateForUpdating();
        node.prepareForUpdate();
        node.inheritConfiguration(List.of(step), List.of(step), bundle);

        assertTrue(node.getWorkingFlowContext().getConfigurationContext().getPropertyNames("old-step").isEmpty());
        final Set<String> newStepProperties = node.getWorkingFlowContext().getConfigurationContext().getPropertyNames("new-step");
        assertEquals(Set.of("a", "b"), newStepProperties);
        assertEquals("A", node.getWorkingFlowContext().getConfigurationContext().getProperty("new-step", "a").getValue());
        assertEquals("B", node.getWorkingFlowContext().getConfigurationContext().getProperty("new-step", "b").getValue());

        assertTrue(connector.wasOnStepConfiguredCalled("new-step"));
    }

    @Test
    public void testMigratePropertiesRemoveStepDropsAllProperties() throws FlowUpdateException {
        final MigratingConnector connector = new MigratingConnector();
        connector.setMigration(config -> config.removeStep("obsolete-step"));
        final StandardConnectorNode node = createRealConnectorNode("connector-1", connector);

        final Bundle bundle = new Bundle();
        bundle.setGroup("org.apache.nifi");
        bundle.setArtifact("test-bundle");
        bundle.setVersion("1.0.0");

        final VersionedConfigurationStep obsolete = createVersionedStep("obsolete-step", Map.of("a", createStringLiteralRef("A")));
        final VersionedConfigurationStep survivor = createVersionedStep("survivor", Map.of("b", createStringLiteralRef("B")));
        node.transitionStateForUpdating();
        node.prepareForUpdate();
        node.inheritConfiguration(List.of(obsolete, survivor), List.of(obsolete, survivor), bundle);

        assertTrue(node.getWorkingFlowContext().getConfigurationContext().getPropertyNames("obsolete-step").isEmpty());
        assertEquals(Set.of("b"), node.getWorkingFlowContext().getConfigurationContext().getPropertyNames("survivor"));
    }

    /**
     * Declares a step that {@code migrateProperties} always removes while keeping the step and its required default in
     * {@code getConfigurationSteps}.
     */
    private static class StepRemovingConnector extends AbstractConnector {
        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return null;
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public void migrateProperties(final ConnectorPropertyConfiguration configuration) {
            configuration.removeStep("legacy");
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor greeting = new ConnectorPropertyDescriptor.Builder()
                .name("Greeting")
                .description("Greeting")
                .required(true)
                .defaultValue("Hello")
                .build();
            final ConfigurationStep settings = new ConfigurationStep.Builder()
                .name("settings")
                .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                    .name("General")
                    .description("General")
                    .properties(List.of(greeting))
                    .build()))
                .build();

            final ConnectorPropertyDescriptor legacyProperty = new ConnectorPropertyDescriptor.Builder()
                .name("Legacy Property")
                .description("Legacy property")
                .required(true)
                .defaultValue("old")
                .build();
            final ConfigurationStep legacy = new ConfigurationStep.Builder()
                .name("legacy")
                .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                    .name("Legacy")
                    .description("Legacy")
                    .properties(List.of(legacyProperty))
                    .build()))
                .build();
            return List.of(settings, legacy);
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }
    }

    @Test
    public void testSyncInfersMissingManagedFlowBundleAndRegistersEvolution() throws Exception {
        final StandardConnectorNode connectorNode = createRealConnectorNode("connector-1", new FlowEvolutionHookConnector());
        final StandardConnectorRepository repository = createRepositoryWithShortTimeout(null);
        repository.restoreConnector(connectorNode);
        final VersionedProcessGroup persisted = flowGroup("outgoing-flow");
        final Bundle outgoingBundle = new Bundle("org.apache.nifi", "test-standard-connector-node", "0.9.0");
        final VersionedConnector versioned = versionedConnector(outgoingBundle, persisted);
        assertNull(versioned.getManagedFlowBundle());

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertNotEquals(ConnectorSyncResult.Outcome.FAILED, result.getOutcome());
        assertTrue(connectorNode.isPendingFlowEvolution());
        assertEquals("0.9.0", connectorNode.getAuthoritativeFlowSnapshot().bundle().getVersion());
    }

    /**
     * A reconnecting node re-syncs an existing Connector that has no snapshot yet, so the live flow is captured.
     */
    @Test
    public void testSyncWithoutPersistedFlowUsesLoadedBundleWithoutEvolution() throws Exception {
        final StandardConnectorNode connectorNode = createRealConnectorNode("connector-1", new FlowEvolutionHookConnector());
        final StandardConnectorRepository repository = createRepositoryWithShortTimeout(null);
        repository.restoreConnector(connectorNode);
        final Bundle matchingBundle = new Bundle("org.apache.nifi", "test-standard-connector-node", "1.0.0");

        final ConnectorSyncResult result = repository.syncConnector(versionedConnector(matchingBundle, null));

        assertNotEquals(ConnectorSyncResult.Outcome.FAILED, result.getOutcome());
        assertFalse(connectorNode.isPendingFlowEvolution());
        assertEquals("1.0.0", connectorNode.getAuthoritativeFlowSnapshot().bundle().getVersion());
    }

    /**
     * A persisted group on the loaded bundle is not adopted, so the node keeps the snapshot it holds: the live flow, or the
     * pre-upgrade flow of an evolution that has not run on this node yet.
     */
    @Test
    public void testSameBundleSyncKeepsHeldSnapshot() throws Exception {
        final Bundle loadedBundle = new Bundle("org.apache.nifi", "test-standard-connector-node", "1.0.0");

        final StandardConnectorNode liveNode = createRealConnectorNode("connector-1", new FlowEvolutionHookConnector());
        final StandardConnectorRepository liveRepository = createRepositoryWithShortTimeout(null);
        liveRepository.restoreConnector(liveNode);
        final ConnectorSyncResult liveResult = liveRepository.syncConnector(versionedConnector(loadedBundle, flowGroup("persisted-flow")));
        assertNotEquals(ConnectorSyncResult.Outcome.FAILED, liveResult.getOutcome());
        assertFalse(liveNode.isPendingFlowEvolution());
        assertNotEquals("persisted-flow", liveNode.getAuthoritativeFlowSnapshot().flow().getName());

        final StandardConnectorNode pendingNode = pendingEvolutionNode("connector-1", new FlowEvolutionHookConnector());
        final StandardConnectorRepository pendingRepository = createRepositoryWithShortTimeout(null);
        pendingRepository.restoreConnector(pendingNode);
        final ConnectorSyncResult pendingResult = pendingRepository.syncConnector(versionedConnector(loadedBundle, flowGroup("persisted-flow")));
        assertNotEquals(ConnectorSyncResult.Outcome.FAILED, pendingResult.getOutcome());
        assertTrue(pendingNode.isPendingFlowEvolution());
        assertEquals(outgoingSnapshotBundle().getVersion(), pendingNode.getAuthoritativeFlowSnapshot().bundle().getVersion());
    }

    /**
     * A same-bundle restart rebuilds the managed flow from the persisted configuration, giving the Connector the resolved secret
     * behind its sensitive parameter, and does not restore the persisted managed group over the rebuilt flow.
     */
    @Test
    public void testSameBundleSyncRebuildsFlowWithSecretDerivedParameter() throws Exception {
        final Secret secret = mock(Secret.class);
        when(secret.getValue()).thenReturn("resolved-secret");
        final SecretsManager secretsManager = mock(SecretsManager.class);
        when(secretsManager.getAllSecrets()).thenReturn(List.of());
        when(secretsManager.getSecrets(anySet())).thenAnswer(invocation -> {
            final Set<SecretReference> references = invocation.getArgument(0);
            return references.stream().collect(Collectors.toMap(Function.identity(), reference -> secret));
        });
        final SecretParameterConnector connector = new SecretParameterConnector();
        final StandardConnectorNode connectorNode = createRealConnectorNode("connector-1", connector, false, secretsManager);
        final StandardConnectorRepository repository = createRepositoryWithShortTimeout(null);
        repository.restoreConnector(connectorNode);

        final VersionedConnectorValueReference secretReference = new VersionedConnectorValueReference();
        secretReference.setValueType(ConnectorValueType.SECRET_REFERENCE.name());
        secretReference.setProviderId("provider-id");
        secretReference.setProviderName("Provider");
        secretReference.setSecretName("password");
        secretReference.setFullyQualifiedSecretName("Provider.password");
        final List<VersionedConfigurationStep> persistedConfiguration = List.of(createVersionedStep(SecretParameterConnector.STEP, Map.of(
            SecretParameterConnector.PASSWORD, secretReference)));
        final VersionedConnector versioned = versionedConnector(new Bundle("org.apache.nifi", "test-standard-connector-node", "1.0.0"), flowGroup("persisted-flow"));
        versioned.setType(SecretParameterConnector.class.getName());
        versioned.setActiveFlowConfiguration(persistedConfiguration);
        versioned.setWorkingFlowConfiguration(persistedConfiguration);

        final ConnectorSyncResult result = repository.syncConnector(versioned);

        assertEquals(ConnectorSyncResult.Outcome.SYNCED, result.getOutcome());
        assertEquals("resolved-secret", connector.appliedPassword);
        verify(connectorNode.getActiveFlowContext().getManagedProcessGroup(), never()).restoreFlowPreservingIdentifiers(any(), any());
        assertFalse(connectorNode.isPendingFlowEvolution());
        assertNotEquals("persisted-flow", connectorNode.getAuthoritativeFlowSnapshot().flow().getName());
    }

    @Test
    public void testPersistedComponentBundleResolution() throws Exception {
        final StandardConnectorNode ambiguous = createRealConnectorNode("connector-1", new FlowEvolutionHookConnector());
        final StandardConnectorRepository ambiguousRepository = createRepositoryWithShortTimeout(null);
        ambiguousRepository.restoreConnector(ambiguous);
        useBundleLookup(ambiguous, List.of(
            componentBundle("org.apache.nifi", "processor-nar", "2.0.0"),
            componentBundle("org.apache.nifi", "processor-nar", "3.0.0")));
        final VersionedProcessGroup ambiguousFlow = componentGroup("outgoing-flow", componentBundle("org.apache.nifi", "processor-nar", "1.0.0"));
        ambiguousRepository.syncConnector(versionedConnector(new Bundle("org.apache.nifi", "test-nar", "1.0.0"), ambiguousFlow));
        assertEquals("1.0.0", ambiguousFlow.getProcessors().iterator().next().getBundle().getVersion());
        assertEquals("1.0.0", ambiguous.getAuthoritativeFlowSnapshot().flow().getProcessors().iterator().next().getBundle().getVersion());

        final StandardConnectorNode ghost = createRealConnectorNode("connector-1", new FlowEvolutionHookConnector(), true);
        final StandardConnectorRepository ghostRepository = createRepositoryWithShortTimeout(null);
        ghostRepository.restoreConnector(ghost);
        useBundleLookup(ghost, List.of(componentBundle("org.apache.nifi", "processor-nar", "2.0.0")));
        final VersionedProcessGroup ghostFlow = componentGroup("ghost-flow", componentBundle("org.apache.nifi", "processor-nar", "1.0.0"));
        ghostRepository.syncConnector(versionedConnector(new Bundle("org.apache.nifi", "test-nar", "1.0.0"), ghostFlow));
        assertTrue(ghost.isExtensionMissing());
        assertEquals("1.0.0", ghostFlow.getProcessors().iterator().next().getBundle().getVersion());
        assertEquals("1.0.0", ghost.getAuthoritativeFlowSnapshot().flow().getProcessors().iterator().next().getBundle().getVersion());
    }

    @Test
    public void testGhostSyncRestoreFailureFlagsConnectorAndAdoptsSnapshot() throws Exception {
        final StandardConnectorNode connectorNode = createRealConnectorNode("connector-1", new FlowEvolutionHookConnector(), true);
        final StandardConnectorRepository repository = createRepositoryWithShortTimeout(null);
        repository.restoreConnector(connectorNode);
        doThrow(new IllegalStateException("Expected restore failure")).when(connectorNode.getActiveFlowContext().getManagedProcessGroup())
            .restoreFlowPreservingIdentifiers(any(), eq(ResumeComponentState.LEAVE_STOPPED));
        final VersionedProcessGroup persisted = flowGroup("ghost-flow");

        final ConnectorSyncResult result = repository.syncConnector(
            versionedConnector(new Bundle("org.apache.nifi", "test-nar", "1.0.0"), persisted));

        assertNotEquals(ConnectorSyncResult.Outcome.FAILED, result.getOutcome());
        assertTrue(connectorNode.isManagedFlowRestoreFailed());
        assertEquals("ghost-flow", connectorNode.getAuthoritativeFlowSnapshot().flow().getName());
    }

    @Test
    public void testPersistenceFailureAfterApplyLeavesUpdateFailedAndLaterStartRunsNewFlow() throws Exception {
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        final StandardConnectorNode connectorNode = pendingEvolutionNode("persistence-failure", connector);
        final StandardConnectorRepository repository = createRepositoryWithShortTimeout(null);
        final ConnectorUpdateContext persistenceContext = () -> {
            throw new IllegalStateException("Expected persistence failure");
        };

        assertThrows(ExecutionException.class, () -> repository.startConnector(connectorNode, persistenceContext).get(5, TimeUnit.SECONDS));
        assertEquals(ConnectorState.UPDATE_FAILED, connectorNode.getCurrentState());
        assertFalse(connectorNode.isPendingFlowEvolution());
        assertEquals(FlowEvolutionStatus.INACTIVE, connectorNode.getReportedFlowEvolutionStatus());
        assertEquals(1, connector.hookCalls);
        assertEquals(1, connector.prepareCalls);
        assertEquals(1, connector.applyCalls);

        repository.startConnector(connectorNode, persistenceContext).get(5, TimeUnit.SECONDS);
        assertEquals(1, connector.hookCalls);
        assertEquals(1, connector.prepareCalls);
        assertEquals(1, connector.applyCalls);
        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());
    }

    @Test
    public void testConfigurationUpdateSavesAgainWithRestoredState() throws Exception {
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        final StandardConnectorNode connectorNode = createRealConnectorNode("configuration-save", connector);
        final AssetManager assetManager = mock(AssetManager.class);
        final StandardConnectorRepository repository = createRepositoryWithProviderAndAssetManager(null, assetManager);
        repository.addConnector(connectorNode);
        repository.startConnector(connectorNode, NO_OP_PERSISTENCE).get(5, TimeUnit.SECONDS);
        final List<ConnectorState> savedStates = new CopyOnWriteArrayList<>();

        repository.applyUpdate(connectorNode, () -> savedStates.add(connectorNode.getDesiredState()));
        verify(assetManager, timeout(5000)).getAssets("configuration-save");
        assertEquals(List.of(ConnectorState.UPDATED, ConnectorState.RUNNING), savedStates);
        assertEquals(1, connector.prepareCalls);
        assertEquals(1, connector.applyCalls);
        assertEquals(ConnectorState.RUNNING, connectorNode.getDesiredState());
    }

    private StandardConnectorNode pendingEvolutionNode(final String identifier, final Connector connector) throws Exception {
        final StandardConnectorNode connectorNode = createRealConnectorNode(identifier, connector);
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());
        return connectorNode;
    }

    private VersionedConnector versionedConnector(final Bundle bundle, final VersionedProcessGroup managed) {
        final VersionedConnector versioned = createVersionedConnector("connector-1", "Connector", VersionedConnectorState.ENABLED, List.of());
        versioned.setBundle(bundle);
        versioned.setManagedProcessGroup(managed);
        versioned.setType(FlowEvolutionHookConnector.class.getName());
        return versioned;
    }

    private static void useBundleLookup(final StandardConnectorNode connectorNode, final List<Bundle> availableBundles) {
        final ComponentBundleLookup bundleLookup = mock(ComponentBundleLookup.class);
        when(bundleLookup.getAvailableBundles(anyString())).thenReturn(availableBundles);
        connectorNode.initializeConnector(new StandardConnectorInitializationContext.Builder()
            .identifier(connectorNode.getIdentifier())
            .name("Connector")
            .componentLog(connectorNode.getComponentLog())
            .secretsManager(mock(SecretsManager.class))
            .assetManager(mock(AssetManager.class))
            .componentBundleLookup(bundleLookup)
            .build());
    }

    private static VersionedProcessGroup flowGroup(final String name) {
        final VersionedProcessGroup group = new VersionedProcessGroup();
        group.setName(name);
        group.setIdentifier(name);
        return group;
    }

    private static Bundle outgoingSnapshotBundle() {
        return new Bundle("org.apache.nifi", "test-standard-connector-node", "0.9.0");
    }

    private static Bundle componentBundle(final String group, final String artifact, final String version) {
        final Bundle bundle = new Bundle();
        bundle.setGroup(group);
        bundle.setArtifact(artifact);
        bundle.setVersion(version);
        return bundle;
    }

    private static VersionedProcessGroup componentGroup(final String name, final Bundle bundle) {
        final VersionedProcessor processor = new VersionedProcessor();
        processor.setIdentifier("processor-1");
        processor.setName("Generate");
        processor.setType("org.example.Generate");
        processor.setBundle(bundle);
        processor.setComponentType(ComponentType.PROCESSOR);

        final VersionedControllerService service = new VersionedControllerService();
        service.setIdentifier("service-1");
        service.setName("Service");
        service.setType("org.example.Service");
        service.setBundle(new Bundle(bundle.getGroup(), bundle.getArtifact(), bundle.getVersion()));
        service.setComponentType(ComponentType.CONTROLLER_SERVICE);

        final VersionedProcessGroup group = flowGroup(name);
        group.setProcessors(new HashSet<>(Set.of(processor)));
        group.setControllerServices(new HashSet<>(Set.of(service)));
        return group;
    }

    /**
     * Sets a sensitive parameter from its secret-backed Password property when its flow is built.
     */
    private static class SecretParameterConnector extends FlowEvolutionHookConnector {
        private static final String STEP = "settings";
        private static final String PASSWORD = "Password";

        private volatile String appliedPassword;

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor password = new ConnectorPropertyDescriptor.Builder()
                .name(PASSWORD)
                .description(PASSWORD)
                .type(PropertyType.SECRET)
                .build();
            return List.of(new ConfigurationStep.Builder()
                .name(STEP)
                .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                    .name("General")
                    .description("General")
                    .properties(List.of(password))
                    .build()))
                .build());
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) throws FlowUpdateException {
            super.applyUpdate(workingContext, activeContext);
            appliedPassword = workingContext.getConfigurationContext().getProperty(STEP, PASSWORD).getValue();
        }
    }

    private static class MigratingConnector extends TrackingConnector {
        private java.util.function.Consumer<ConnectorPropertyConfiguration> migration = config -> { };

        public void setMigration(final java.util.function.Consumer<ConnectorPropertyConfiguration> migration) {
            this.migration = migration;
        }

        @Override
        public void migrateProperties(final ConnectorPropertyConfiguration config) {
            migration.accept(config);
        }
    }

    private static class FailOnceMigratingConnector extends MigratingConnector {
        private int configuredInvocations;

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor currentProperty = new ConnectorPropertyDescriptor.Builder()
                .name("Current Property")
                .description("Current property")
                .build();
            return List.of(new ConfigurationStep.Builder()
                .name("step1")
                .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                    .name("General")
                    .description("General")
                    .properties(List.of(currentProperty))
                    .build()))
                .build());
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
            configuredInvocations++;
            if (configuredInvocations == 2) {
                throw new IllegalStateException("Configuration callback failed");
            }

            super.onStepConfigured(stepName, workingContext);
        }

        private int getConfiguredInvocations() {
            return configuredInvocations;
        }
    }
}
