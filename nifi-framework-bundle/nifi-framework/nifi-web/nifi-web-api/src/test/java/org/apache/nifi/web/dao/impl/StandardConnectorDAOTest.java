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
package org.apache.nifi.web.dao.impl;

import org.apache.nifi.bundle.Bundle;
import org.apache.nifi.bundle.BundleCoordinate;
import org.apache.nifi.bundle.BundleDetails;
import org.apache.nifi.components.AllowableValue;
import org.apache.nifi.components.DescribedValue;
import org.apache.nifi.components.connector.ConnectorConfiguration;
import org.apache.nifi.components.connector.ConnectorNode;
import org.apache.nifi.components.connector.ConnectorRepository;
import org.apache.nifi.components.connector.ConnectorSyncMode;
import org.apache.nifi.components.connector.ConnectorUpdateContext;
import org.apache.nifi.components.connector.FlowUpdateException;
import org.apache.nifi.components.connector.FrameworkFlowContext;
import org.apache.nifi.components.connector.MutableConnectorConfigurationContext;
import org.apache.nifi.controller.FlowController;
import org.apache.nifi.controller.ReloadComponent;
import org.apache.nifi.nar.ExtensionManager;
import org.apache.nifi.web.NiFiCoreException;
import org.apache.nifi.web.ResourceNotFoundException;
import org.apache.nifi.web.api.dto.BundleDTO;
import org.apache.nifi.web.api.dto.ConfigurationStepConfigurationDTO;
import org.apache.nifi.web.api.dto.ConnectorDTO;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.io.File;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class StandardConnectorDAOTest {

    private StandardConnectorDAO connectorDAO;

    @Mock
    private FlowController flowController;

    @Mock
    private ConnectorRepository connectorRepository;

    @Mock
    private ConnectorNode connectorNode;

    @Mock
    private ConnectorUpdateContext connectorUpdateContext;

    @Mock
    private FrameworkFlowContext frameworkFlowContext;

    @Mock
    private MutableConnectorConfigurationContext configurationContext;

    @Mock
    private ConnectorConfiguration connectorConfiguration;

    private static final String CONNECTOR_ID = "test-connector-id";
    private static final String STEP_NAME = "test-step";
    private static final String PROPERTY_NAME = "test-property";
    private static final String CANONICAL_CLASS_NAME = "org.apache.nifi.connectors.TestConnector";
    private static final BundleCoordinate EXISTING_COORDINATE = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "1.0.0");
    private static final BundleCoordinate INCOMING_COORDINATE = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "2.0.0");

    @BeforeEach
    void setUp() {
        connectorDAO = new StandardConnectorDAO();
        connectorDAO.setFlowController(flowController);

        when(flowController.getConnectorRepository()).thenReturn(connectorRepository);

        final MutableConnectorConfigurationContext configContext = mock(MutableConnectorConfigurationContext.class);
        when(configContext.toConnectorConfiguration()).thenReturn(mock(ConnectorConfiguration.class));
        final FrameworkFlowContext activeContext = mock(FrameworkFlowContext.class);
        when(activeContext.getConfigurationContext()).thenReturn(configContext);
        when(connectorNode.getActiveFlowContext()).thenReturn(activeContext);
    }

    @Test
    void testApplyConnectorUpdate() throws Exception {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);

        connectorDAO.applyConnectorUpdate(CONNECTOR_ID, connectorUpdateContext);

        verify(connectorRepository).getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY);
        verify(connectorRepository).applyUpdate(connectorNode, connectorUpdateContext);
    }

    @Test
    void testApplyConnectorUpdateWithNonExistentConnector() throws Exception {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(null);

        final ResourceNotFoundException exception = assertThrows(ResourceNotFoundException.class, () ->
            connectorDAO.applyConnectorUpdate(CONNECTOR_ID, connectorUpdateContext)
        );

        assertEquals("Could not find Connector with ID " + CONNECTOR_ID, exception.getMessage());
        verify(connectorRepository).getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY);
        verify(connectorRepository, never()).applyUpdate(any(ConnectorNode.class), any(ConnectorUpdateContext.class));
    }

    @Test
    void testApplyConnectorUpdateWithFlowUpdateException() throws Exception {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        doThrow(new FlowUpdateException("Flow update failed")).when(connectorRepository).applyUpdate(connectorNode, connectorUpdateContext);

        final NiFiCoreException exception = assertThrows(NiFiCoreException.class, () ->
            connectorDAO.applyConnectorUpdate(CONNECTOR_ID, connectorUpdateContext)
        );

        assertEquals("Failed to apply connector update: org.apache.nifi.components.connector.FlowUpdateException: Flow update failed", exception.getMessage());
        verify(connectorRepository).getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY);
        verify(connectorRepository).applyUpdate(connectorNode, connectorUpdateContext);
    }

    @Test
    void testApplyConnectorUpdateWithRuntimeException() throws Exception {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        doThrow(new RuntimeException("Test exception")).when(connectorRepository).applyUpdate(connectorNode, connectorUpdateContext);

        final NiFiCoreException exception = assertThrows(NiFiCoreException.class, () ->
            connectorDAO.applyConnectorUpdate(CONNECTOR_ID, connectorUpdateContext)
        );

        assertEquals("Failed to apply connector update: java.lang.RuntimeException: Test exception", exception.getMessage());
        verify(connectorRepository).getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY);
        verify(connectorRepository).applyUpdate(connectorNode, connectorUpdateContext);
    }

    @Test
    void testApplyConnectorUpdateWithNullException() throws Exception {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        doThrow(new RuntimeException()).when(connectorRepository).applyUpdate(connectorNode, connectorUpdateContext);

        final NiFiCoreException exception = assertThrows(NiFiCoreException.class, () ->
            connectorDAO.applyConnectorUpdate(CONNECTOR_ID, connectorUpdateContext)
        );

        assertEquals("Failed to apply connector update: java.lang.RuntimeException", exception.getMessage());
        verify(connectorRepository).getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY);
        verify(connectorRepository).applyUpdate(connectorNode, connectorUpdateContext);
    }

    @Test
    void testGetConnectorWithNonExistentId() {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.SYNC_WITH_PROVIDER)).thenReturn(null);

        assertThrows(ResourceNotFoundException.class, () ->
            connectorDAO.getConnector(CONNECTOR_ID)
        );

        verify(connectorRepository).getConnector(CONNECTOR_ID, ConnectorSyncMode.SYNC_WITH_PROVIDER);
    }

    @Test
    void testGetConnectorSuccess() {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.SYNC_WITH_PROVIDER)).thenReturn(connectorNode);

        final ConnectorNode result = connectorDAO.getConnector(CONNECTOR_ID);

        assertEquals(connectorNode, result);
        verify(connectorRepository).getConnector(CONNECTOR_ID, ConnectorSyncMode.SYNC_WITH_PROVIDER);
    }

    @Test
    void testGetConnectorsDoesNotSyncWithProvider() {
        when(connectorRepository.getConnectors(ConnectorSyncMode.LOCAL_ONLY)).thenReturn(List.of(connectorNode));

        final List<ConnectorNode> result = connectorDAO.getConnectors();

        assertEquals(List.of(connectorNode), result);
        verify(connectorRepository).getConnectors(ConnectorSyncMode.LOCAL_ONLY);
        verify(connectorRepository, never()).getConnectors(ConnectorSyncMode.SYNC_WITH_PROVIDER);
    }

    @Test
    void testVerifyApplyConnectorUpdateDelegatesToRepository() {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        doThrow(new IllegalStateException("update already in progress")).when(connectorRepository).verifyApplyUpdate(connectorNode);

        assertThrows(IllegalStateException.class, () -> connectorDAO.verifyApplyConnectorUpdate(CONNECTOR_ID));

        verify(connectorRepository, never()).getConnector(CONNECTOR_ID, ConnectorSyncMode.SYNC_WITH_PROVIDER);
    }

    @Test
    void testVerifyUpdateConnectorConfigurationStepDelegatesToRepository() {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        doThrow(new IllegalStateException("update in progress")).when(connectorRepository).verifyConfigureConnector(connectorNode);

        assertThrows(IllegalStateException.class, () -> connectorDAO.verifyUpdateConnectorConfigurationStep(CONNECTOR_ID));

        verify(connectorRepository, never()).getConnector(CONNECTOR_ID, ConnectorSyncMode.SYNC_WITH_PROVIDER);
    }

    @Test
    void testVerifyDiscardWorkingConfigurationDelegatesToRepository() {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        doThrow(new IllegalStateException("update in progress")).when(connectorRepository).verifyDiscardWorkingConfiguration(connectorNode);

        assertThrows(IllegalStateException.class, () -> connectorDAO.verifyDiscardWorkingConfiguration(CONNECTOR_ID));

        verify(connectorRepository, never()).getConnector(CONNECTOR_ID, ConnectorSyncMode.SYNC_WITH_PROVIDER);
    }

    @Test
    void testVerifyDiscardWorkingConfigurationWithNonExistentConnector() {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(null);

        assertThrows(ResourceNotFoundException.class, () -> connectorDAO.verifyDiscardWorkingConfiguration(CONNECTOR_ID));
    }

    @Test
    void testVerifyUpdateConnectorDelegatesRenameToRepository() {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        doThrow(new IllegalStateException("update in progress")).when(connectorRepository).verifyConfigureConnector(connectorNode);

        final ConnectorDTO connectorDTO = new ConnectorDTO();
        connectorDTO.setId(CONNECTOR_ID);
        connectorDAO.verifyUpdateConnector(connectorDTO);

        connectorDTO.setName("New Name");
        assertThrows(IllegalStateException.class, () -> connectorDAO.verifyUpdateConnector(connectorDTO));

        verify(connectorRepository, never()).getConnector(CONNECTOR_ID, ConnectorSyncMode.SYNC_WITH_PROVIDER);
    }

    @Test
    void testVerifyCreateAssetDelegatesToRepository() {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        doThrow(new IllegalStateException("update in progress")).when(connectorRepository).verifyStoreAsset(connectorNode);

        assertThrows(IllegalStateException.class, () -> connectorDAO.verifyCreateAsset(CONNECTOR_ID));

        verify(connectorRepository, never()).getConnector(CONNECTOR_ID, ConnectorSyncMode.SYNC_WITH_PROVIDER);
    }

    @Test
    void testGetConnectorLocalOnly() {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);

        final ConnectorNode result = connectorDAO.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY);

        assertEquals(connectorNode, result);
        verify(connectorRepository).getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY);
        verify(connectorRepository, never()).getConnector(CONNECTOR_ID, ConnectorSyncMode.SYNC_WITH_PROVIDER);
    }

    @Test
    void testGetConnectorLocalOnlyWithNonExistentId() {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(null);

        assertThrows(ResourceNotFoundException.class, () ->
            connectorDAO.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)
        );

        verify(connectorRepository).getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY);
    }

    @Test
    void testFetchAllowableValuesWithoutFilter() {
        final List<DescribedValue> expectedValues = List.of(
            new AllowableValue("value1", "Value 1", "First value"),
            new AllowableValue("value2", "Value 2", "Second value")
        );
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.fetchAllowableValues(STEP_NAME, PROPERTY_NAME)).thenReturn(expectedValues);

        final List<DescribedValue> result = connectorDAO.fetchAllowableValues(CONNECTOR_ID, STEP_NAME, PROPERTY_NAME, null);

        assertEquals(expectedValues, result);
        verify(connectorNode).fetchAllowableValues(STEP_NAME, PROPERTY_NAME);
        verify(connectorNode, never()).fetchAllowableValues(any(), any(), any());
    }

    @Test
    void testFetchAllowableValuesWithEmptyFilter() {
        final List<DescribedValue> expectedValues = List.of(
            new AllowableValue("value1", "Value 1", "First value")
        );
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.fetchAllowableValues(STEP_NAME, PROPERTY_NAME)).thenReturn(expectedValues);

        final List<DescribedValue> result = connectorDAO.fetchAllowableValues(CONNECTOR_ID, STEP_NAME, PROPERTY_NAME, "");

        assertEquals(expectedValues, result);
        verify(connectorNode).fetchAllowableValues(STEP_NAME, PROPERTY_NAME);
        verify(connectorNode, never()).fetchAllowableValues(any(), any(), any());
    }

    @Test
    void testFetchAllowableValuesWithFilter() {
        final String filter = "test-filter";
        final List<DescribedValue> expectedValues = List.of(
            new AllowableValue("filtered-value", "Filtered Value", "Filtered result")
        );
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.fetchAllowableValues(STEP_NAME, PROPERTY_NAME, filter)).thenReturn(expectedValues);

        final List<DescribedValue> result = connectorDAO.fetchAllowableValues(CONNECTOR_ID, STEP_NAME, PROPERTY_NAME, filter);

        assertEquals(expectedValues, result);
        verify(connectorNode).fetchAllowableValues(STEP_NAME, PROPERTY_NAME, filter);
        verify(connectorNode, never()).fetchAllowableValues(STEP_NAME, PROPERTY_NAME);
    }

    @Test
    void testFetchAllowableValuesWithNonExistentConnector() {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(null);

        assertThrows(ResourceNotFoundException.class, () ->
            connectorDAO.fetchAllowableValues(CONNECTOR_ID, STEP_NAME, PROPERTY_NAME, null)
        );

        verify(connectorRepository).getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY);
    }

    @Test
    void testVerifyConfigurationStepSyncsAssetsBeforeVerification() {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        final ConfigurationStepConfigurationDTO stepConfigDto = new ConfigurationStepConfigurationDTO();

        connectorDAO.verifyConfigurationStep(CONNECTOR_ID, STEP_NAME, stepConfigDto);

        final InOrder inOrder = inOrder(connectorRepository, connectorNode);
        inOrder.verify(connectorRepository).syncAssetsFromProvider(connectorNode);
        inOrder.verify(connectorNode).verifyConfigurationStep(any(), any());
    }

    @Test
    void testDeleteConnectorRemovesAssetsAndConnector() {
        connectorDAO.deleteConnector(CONNECTOR_ID);

        verify(connectorRepository).deleteAssets(CONNECTOR_ID);
        verify(connectorRepository).removeConnector(CONNECTOR_ID);
    }

    @Test
    void testDeleteConnectorDoesNotRemoveConnectorWhenAssetDeletionFails() {
        doThrow(new RuntimeException("Asset deletion failed")).when(connectorRepository).deleteAssets(CONNECTOR_ID);

        assertThrows(RuntimeException.class, () ->
            connectorDAO.deleteConnector(CONNECTOR_ID)
        );

        verify(connectorRepository).deleteAssets(CONNECTOR_ID);
        verify(connectorRepository, never()).removeConnector(any());
    }

    @Test
    void testVerifyCreateDelegatesToRepository() {
        final ConnectorDTO connectorDTO = new ConnectorDTO();
        connectorDTO.setId(CONNECTOR_ID);

        connectorDAO.verifyCreate(connectorDTO);

        verify(connectorRepository).verifyCreate(CONNECTOR_ID);
    }

    @Test
    void testVerifyCreateWithRepositoryThrowingException() {
        final ConnectorDTO connectorDTO = new ConnectorDTO();
        connectorDTO.setId(CONNECTOR_ID);

        doThrow(new IllegalStateException("A Connector already exists with ID %s".formatted(CONNECTOR_ID)))
            .when(connectorRepository).verifyCreate(CONNECTOR_ID);

        final IllegalStateException exception = assertThrows(IllegalStateException.class, () ->
            connectorDAO.verifyCreate(connectorDTO)
        );

        assertEquals("A Connector already exists with ID %s".formatted(CONNECTOR_ID), exception.getMessage());
    }

    @Test
    void testVerifyCreateWithNullId() {
        final ConnectorDTO connectorDTO = new ConnectorDTO();
        connectorDTO.setId(null);

        connectorDAO.verifyCreate(connectorDTO);

        verify(connectorRepository, never()).verifyCreate(any());
    }

    @Test
    void testUpdateConnectorReloadsBundleWhenVersionChanges() throws Exception {
        final ReloadComponent reloadComponent = configureBundleUpdate(EXISTING_COORDINATE, INCOMING_COORDINATE);
        final ConnectorDTO connectorDTO = createConnectorDto(null, INCOMING_COORDINATE);

        connectorDAO.updateConnector(connectorDTO);

        verify(reloadComponent).reload(connectorNode, CANONICAL_CLASS_NAME, INCOMING_COORDINATE);
        verify(connectorRepository, never()).updateConnector(any(), any());
    }

    @Test
    void testUpdateConnectorDoesNotReloadWhenBundleUnchanged() throws Exception {
        final ReloadComponent reloadComponent = configureBundleUpdate(EXISTING_COORDINATE, EXISTING_COORDINATE);
        final ConnectorDTO connectorDTO = createConnectorDto(null, EXISTING_COORDINATE);

        connectorDAO.updateConnector(connectorDTO);

        verify(reloadComponent, never()).reload(any(ConnectorNode.class), any(), any());
    }

    private ReloadComponent configureBundleUpdate(final BundleCoordinate existingCoordinate, final BundleCoordinate incomingCoordinate) {
        when(connectorRepository.getConnector(CONNECTOR_ID, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getCanonicalClassName()).thenReturn(CANONICAL_CLASS_NAME);
        when(connectorNode.getBundleCoordinate()).thenReturn(existingCoordinate);

        final ExtensionManager extensionManager = mock(ExtensionManager.class);
        when(flowController.getExtensionManager()).thenReturn(extensionManager);
        when(extensionManager.getBundle(incomingCoordinate)).thenReturn(createBundle(incomingCoordinate));
        when(extensionManager.getBundles(CANONICAL_CLASS_NAME)).thenReturn(List.of(createBundle(incomingCoordinate)));

        final ReloadComponent reloadComponent = mock(ReloadComponent.class);
        connectorDAO.setReloadComponent(reloadComponent);
        return reloadComponent;
    }

    private ConnectorDTO createConnectorDto(final String name, final BundleCoordinate coordinate) {
        final ConnectorDTO connectorDTO = new ConnectorDTO();
        connectorDTO.setId(CONNECTOR_ID);
        connectorDTO.setName(name);
        connectorDTO.setBundle(new BundleDTO(coordinate.getGroup(), coordinate.getId(), coordinate.getVersion()));
        return connectorDTO;
    }

    private Bundle createBundle(final BundleCoordinate coordinate) {
        final BundleDetails details = new BundleDetails.Builder()
            .workingDir(new File("."))
            .coordinate(coordinate)
            .build();
        return new Bundle(details, getClass().getClassLoader());
    }

}

