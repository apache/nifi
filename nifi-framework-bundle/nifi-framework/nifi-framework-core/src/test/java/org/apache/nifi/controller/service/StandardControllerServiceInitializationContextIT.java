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
package org.apache.nifi.controller.service;

import org.apache.nifi.asset.AssetManager;
import org.apache.nifi.bundle.Bundle;
import org.apache.nifi.components.connector.ConnectorNode;
import org.apache.nifi.components.connector.ConnectorRepository;
import org.apache.nifi.components.connector.ConnectorRepositoryInitializationContext;
import org.apache.nifi.components.connector.ConnectorValidationTrigger;
import org.apache.nifi.components.connector.FrameworkFlowContext;
import org.apache.nifi.components.connector.StandardConnectorRepository;
import org.apache.nifi.components.connector.components.FlowContextType;
import org.apache.nifi.components.connector.secrets.ParameterProviderSecretsManager;
import org.apache.nifi.components.state.StateManagerProvider;
import org.apache.nifi.components.validation.StandardVerifiableComponentFactory;
import org.apache.nifi.components.validation.ValidationTrigger;
import org.apache.nifi.controller.ConnectorInfo;
import org.apache.nifi.controller.ControllerServiceInitializationContext;
import org.apache.nifi.controller.FlowController;
import org.apache.nifi.controller.GarbageCollectionLog;
import org.apache.nifi.controller.MockStateManagerProvider;
import org.apache.nifi.controller.ProcessGroupSummary;
import org.apache.nifi.controller.ReloadComponent;
import org.apache.nifi.controller.StandardSnippet;
import org.apache.nifi.controller.flow.NopConnector;
import org.apache.nifi.controller.flow.StandardFlowManager;
import org.apache.nifi.controller.flowanalysis.FlowAnalyzer;
import org.apache.nifi.controller.repository.FlowFileEventRepository;
import org.apache.nifi.controller.repository.FlowFileRepository;
import org.apache.nifi.controller.scheduling.LifecycleStateManager;
import org.apache.nifi.controller.scheduling.RepositoryContextFactory;
import org.apache.nifi.controller.scheduling.StandardLifecycleStateManager;
import org.apache.nifi.controller.scheduling.StandardProcessScheduler;
import org.apache.nifi.controller.service.mock.OwnerInfoRecordingService;
import org.apache.nifi.engine.FlowEngine;
import org.apache.nifi.groups.ProcessGroup;
import org.apache.nifi.mock.MockNodeTypeProvider;
import org.apache.nifi.nar.ExtensionDiscoveringManager;
import org.apache.nifi.nar.StandardExtensionDiscoveringManager;
import org.apache.nifi.nar.SystemBundle;
import org.apache.nifi.parameter.ParameterContextManager;
import org.apache.nifi.provenance.ProvenanceRepository;
import org.apache.nifi.python.PythonBridge;
import org.apache.nifi.reporting.BulletinRepository;
import org.apache.nifi.security.encryption.InternalPassThroughPropertyEncryptionProvider;
import org.apache.nifi.util.NiFiProperties;
import org.apache.nifi.validation.RuleViolationsManager;
import org.apache.nifi.web.Revision;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class StandardControllerServiceInitializationContextIT {

    private static final String ROOT_CHILD_GROUP_ID = "root-child-group";
    private static final String ROOT_CHILD_GROUP_NAME = "Root Child Group";
    private static final String CONNECTOR_ID = "owner-info-connector";
    private static final String CONNECTOR_NAME = "Owner Info Connector";

    private FlowEngine componentLifecycleThreadPool;
    private FlowController flowController;
    private StandardFlowManager flowManager;
    private ControllerServiceProvider controllerServiceProvider;
    private ProcessGroup rootGroup;

    @BeforeEach
    public void setup() {
        final ConnectorRepository connectorRepository = new StandardConnectorRepository();
        final ConnectorRepositoryInitializationContext repositoryInitializationContext = mock(ConnectorRepositoryInitializationContext.class);
        when(repositoryInitializationContext.getSecretsManager()).thenReturn(new ParameterProviderSecretsManager());
        connectorRepository.initialize(repositoryInitializationContext);

        final ExtensionDiscoveringManager extensionManager = new StandardExtensionDiscoveringManager();
        final BulletinRepository bulletinRepository = mock(BulletinRepository.class);
        final StateManagerProvider stateManagerProvider = new MockStateManagerProvider();
        final LifecycleStateManager lifecycleStateManager = new StandardLifecycleStateManager();
        final ReloadComponent reloadComponent = mock(ReloadComponent.class);
        final NiFiProperties nifiProperties = NiFiProperties.createBasicNiFiProperties("src/test/resources/conf/nifi.properties", Map.of(
            NiFiProperties.ADMINISTRATIVE_YIELD_DURATION, "10 millis"));

        flowController = mock(FlowController.class);
        when(flowController.isInitialized()).thenReturn(true);
        when(flowController.getExtensionManager()).thenReturn(extensionManager);
        when(flowController.getStateManagerProvider()).thenReturn(stateManagerProvider);
        when(flowController.getReloadComponent()).thenReturn(reloadComponent);
        when(flowController.getVerifiableComponentFactory()).thenReturn(new StandardVerifiableComponentFactory(flowController, nifiProperties));

        final RepositoryContextFactory repositoryContextFactory = mock(RepositoryContextFactory.class);
        when(repositoryContextFactory.getFlowFileRepository()).thenReturn(mock(FlowFileRepository.class));
        when(flowController.getRepositoryContextFactory()).thenReturn(repositoryContextFactory);
        when(flowController.getGarbageCollectionLog()).thenReturn(mock(GarbageCollectionLog.class));
        when(flowController.getProvenanceRepository()).thenReturn(mock(ProvenanceRepository.class));
        when(flowController.getBulletinRepository()).thenReturn(bulletinRepository);
        when(flowController.getLifecycleStateManager()).thenReturn(lifecycleStateManager);
        when(flowController.getFlowFileEventRepository()).thenReturn(mock(FlowFileEventRepository.class));
        when(flowController.getConnectorRepository()).thenReturn(connectorRepository);
        when(flowController.getValidationTrigger()).thenReturn(mock(ValidationTrigger.class));
        when(flowController.getConnectorValidationTrigger()).thenReturn(mock(ConnectorValidationTrigger.class));
        when(flowController.getPropertyEncryptionProvider()).thenReturn(new InternalPassThroughPropertyEncryptionProvider());
        when(flowController.getConnectorAssetManager()).thenReturn(mock(AssetManager.class));
        when(flowController.getAssetManager()).thenReturn(mock(AssetManager.class));

        componentLifecycleThreadPool = new FlowEngine(2, "Component Lifecycle Thread Pool", true);
        final StandardProcessScheduler processScheduler = new StandardProcessScheduler(componentLifecycleThreadPool, extensionManager, new MockNodeTypeProvider(),
            () -> controllerServiceProvider, reloadComponent, stateManagerProvider, nifiProperties, lifecycleStateManager);
        when(flowController.getProcessScheduler()).thenReturn(processScheduler);

        final Bundle systemBundle = SystemBundle.create(nifiProperties);
        extensionManager.discoverExtensions(systemBundle, Set.of());

        flowManager = new StandardFlowManager(nifiProperties, null, flowController, mock(FlowFileEventRepository.class), mock(ParameterContextManager.class));
        controllerServiceProvider = new StandardControllerServiceProvider(processScheduler, bulletinRepository, flowManager, extensionManager);
        when(flowController.getControllerServiceProvider()).thenReturn(controllerServiceProvider);
        when(flowController.getFlowManager()).thenReturn(flowManager);
        flowManager.initialize(controllerServiceProvider, mock(PythonBridge.class), mock(FlowAnalyzer.class), mock(RuleViolationsManager.class));

        rootGroup = flowManager.createProcessGroup("root");
        rootGroup.setName("NiFi Flow");
        flowManager.setRootGroup(rootGroup);
    }

    @AfterEach
    public void tearDown() {
        componentLifecycleThreadPool.shutdown();
    }

    @Test
    public void testLookupsAfterServiceAddedToNestedGroupOfRootChildGroup() throws Exception {
        final ProcessGroup rootChildGroup = createChildGroup(rootGroup, ROOT_CHILD_GROUP_ID, ROOT_CHILD_GROUP_NAME);
        final ProcessGroup nestedGroup = createChildGroup(rootChildGroup, "nested-group", "Nested Group");

        final ControllerServiceNode serviceNode = createService("root-child-service");
        final OwnerInfoRecordingService service = (OwnerInfoRecordingService) serviceNode.getControllerServiceImplementation();
        assertTrue(service.getConnectorInfoAtInitialization().isEmpty());
        assertTrue(service.getProcessGroupSummaryAtInitialization().isEmpty());
        assertTrue(createVerifiableService(serviceNode).getProcessGroupSummaryAtInitialization().isEmpty());

        nestedGroup.addControllerService(serviceNode);
        enable(serviceNode);

        assertTrue(service.getConnectorInfoAtEnable().isEmpty());
        assertProcessGroupSummary(service.getProcessGroupSummaryAtEnable());

        // The verification instance is created after the service is attached, so its lookups resolve during initialization
        final OwnerInfoRecordingService verifiableService = createVerifiableService(serviceNode);
        assertTrue(verifiableService.getConnectorInfoAtInitialization().isEmpty());
        assertProcessGroupSummary(verifiableService.getProcessGroupSummaryAtInitialization());
    }

    @Test
    public void testProcessGroupSummaryAfterServiceGroupMovedToAnotherRootChildGroup() {
        final ProcessGroup firstRootChildGroup = createChildGroup(rootGroup, ROOT_CHILD_GROUP_ID, ROOT_CHILD_GROUP_NAME);
        final ProcessGroup secondRootChildGroup = createChildGroup(rootGroup, "second-root-child-group", "Second Root Child Group");
        final ProcessGroup serviceGroup = createChildGroup(firstRootChildGroup, "service-group", "Service Group");

        final ControllerServiceNode serviceNode = createService("moved-service");
        serviceGroup.addControllerService(serviceNode);
        final ControllerServiceInitializationContext initializationContext = ((OwnerInfoRecordingService) serviceNode.getControllerServiceImplementation()).getInitializationContext();
        assertProcessGroupSummary(initializationContext.getProcessGroupSummary());

        final StandardSnippet snippet = new StandardSnippet();
        snippet.setParentGroupId(firstRootChildGroup.getIdentifier());
        snippet.addProcessGroups(Map.of(serviceGroup.getIdentifier(), new Revision(0L, null, serviceGroup.getIdentifier())));
        firstRootChildGroup.move(snippet, secondRootChildGroup);

        final ProcessGroupSummary processGroupSummary = initializationContext.getProcessGroupSummary().orElseThrow();
        assertEquals(secondRootChildGroup.getIdentifier(), processGroupSummary.getIdentifier());
        assertEquals(secondRootChildGroup.getName(), processGroupSummary.getName());
        assertTrue(initializationContext.getConnectorInfo().isEmpty());
    }

    @ParameterizedTest
    @CsvSource({"ACTIVE, 0", "ACTIVE, 2", "WORKING, 0", "WORKING, 2"})
    public void testLookupsAfterServiceAddedToConnectorManagedFlow(final FlowContextType flowContextType, final int nestedGroupDepth) throws Exception {
        final ConnectorNode connectorNode = flowManager.createConnector(NopConnector.class.getName(), CONNECTOR_ID, SystemBundle.SYSTEM_BUNDLE_COORDINATE, true, false);
        connectorNode.setName(CONNECTOR_NAME);

        final FrameworkFlowContext flowContext = flowContextType == FlowContextType.ACTIVE ? connectorNode.getActiveFlowContext() : connectorNode.getWorkingFlowContext();
        assertEquals(flowContextType, flowContext.getType());
        ProcessGroup serviceGroup = flowContext.getManagedProcessGroup();
        for (int level = 1; level <= nestedGroupDepth; level++) {
            serviceGroup = createChildGroup(serviceGroup, "connector-group-" + level, "Connector Group " + level);
        }

        final ControllerServiceNode serviceNode = createService("connector-service");
        final OwnerInfoRecordingService service = (OwnerInfoRecordingService) serviceNode.getControllerServiceImplementation();
        assertTrue(service.getConnectorInfoAtInitialization().isEmpty());
        assertTrue(service.getProcessGroupSummaryAtInitialization().isEmpty());

        serviceGroup.addControllerService(serviceNode);
        enable(serviceNode);

        assertConnectorInfo(service.getConnectorInfoAtEnable());
        assertTrue(service.getProcessGroupSummaryAtEnable().isEmpty());

        final OwnerInfoRecordingService verifiableService = createVerifiableService(serviceNode);
        assertConnectorInfo(verifiableService.getConnectorInfoAtInitialization());
        assertTrue(verifiableService.getProcessGroupSummaryAtInitialization().isEmpty());
    }

    private ProcessGroup createChildGroup(final ProcessGroup parentGroup, final String identifier, final String name) {
        final ProcessGroup group = flowManager.createProcessGroup(identifier);
        group.setName(name);
        parentGroup.addProcessGroup(group);
        return group;
    }

    private ControllerServiceNode createService(final String identifier) {
        return flowManager.createControllerService(OwnerInfoRecordingService.class.getName(), identifier, SystemBundle.SYSTEM_BUNDLE_COORDINATE, Set.of(), true, false, null);
    }

    private void enable(final ControllerServiceNode serviceNode) throws Exception {
        serviceNode.performValidation();
        controllerServiceProvider.enableControllerService(serviceNode).get(30, TimeUnit.SECONDS);
    }

    private OwnerInfoRecordingService createVerifiableService(final ControllerServiceNode serviceNode) {
        return (OwnerInfoRecordingService) flowController.getVerifiableComponentFactory().createControllerService(serviceNode, OwnerInfoRecordingService.class.getClassLoader());
    }

    private void assertProcessGroupSummary(final Optional<ProcessGroupSummary> processGroupSummary) {
        assertEquals(ROOT_CHILD_GROUP_ID, processGroupSummary.orElseThrow().getIdentifier());
        assertEquals(ROOT_CHILD_GROUP_NAME, processGroupSummary.orElseThrow().getName());
        assertTrue(processGroupSummary.orElseThrow().getRegisteredFlow().isEmpty());
    }

    private void assertConnectorInfo(final Optional<ConnectorInfo> connectorInfo) {
        assertEquals(CONNECTOR_ID, connectorInfo.orElseThrow().getIdentifier());
        assertEquals(CONNECTOR_NAME, connectorInfo.orElseThrow().getName());
        assertEquals(NopConnector.class.getName(), connectorInfo.orElseThrow().getClassName());
    }
}
