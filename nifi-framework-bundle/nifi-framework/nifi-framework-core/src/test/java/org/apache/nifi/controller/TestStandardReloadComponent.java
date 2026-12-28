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

import org.apache.commons.lang3.function.FailableBiConsumer;
import org.apache.nifi.annotation.behavior.RequiresInstanceClassLoading;
import org.apache.nifi.bundle.Bundle;
import org.apache.nifi.bundle.BundleCoordinate;
import org.apache.nifi.bundle.BundleDetails;
import org.apache.nifi.components.ClassloaderIsolationKeyProvider;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.ConfigurableComponent;
import org.apache.nifi.components.connector.AbstractConnector;
import org.apache.nifi.components.connector.ConfigurationStep;
import org.apache.nifi.components.connector.Connector;
import org.apache.nifi.components.connector.ConnectorNode;
import org.apache.nifi.components.connector.FlowUpdateException;
import org.apache.nifi.components.connector.GhostConnector;
import org.apache.nifi.components.connector.components.FlowContext;
import org.apache.nifi.components.state.StateManagerProvider;
import org.apache.nifi.components.validation.ValidationTrigger;
import org.apache.nifi.context.PropertyContext;
import org.apache.nifi.controller.exception.ConnectorInstantiationException;
import org.apache.nifi.controller.flow.FlowManager;
import org.apache.nifi.controller.service.ControllerServiceInvocationHandler;
import org.apache.nifi.controller.service.ControllerServiceNode;
import org.apache.nifi.flow.VersionedExternalFlow;
import org.apache.nifi.flowanalysis.FlowAnalysisRule;
import org.apache.nifi.migration.ConnectorPropertyConfiguration;
import org.apache.nifi.nar.ExtensionManager;
import org.apache.nifi.nar.InstanceClassLoader;
import org.apache.nifi.nar.NarClassLoader;
import org.apache.nifi.nar.StandardExtensionDiscoveringManager;
import org.apache.nifi.parameter.ParameterProvider;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Processor;
import org.apache.nifi.registry.flow.FlowRegistryClient;
import org.apache.nifi.registry.flow.FlowRegistryClientNode;
import org.apache.nifi.reporting.ReportingTask;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.File;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class TestStandardReloadComponent {
    private static final String CONNECTOR_ID = "connector-id";
    private static final String COMPONENT_ID = "component-id";
    private static final String ISOLATION_KEY = "isolation-key";
    private static final String COMPONENT_TYPE = "org.apache.nifi.TestComponent";
    private static final BundleCoordinate COORDINATE = new BundleCoordinate("org.apache.nifi", "test-connector", "2.0.0");

    @Mock
    private FlowController flowController;
    @Mock
    private ExtensionManager extensionManager;
    @Mock
    private ConnectorNode connectorNode;

    private StandardReloadComponent reloadComponent;
    private InstanceClassLoader candidateClassLoader;

    @BeforeEach
    void setUp() {
        reloadComponent = new StandardReloadComponent(flowController);
        candidateClassLoader = new InstanceClassLoader(CONNECTOR_ID, TestConnector.class.getName(), Collections.emptySet(), Collections.emptySet(), getClass().getClassLoader());

        final Bundle bundle = new Bundle(new BundleDetails.Builder().coordinate(COORDINATE).workingDir(new File(".")).build(), getClass().getClassLoader());
        when(flowController.getExtensionManager()).thenReturn(extensionManager);
        lenient().when(extensionManager.getBundle(COORDINATE)).thenReturn(bundle);
        lenient().when(extensionManager.createInstanceClassLoader(any(), any(), any(), any(), anyBoolean(), any())).thenReturn(candidateClassLoader);
        lenient().when(connectorNode.getIdentifier()).thenReturn(CONNECTOR_ID);
    }

    @Test
    void testReloadReplacesConnectorAndClassLoader() throws Exception {
        reloadComponent.reload(connectorNode, TestConnector.class.getName(), COORDINATE);

        final ArgumentCaptor<Connector> connectorCaptor = ArgumentCaptor.forClass(Connector.class);
        verify(connectorNode).replaceConnector(connectorCaptor.capture(), eq(COORDINATE), any());
        assertInstanceOf(TestConnector.class, connectorCaptor.getValue());
        verify(extensionManager).removeInstanceClassLoader(CONNECTOR_ID);
        verify(extensionManager).registerInstanceClassLoader(CONNECTOR_ID, candidateClassLoader);
        verify(connectorNode).resetValidationState();
    }

    @Test
    void testReloadClosesCandidateClassLoaderWhenReplacementFails() throws Exception {
        doThrow(new FlowUpdateException("replacement failed")).when(connectorNode).replaceConnector(any(), any(), any());

        assertThrows(ConnectorInstantiationException.class, () -> reloadComponent.reload(connectorNode, TestConnector.class.getName(), COORDINATE));

        verify(extensionManager).closeURLClassLoader(CONNECTOR_ID, candidateClassLoader);
        verify(extensionManager, never()).removeInstanceClassLoader(any());
        verify(extensionManager, never()).registerInstanceClassLoader(any(), any());
        verify(connectorNode, never()).resetValidationState();
    }

    @Test
    void testReloadReplacesConnectorWithGhostWhenInstantiationFails() throws Exception {
        reloadComponent.reload(connectorNode, "org.apache.nifi.MissingConnector", COORDINATE);

        final ArgumentCaptor<Connector> connectorCaptor = ArgumentCaptor.forClass(Connector.class);
        verify(connectorNode).replaceConnector(connectorCaptor.capture(), eq(COORDINATE), any());
        assertInstanceOf(GhostConnector.class, connectorCaptor.getValue());
        verify(extensionManager).closeURLClassLoader(CONNECTOR_ID, candidateClassLoader);
        verify(extensionManager).removeInstanceClassLoader(CONNECTOR_ID);
        verify(extensionManager, never()).registerInstanceClassLoader(any(), any());
        verify(connectorNode).resetValidationState();
    }

    @Test
    void testReloadRestoresNullContextClassLoader() throws Exception {
        final Thread currentThread = Thread.currentThread();
        final ClassLoader originalContextClassLoader = currentThread.getContextClassLoader();
        try {
            currentThread.setContextClassLoader(null);
            reloadComponent.reload(connectorNode, TestConnector.class.getName(), COORDINATE);
            assertNull(currentThread.getContextClassLoader());
        } finally {
            currentThread.setContextClassLoader(originalContextClassLoader);
        }
    }

    @ParameterizedTest
    @MethodSource("componentReloads")
    <T extends ComponentNode> void testReloadClosesExistingClassLoaderAfterReplacingComponent(final ComponentReload<T> componentReload) throws Exception {
        final FlowManager flowManager = mock(FlowManager.class);
        when(flowController.getFlowManager()).thenReturn(flowManager);
        when(flowController.getValidationTrigger()).thenReturn(mock(ValidationTrigger.class));
        lenient().when(flowController.getStateManagerProvider()).thenReturn(mock(StateManagerProvider.class));

        final T existingNode = componentReload.createNode();
        final T newNode = componentReload.createNode();
        final InstanceClassLoader existingClassLoader = mock(InstanceClassLoader.class);
        when(extensionManager.getInstanceClassLoader(COMPONENT_ID)).thenReturn(existingClassLoader, mock(InstanceClassLoader.class));
        componentReload.stubCreate().accept(flowManager, newNode);

        componentReload.reload().accept(reloadComponent, existingNode);

        final InOrder inOrder = inOrder(existingNode, extensionManager);
        componentReload.replace().accept(inOrder.verify(existingNode));
        inOrder.verify(existingNode).resetValidationState();
        inOrder.verify(extensionManager).closeURLClassLoader(COMPONENT_ID, existingClassLoader);
        verify(extensionManager).closeURLClassLoader(any(), any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testReloadWithIsolationKeyReusesSharedClassLoaderOnlyWhenUsedByOtherComponent(final boolean usedByOtherComponent, @TempDir final File narDirectory) throws Exception {
        final String type = IsolationKeyProcessor.class.getName();
        final Bundle bundle = new Bundle(new BundleDetails.Builder().coordinate(COORDINATE).workingDir(narDirectory).build(),
            new NarClassLoader(narDirectory, getClass().getClassLoader()));
        final StandardExtensionDiscoveringManager discoveringManager = new StandardExtensionDiscoveringManager();
        discoveringManager.discoverExtensions(Set.of(bundle), Set.of(), false);
        final ClassLoader existingSharedClassLoader = discoveringManager.createInstanceClassLoader(type, COMPONENT_ID, bundle, Set.of(), true, ISOLATION_KEY).getParent();
        if (usedByOtherComponent) {
            discoveringManager.createInstanceClassLoader(type, "other-component-id", bundle, Set.of(), true, ISOLATION_KEY);
        }

        final Processor processor = mock(Processor.class);
        when(processor.getIdentifier()).thenReturn(COMPONENT_ID);
        final ProcessorNode existingNode = mock(ProcessorNode.class);
        when(existingNode.getProcessor()).thenReturn(processor);
        when(existingNode.getClassLoaderIsolationKey(any())).thenReturn(ISOLATION_KEY);
        final ProcessorNode newNode = mock(ProcessorNode.class);
        when(newNode.getProcessor()).thenReturn(processor);

        final FlowManager flowManager = mock(FlowManager.class);
        when(flowController.getExtensionManager()).thenReturn(discoveringManager);
        when(flowController.getFlowManager()).thenReturn(flowManager);
        when(flowController.getStateManagerProvider()).thenReturn(mock(StateManagerProvider.class));
        when(flowController.getValidationTrigger()).thenReturn(mock(ValidationTrigger.class));
        when(flowManager.createProcessor(any(), any(), any(), any(), anyBoolean(), anyBoolean(), any())).thenAnswer(invocation -> {
            discoveringManager.createInstanceClassLoader(type, COMPONENT_ID, bundle, Set.of(), true, invocation.getArgument(6));
            return newNode;
        });

        reloadComponent.reload(existingNode, type, COORDINATE, Set.of());

        final ClassLoader reloadedSharedClassLoader = discoveringManager.getInstanceClassLoader(COMPONENT_ID).getParent();
        assertEquals(usedByOtherComponent, existingSharedClassLoader == reloadedSharedClassLoader);

        final ClassLoader addedSharedClassLoader = discoveringManager.createInstanceClassLoader(type, "added-component-id", bundle, Set.of(), true, ISOLATION_KEY).getParent();
        assertSame(reloadedSharedClassLoader, addedSharedClassLoader);
    }

    private static Stream<ComponentReload<?>> componentReloads() {
        return Stream.of(
            new ComponentReload<>(ProcessorNode.class, Processor.class, ProcessorNode::getProcessor,
                (manager, node) -> when(manager.createProcessor(any(), any(), any(), any(), anyBoolean(), anyBoolean(), any())).thenReturn(node),
                (component, node) -> component.reload(node, COMPONENT_TYPE, COORDINATE, Set.of()),
                node -> node.setProcessor(any())),
            new ComponentReload<>(ControllerServiceNode.class, ControllerService.class, ControllerServiceNode::getControllerServiceImplementation,
                (manager, node) -> {
                    when(node.getProxiedControllerService()).thenReturn(mock(ControllerService.class));
                    when(node.getInvocationHandler()).thenReturn(mock(ControllerServiceInvocationHandler.class));
                    when(manager.createControllerService(any(), any(), any(), any(), anyBoolean(), anyBoolean(), any())).thenReturn(node);
                },
                (component, node) -> component.reload(node, COMPONENT_TYPE, COORDINATE, Set.of()),
                node -> node.setControllerServiceAndProxy(any(), any(), any())),
            new ComponentReload<>(ReportingTaskNode.class, ReportingTask.class, ReportingTaskNode::getReportingTask,
                (manager, node) -> when(manager.createReportingTask(any(), any(), any(), any(), anyBoolean(), anyBoolean(), any())).thenReturn(node),
                (component, node) -> component.reload(node, COMPONENT_TYPE, COORDINATE, Set.of()),
                node -> node.setReportingTask(any())),
            new ComponentReload<>(FlowAnalysisRuleNode.class, FlowAnalysisRule.class, FlowAnalysisRuleNode::getFlowAnalysisRule,
                (manager, node) -> when(manager.createFlowAnalysisRule(any(), any(), any(), any(), anyBoolean(), anyBoolean(), any())).thenReturn(node),
                (component, node) -> component.reload(node, COMPONENT_TYPE, COORDINATE, Set.of()),
                node -> node.setFlowAnalysisRule(any())),
            new ComponentReload<>(ParameterProviderNode.class, ParameterProvider.class, ParameterProviderNode::getParameterProvider,
                (manager, node) -> when(manager.createParameterProvider(any(), any(), any(), any(), anyBoolean(), anyBoolean())).thenReturn(node),
                (component, node) -> component.reload(node, COMPONENT_TYPE, COORDINATE, Set.of()),
                node -> node.setParameterProvider(any())),
            new ComponentReload<>(FlowRegistryClientNode.class, FlowRegistryClient.class, FlowRegistryClientNode::getComponent,
                (manager, node) -> when(manager.createFlowRegistryClient(any(), any(), any(), any(), anyBoolean(), anyBoolean(), any())).thenReturn(node),
                (component, node) -> component.reload(node, COMPONENT_TYPE, COORDINATE, Set.of()),
                node -> node.setComponent(any()))
        );
    }

    private record ComponentReload<T extends ComponentNode>(
        Class<T> nodeType,
        Class<? extends ConfigurableComponent> componentType,
        Function<T, ConfigurableComponent> componentAccessor,
        BiConsumer<FlowManager, T> stubCreate,
        FailableBiConsumer<StandardReloadComponent, T, Exception> reload,
        Consumer<T> replace
    ) {
        private T createNode() {
            final ConfigurableComponent component = mock(componentType);
            lenient().when(component.getIdentifier()).thenReturn(COMPONENT_ID);
            final T node = mock(nodeType);
            lenient().when(node.getIdentifier()).thenReturn(COMPONENT_ID);
            lenient().when(node.getBundleCoordinate()).thenReturn(COORDINATE);
            lenient().when(componentAccessor.apply(node)).thenReturn(component);
            return node;
        }

        @Override
        public String toString() {
            return nodeType.getSimpleName();
        }
    }

    @RequiresInstanceClassLoading(cloneAncestorResources = true)
    public static class IsolationKeyProcessor extends AbstractProcessor implements ClassloaderIsolationKeyProvider {
        @Override
        public String getClassloaderIsolationKey(final PropertyContext context) {
            return ISOLATION_KEY;
        }

        @Override
        public void onTrigger(final ProcessContext context, final ProcessSession session) {
        }
    }

    public static class TestConnector extends AbstractConnector {
        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return null;
        }

        @Override
        public void migrateProperties(final ConnectorPropertyConfiguration configuration) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            return List.of();
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }
    }
}
