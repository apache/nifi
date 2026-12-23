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

import org.apache.nifi.components.connector.ConnectorNode;
import org.apache.nifi.components.state.Scope;
import org.apache.nifi.components.state.StateManager;
import org.apache.nifi.components.state.StateManagerProvider;
import org.apache.nifi.components.state.StateMap;
import org.apache.nifi.controller.ConnectorInfo;
import org.apache.nifi.controller.ProcessGroupSummary;
import org.apache.nifi.controller.ProcessScheduler;
import org.apache.nifi.controller.RegisteredFlowInfo;
import org.apache.nifi.controller.flow.FlowManager;
import org.apache.nifi.groups.ProcessGroup;
import org.apache.nifi.groups.StandardProcessGroup;
import org.apache.nifi.groups.StandardVersionedFlowStatus;
import org.apache.nifi.groups.StatelessGroupNodeFactory;
import org.apache.nifi.registry.flow.StandardVersionControlInformation;
import org.apache.nifi.registry.flow.VersionedFlowState;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class StandardControllerServiceInitializationContextTest {

    private static final String SERVICE_ID = "service-1";
    private static final String ROOT_CHILD_GROUP_ID = "root-child-group";
    private static final String ROOT_CHILD_GROUP_NAME = "Root Child Group";
    private static final String CONNECTOR_ID = "connector-1";
    private static final String CONNECTOR_NAME = "Database Connector";
    private static final String CONNECTOR_CLASS_NAME = "org.apache.nifi.connectors.DatabaseConnector";
    private static final String FLOW_ID = "flow-1";
    private static final String FLOW_NAME = "Registered Flow";
    private static final String FLOW_VERSION = "3";

    @Mock
    private StateManagerProvider stateManagerProvider;

    @Mock
    private StateManager stateManager;

    @Mock
    private StateMap stateMap;

    @Mock
    private ProcessScheduler processScheduler;

    @Mock
    private FlowManager flowManager;

    @Mock
    private StatelessGroupNodeFactory statelessGroupNodeFactory;

    private ProcessGroup rootGroup;
    private AtomicReference<ProcessGroup> serviceGroupReference;
    private StandardControllerServiceInitializationContext context;

    @BeforeEach
    void setUp() throws IOException {
        when(stateManagerProvider.getStateManager(anyString())).thenReturn(stateManager);
        when(stateManager.getState(Scope.LOCAL)).thenReturn(stateMap);

        rootGroup = createGroup("root", "NiFi Flow", null, null);
        serviceGroupReference = new AtomicReference<>();
        context = new StandardControllerServiceInitializationContext(SERVICE_ID, null, null, null, null, null, serviceGroupReference::get);
    }

    @Test
    void testLookupsEmptyUntilServiceGroupAttachedToFlow() {
        assertTrue(context.getConnectorInfo().isEmpty());
        assertTrue(context.getProcessGroupSummary().isEmpty());

        // A Process Group that is not yet attached to a parent cannot be distinguished from the root group
        final ProcessGroup rootChildGroup = createGroup(ROOT_CHILD_GROUP_ID, ROOT_CHILD_GROUP_NAME, null, null);
        serviceGroupReference.set(rootChildGroup);
        assertTrue(context.getProcessGroupSummary().isEmpty());

        rootGroup.addProcessGroup(rootChildGroup);

        assertEquals(ROOT_CHILD_GROUP_ID, context.getProcessGroupSummary().orElseThrow().getIdentifier());
        assertTrue(context.getConnectorInfo().isEmpty());
    }

    @Test
    void testServiceInRootGroup() {
        serviceGroupReference.set(rootGroup);

        assertTrue(context.getConnectorInfo().isEmpty());
        assertTrue(context.getProcessGroupSummary().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 3})
    void testProcessGroupSummaryForNestedService(final int nestedGroupDepth) {
        final ProcessGroup rootChildGroup = createGroup(ROOT_CHILD_GROUP_ID, ROOT_CHILD_GROUP_NAME, rootGroup, null);
        serviceGroupReference.set(createNestedGroups(rootChildGroup, nestedGroupDepth));

        final ProcessGroupSummary processGroupSummary = context.getProcessGroupSummary().orElseThrow();
        assertEquals(ROOT_CHILD_GROUP_ID, processGroupSummary.getIdentifier());
        assertEquals(ROOT_CHILD_GROUP_NAME, processGroupSummary.getName());
        assertTrue(processGroupSummary.getRegisteredFlow().isEmpty());
        assertTrue(context.getConnectorInfo().isEmpty());
    }

    @Test
    void testRegisteredFlowOfVersionedProcessGroupSummary() {
        final ProcessGroup rootChildGroup = createGroup(ROOT_CHILD_GROUP_ID, ROOT_CHILD_GROUP_NAME, rootGroup, null);
        rootChildGroup.setVersionControlInformation(createVersionControlInformation(), Map.of());
        serviceGroupReference.set(createNestedGroups(rootChildGroup, 2));

        final ProcessGroupSummary processGroupSummary = context.getProcessGroupSummary().orElseThrow();
        assertEquals(ROOT_CHILD_GROUP_ID, processGroupSummary.getIdentifier());
        final RegisteredFlowInfo registeredFlow = processGroupSummary.getRegisteredFlow().orElseThrow();
        assertEquals(FLOW_ID, registeredFlow.getIdentifier());
        assertEquals(FLOW_NAME, registeredFlow.getName());
        assertEquals(FLOW_VERSION, registeredFlow.getVersion());
    }

    @Test
    void testRegisteredFlowEmptyForUnversionedProcessGroupSummaryWithVersionedChild() {
        final ProcessGroup rootChildGroup = createGroup(ROOT_CHILD_GROUP_ID, ROOT_CHILD_GROUP_NAME, rootGroup, null);
        final ProcessGroup versionedChildGroup = createGroup("versioned-child", "Versioned Child", rootChildGroup, null);
        versionedChildGroup.setVersionControlInformation(createVersionControlInformation(), Map.of());
        serviceGroupReference.set(versionedChildGroup);

        final ProcessGroupSummary processGroupSummary = context.getProcessGroupSummary().orElseThrow();
        assertEquals(ROOT_CHILD_GROUP_ID, processGroupSummary.getIdentifier());
        assertTrue(processGroupSummary.getRegisteredFlow().isEmpty());
    }

    @Test
    void testRegisteredFlowEmptyForVersionControlInformationWithoutFlowIdentifier() {
        // StandardProcessGroup requires a Flow Identifier in its Version Control Information, so the root child group is mocked here
        final ProcessGroup rootChildGroup = mock(ProcessGroup.class);
        when(rootChildGroup.getIdentifier()).thenReturn(ROOT_CHILD_GROUP_ID);
        when(rootChildGroup.getParent()).thenReturn(rootGroup);
        when(rootChildGroup.getVersionControlInformation()).thenReturn(new StandardVersionControlInformation("registry-1", null, null, "bucket-1", null,
            FLOW_VERSION, null, null, null));
        serviceGroupReference.set(rootChildGroup);

        final ProcessGroupSummary processGroupSummary = context.getProcessGroupSummary().orElseThrow();
        assertEquals(ROOT_CHILD_GROUP_ID, processGroupSummary.getIdentifier());
        assertTrue(processGroupSummary.getRegisteredFlow().isEmpty());
    }

    @ParameterizedTest
    @CsvSource({
        "0, " + CONNECTOR_NAME + ", " + CONNECTOR_NAME,
        "2, " + CONNECTOR_NAME + ", " + CONNECTOR_NAME,
        "0, , ''"
    })
    void testServiceInConnectorManagedFlow(final int nestedGroupDepth, final String connectorName, final String expectedConnectorName) {
        // StandardConnectorNode is part of nifi-framework-core, so the Connector Node is mocked here
        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        when(connectorNode.getIdentifier()).thenReturn(CONNECTOR_ID);
        when(connectorNode.getName()).thenReturn(connectorName);
        when(connectorNode.getCanonicalClassName()).thenReturn(CONNECTOR_CLASS_NAME);
        when(flowManager.getConnector(CONNECTOR_ID)).thenReturn(connectorNode);

        final ProcessGroup managedRootGroup = createGroup("managed-root", "Managed Root", null, CONNECTOR_ID);
        serviceGroupReference.set(createNestedGroups(managedRootGroup, nestedGroupDepth));

        final ConnectorInfo connectorInfo = context.getConnectorInfo().orElseThrow();
        assertEquals(CONNECTOR_ID, connectorInfo.getIdentifier());
        assertEquals(expectedConnectorName, connectorInfo.getName());
        assertEquals(CONNECTOR_CLASS_NAME, connectorInfo.getClassName());
        assertTrue(context.getProcessGroupSummary().isEmpty());
    }

    @Test
    void testProcessGroupSummaryRenameVisibleOnNextCall() {
        final ProcessGroup rootChildGroup = createGroup(ROOT_CHILD_GROUP_ID, ROOT_CHILD_GROUP_NAME, rootGroup, null);
        serviceGroupReference.set(createNestedGroups(rootChildGroup, 1));

        final ProcessGroupSummary originalProcessGroupSummary = context.getProcessGroupSummary().orElseThrow();

        final String renamedGroupName = "Renamed Group";
        rootChildGroup.setName(renamedGroupName);

        assertEquals(renamedGroupName, context.getProcessGroupSummary().orElseThrow().getName());
        assertEquals(ROOT_CHILD_GROUP_NAME, originalProcessGroupSummary.getName());
    }

    private ProcessGroup createNestedGroups(final ProcessGroup parentGroup, final int depth) {
        ProcessGroup group = parentGroup;
        for (int level = 1; level <= depth; level++) {
            group = createGroup("nested-group-" + level, "Nested Group " + level, group, null);
        }

        return group;
    }

    private ProcessGroup createGroup(final String identifier, final String name, final ProcessGroup parentGroup, final String connectorIdentifier) {
        final StandardProcessGroup group = new StandardProcessGroup(identifier, null, processScheduler, null, null, stateManagerProvider, flowManager, null, null, null, null,
            statelessGroupNodeFactory, null, connectorIdentifier);
        group.setName(name);

        if (parentGroup != null) {
            parentGroup.addProcessGroup(group);
        }

        return group;
    }

    private StandardVersionControlInformation createVersionControlInformation() {
        return new StandardVersionControlInformation.Builder()
            .registryId("registry-1")
            .bucketId("bucket-1")
            .flowId(FLOW_ID)
            .flowName(FLOW_NAME)
            .version(FLOW_VERSION)
            .status(new StandardVersionedFlowStatus(VersionedFlowState.UP_TO_DATE, VersionedFlowState.UP_TO_DATE.getDescription()))
            .build();
    }
}
