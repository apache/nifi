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

import org.apache.nifi.components.connector.ConnectorNode;
import org.apache.nifi.components.connector.ConnectorRepository;
import org.apache.nifi.components.connector.ConnectorState;
import org.apache.nifi.components.connector.ConnectorSyncMode;
import org.apache.nifi.components.connector.FrameworkFlowContext;
import org.apache.nifi.controller.FlowController;
import org.apache.nifi.controller.exception.ValidationException;
import org.apache.nifi.controller.flow.FlowManager;
import org.apache.nifi.groups.ProcessGroup;
import org.apache.nifi.groups.RemoteProcessGroup;
import org.apache.nifi.remote.RemoteGroupPort;
import org.apache.nifi.web.ResourceNotFoundException;
import org.apache.nifi.web.api.dto.BatchSettingsDTO;
import org.apache.nifi.web.api.dto.RemoteProcessGroupPortDTO;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TestStandardRemoteProcessGroupDAO {

    private static final String CONNECTOR_REMOTE_PROCESS_GROUP_ID = "connector-remote-process-group-id";

    private void validate(final StandardRemoteProcessGroupDAO dao, final RemoteProcessGroupPortDTO dto, final String... errMessageKeywords) {
        try {
            dao.verifyUpdateInputPort(dto.getGroupId(), dto);
            if (errMessageKeywords.length > 0) {
                fail("Validation should fail with keywords: " + Arrays.asList(errMessageKeywords));
            }
        } catch (ValidationException e) {
            if (errMessageKeywords.length == 0) {
                fail("Validation should pass, but failed with: " + e);
            }
            final List<String> validationErrors = e.getValidationErrors();
            assertEquals(1, validationErrors.size(), "Validation should return one validationErrors");
            final String validationError = validationErrors.get(0);
            for (String errMessageKeyword : errMessageKeywords) {
                assertTrue(validationError.contains(errMessageKeyword), "validation error message should contain " + errMessageKeyword + ", but was: " + validationError);
            }
        }
    }

    @Test
    public void testVerifyUpdateInputPort() {
        final StandardRemoteProcessGroupDAO dao = new StandardRemoteProcessGroupDAO();

        final String remoteProcessGroupId = "remote-process-group-id";
        final String remoteProcessGroupInputPortId = "remote-process-group-input-port-id";

        final FlowController flowController = mock(FlowController.class);
        final FlowManager flowManager = mock(FlowManager.class);
        when(flowController.getFlowManager()).thenReturn(flowManager);

        final ProcessGroup processGroup = mock(ProcessGroup.class);
        final RemoteProcessGroup remoteProcessGroup = mock(RemoteProcessGroup.class);
        final RemoteGroupPort remoteGroupPort = mock(RemoteGroupPort.class);

        dao.setFlowController(flowController);
        when(flowManager.getRootGroup()).thenReturn(processGroup);
        when(flowManager.getGroup(any())).thenReturn(processGroup);
        when(processGroup.findRemoteProcessGroup(eq(remoteProcessGroupId))).thenReturn(remoteProcessGroup);
        when(remoteProcessGroup.getInputPort(remoteProcessGroupInputPortId)).thenReturn(remoteGroupPort);
        when(remoteGroupPort.getName()).thenReturn("remote-group-port");

        final RemoteProcessGroupPortDTO dto = new RemoteProcessGroupPortDTO();
        dto.setGroupId(remoteProcessGroupId);
        dto.setId(remoteProcessGroupInputPortId);
        dto.setTargetId(remoteProcessGroupInputPortId);
        final BatchSettingsDTO batchSettings = new BatchSettingsDTO();
        dto.setBatchSettings(batchSettings);

        // Empty input values should pass validation.
        dao.verifyUpdateInputPort(remoteProcessGroupId, dto);

        // Concurrent tasks
        dto.setConcurrentlySchedulableTaskCount(0);
        validate(dao, dto, "Concurrent tasks", "positive integer");

        dto.setConcurrentlySchedulableTaskCount(2);
        validate(dao, dto);

        // Batch count
        batchSettings.setCount(-1);
        validate(dao, dto, "Batch count", "positive integer");

        batchSettings.setCount(0);
        validate(dao, dto);

        batchSettings.setCount(1000);
        validate(dao, dto);

        // Batch size
        batchSettings.setSize("AB");
        validate(dao, dto, "Batch size", "Data Size");

        batchSettings.setSize("10 days");
        validate(dao, dto, "Batch size", "Data Size");

        batchSettings.setSize("300MB");
        validate(dao, dto);

        // Batch duration
        batchSettings.setDuration("AB");
        validate(dao, dto, "Batch duration", "Time Unit");

        batchSettings.setDuration("10 KB");
        validate(dao, dto, "Batch duration", "Time Unit");

        batchSettings.setDuration("10 secs");
        validate(dao, dto);

    }

    @Test
    public void testLocateConnectorManagedRemoteProcessGroupInTroubleshooting() {
        final StandardRemoteProcessGroupDAO dao = new StandardRemoteProcessGroupDAO();
        final RemoteProcessGroup remoteProcessGroup = mockConnectorManagedRemoteProcessGroup(dao, ConnectorState.TROUBLESHOOTING);

        assertSame(remoteProcessGroup, dao.getRemoteProcessGroup(CONNECTOR_REMOTE_PROCESS_GROUP_ID));
    }

    @Test
    public void testLocateConnectorManagedRemoteProcessGroupOutsideTroubleshooting() {
        final StandardRemoteProcessGroupDAO dao = new StandardRemoteProcessGroupDAO();
        mockConnectorManagedRemoteProcessGroup(dao, ConnectorState.RUNNING);

        assertThrows(ConnectorManagedAccessException.class, () -> dao.getRemoteProcessGroup(CONNECTOR_REMOTE_PROCESS_GROUP_ID));
    }

    @Test
    public void testLocateConnectorManagedRemoteProcessGroupIncludingConnectorManagedOutsideTroubleshooting() {
        final StandardRemoteProcessGroupDAO dao = new StandardRemoteProcessGroupDAO();
        final RemoteProcessGroup remoteProcessGroup = mockConnectorManagedRemoteProcessGroup(dao, ConnectorState.RUNNING);

        assertSame(remoteProcessGroup, dao.locateRemoteProcessGroup(CONNECTOR_REMOTE_PROCESS_GROUP_ID, true));
    }

    @Test
    public void testLocateUnknownRemoteProcessGroup() {
        final StandardRemoteProcessGroupDAO dao = new StandardRemoteProcessGroupDAO();
        mockConnectorManagedRemoteProcessGroup(dao, ConnectorState.TROUBLESHOOTING);

        assertThrows(ResourceNotFoundException.class, () -> dao.getRemoteProcessGroup("unknown-remote-process-group-id"));
    }

    private RemoteProcessGroup mockConnectorManagedRemoteProcessGroup(final StandardRemoteProcessGroupDAO dao, final ConnectorState connectorState) {
        final FlowController flowController = mock(FlowController.class);
        final FlowManager flowManager = mock(FlowManager.class);
        final ConnectorRepository connectorRepository = mock(ConnectorRepository.class);
        when(flowController.getFlowManager()).thenReturn(flowManager);
        when(flowController.getConnectorRepository()).thenReturn(connectorRepository);
        dao.setFlowController(flowController);

        final ProcessGroup rootGroup = mock(ProcessGroup.class);
        when(flowManager.getRootGroup()).thenReturn(rootGroup);

        final ConnectorNode connector = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedGroup = mock(ProcessGroup.class);
        final RemoteProcessGroup remoteProcessGroup = mock(RemoteProcessGroup.class);
        when(connectorRepository.getConnectors(ConnectorSyncMode.LOCAL_ONLY)).thenReturn(List.of(connector));
        when(connector.getActiveFlowContext()).thenReturn(flowContext);
        when(connector.getCurrentState()).thenReturn(connectorState);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedGroup);
        when(managedGroup.findRemoteProcessGroup(CONNECTOR_REMOTE_PROCESS_GROUP_ID)).thenReturn(remoteProcessGroup);
        when(managedGroup.findOwningConnector()).thenReturn(Optional.of(connector));
        when(remoteProcessGroup.getProcessGroup()).thenReturn(managedGroup);
        return remoteProcessGroup;
    }

}
