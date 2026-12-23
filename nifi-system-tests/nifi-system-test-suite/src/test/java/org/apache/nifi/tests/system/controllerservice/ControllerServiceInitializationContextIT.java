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
package org.apache.nifi.tests.system.controllerservice;

import org.apache.nifi.tests.system.NiFiSystemIT;
import org.apache.nifi.toolkit.client.NiFiClientException;
import org.apache.nifi.web.api.dto.ConfigVerificationResultDTO;
import org.apache.nifi.web.api.dto.VersionControlInformationDTO;
import org.apache.nifi.web.api.entity.ConnectorEntity;
import org.apache.nifi.web.api.entity.ControllerServiceEntity;
import org.apache.nifi.web.api.entity.FlowRegistryClientEntity;
import org.apache.nifi.web.api.entity.ProcessGroupEntity;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies the Connector and Process Group Summary that a Controller Service obtains from its initialization context, as reported
 * through the verification results of the OwnerInfoService test extension.
 */
public class ControllerServiceInitializationContextIT extends NiFiSystemIT {

    private static final String OWNER_INFO_SERVICE = "OwnerInfoService";
    private static final String OWNER_INFO_CONNECTOR = "OwnerInfoConnector";
    private static final String CONNECTOR_STEP_NAME = "Connector";
    private static final String PROCESS_GROUP_SUMMARY_STEP_NAME = "Process Group Summary";
    private static final String CONFIGURATION_STEP_NAME = "Owner Info";
    private static final String NONE = "none";

    @Test
    public void testServiceInRootGroup() throws NiFiClientException, IOException, InterruptedException {
        final ControllerServiceEntity service = getClientUtil().createControllerService(OWNER_INFO_SERVICE, "root");

        final List<ConfigVerificationResultDTO> results = getClientUtil().verifyControllerServiceConfig(service.getId(), Map.of());

        assertEquals(NONE, getExplanation(results, CONNECTOR_STEP_NAME));
        assertEquals(NONE, getExplanation(results, PROCESS_GROUP_SUMMARY_STEP_NAME));
    }

    @Test
    public void testServiceInNestedGroupOfRootChildGroup() throws NiFiClientException, IOException, InterruptedException {
        final ProcessGroupEntity rootChildGroup = getClientUtil().createProcessGroup("Root Child", "root");
        final ProcessGroupEntity firstLevelGroup = getClientUtil().createProcessGroup("Level 1", rootChildGroup.getId());
        final ProcessGroupEntity secondLevelGroup = getClientUtil().createProcessGroup("Level 2", firstLevelGroup.getId());
        final ControllerServiceEntity service = getClientUtil().createControllerService(OWNER_INFO_SERVICE, secondLevelGroup.getId());

        List<ConfigVerificationResultDTO> results = getClientUtil().verifyControllerServiceConfig(service.getId(), Map.of());
        assertEquals(NONE, getExplanation(results, CONNECTOR_STEP_NAME));
        assertEquals(describeRootChildGroup(rootChildGroup.getId(), "Root Child", NONE), getExplanation(results, PROCESS_GROUP_SUMMARY_STEP_NAME));

        final ProcessGroupEntity currentRootChildGroup = getNifiClient().getProcessGroupClient().getProcessGroup(rootChildGroup.getId());
        currentRootChildGroup.getComponent().setName("Renamed Root Child");
        getNifiClient().getProcessGroupClient().updateProcessGroup(currentRootChildGroup);

        results = getClientUtil().verifyControllerServiceConfig(service.getId(), Map.of());
        assertEquals(describeRootChildGroup(rootChildGroup.getId(), "Renamed Root Child", NONE), getExplanation(results, PROCESS_GROUP_SUMMARY_STEP_NAME));
    }

    @Test
    public void testServiceInVersionedRootChildGroup() throws NiFiClientException, IOException, InterruptedException {
        final FlowRegistryClientEntity registryClient = registerClient();
        final ProcessGroupEntity rootChildGroup = getClientUtil().createProcessGroup("Versioned Root Child", "root");
        final ProcessGroupEntity childGroup = getClientUtil().createProcessGroup("Child", rootChildGroup.getId());
        final ControllerServiceEntity service = getClientUtil().createControllerService(OWNER_INFO_SERVICE, childGroup.getId());

        final VersionControlInformationDTO versionControlInformation = getClientUtil().startVersionControl(rootChildGroup, registryClient, "test-flows", "Owner Info Flow")
            .getVersionControlInformation();

        final List<ConfigVerificationResultDTO> results = getClientUtil().verifyControllerServiceConfig(service.getId(), Map.of());

        // The flow name is refreshed in the background from the Flow Registry Client, and the file system test client does not store flow names
        final String rootChildGroupExplanation = getExplanation(results, PROCESS_GROUP_SUMMARY_STEP_NAME);
        final String expectedPrefix = describeRootChildGroup(rootChildGroup.getId(), "Versioned Root Child", "[id=%s, name=".formatted(versionControlInformation.getFlowId()));
        assertTrue(rootChildGroupExplanation.startsWith(expectedPrefix), rootChildGroupExplanation);
        assertTrue(rootChildGroupExplanation.endsWith(", version=%s]".formatted(versionControlInformation.getVersion())), rootChildGroupExplanation);
        assertEquals(NONE, getExplanation(results, CONNECTOR_STEP_NAME));
    }

    @Test
    public void testServicesInConnectorManagedFlow() throws NiFiClientException, IOException, InterruptedException {
        final ConnectorEntity connector = getClientUtil().createConnector(OWNER_INFO_CONNECTOR);

        final List<ConfigVerificationResultDTO> results = getClientUtil().verifyConnectorStepConfig(connector.getId(), CONFIGURATION_STEP_NAME, Map.of());

        final String expectedConnector = "id=%s, name=%s, className=%s".formatted(connector.getId(), connector.getComponent().getName(), connector.getComponent().getType());
        for (final String serviceName : List.of("Root Owner Info Service", "Nested Owner Info Service")) {
            final List<ConfigVerificationResultDTO> serviceResults = results.stream()
                .filter(result -> serviceName.equals(result.getSubject()))
                .toList();
            assertEquals(expectedConnector, getExplanation(serviceResults, CONNECTOR_STEP_NAME));
            assertEquals(NONE, getExplanation(serviceResults, PROCESS_GROUP_SUMMARY_STEP_NAME));
        }
    }

    private String describeRootChildGroup(final String identifier, final String name, final String registeredFlow) {
        return "id=%s, name=%s, registeredFlow=%s".formatted(identifier, name, registeredFlow);
    }

    private String getExplanation(final List<ConfigVerificationResultDTO> results, final String verificationStepName) {
        return results.stream()
            .filter(result -> verificationStepName.equals(result.getVerificationStepName()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("No verification result for step [%s] in %s".formatted(verificationStepName, results)))
            .getExplanation();
    }
}
