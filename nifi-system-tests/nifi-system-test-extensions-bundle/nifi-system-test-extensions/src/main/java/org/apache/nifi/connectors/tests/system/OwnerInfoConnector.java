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

package org.apache.nifi.connectors.tests.system;

import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.connector.AbstractConnector;
import org.apache.nifi.components.connector.ConfigurationStep;
import org.apache.nifi.components.connector.components.ControllerServiceFacade;
import org.apache.nifi.components.connector.components.FlowContext;
import org.apache.nifi.components.connector.components.ProcessGroupFacade;
import org.apache.nifi.components.connector.util.VersionedFlowUtils;
import org.apache.nifi.flow.Bundle;
import org.apache.nifi.flow.ScheduledState;
import org.apache.nifi.flow.VersionedControllerService;
import org.apache.nifi.flow.VersionedExternalFlow;
import org.apache.nifi.flow.VersionedProcessGroup;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Test Connector whose managed flow contains an OwnerInfoService in the managed root group and another two Process Groups below it.
 * Verifying the configuration step verifies every Controller Service in the managed flow, using the name of the service as the subject
 * of its verification results.
 */
public class OwnerInfoConnector extends AbstractConnector {

    public static final String CONFIGURATION_STEP_NAME = "Owner Info";
    public static final String ROOT_SERVICE_NAME = "Root Owner Info Service";
    public static final String NESTED_SERVICE_NAME = "Nested Owner Info Service";

    private static final Bundle SYSTEM_TEST_EXTENSIONS_BUNDLE = new Bundle("org.apache.nifi", "nifi-system-test-extensions-services-nar", "2.8.0-SNAPSHOT");
    private static final String OWNER_INFO_SERVICE_TYPE = "org.apache.nifi.cs.tests.system.OwnerInfoService";

    private static final ConfigurationStep CONFIGURATION_STEP = new ConfigurationStep.Builder()
        .name(CONFIGURATION_STEP_NAME)
        .propertyGroups(List.of())
        .build();

    @Override
    protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
    }

    @Override
    public VersionedExternalFlow getInitialFlow() {
        final VersionedProcessGroup rootGroup = VersionedFlowUtils.createProcessGroup("owner-info-root-group", "Owner Info Flow");
        addOwnerInfoService(rootGroup, ROOT_SERVICE_NAME);

        final VersionedProcessGroup firstLevelGroup = VersionedFlowUtils.createProcessGroup("owner-info-level-1-group", "Level 1");
        firstLevelGroup.setGroupIdentifier(rootGroup.getIdentifier());
        rootGroup.getProcessGroups().add(firstLevelGroup);

        final VersionedProcessGroup secondLevelGroup = VersionedFlowUtils.createProcessGroup("owner-info-level-2-group", "Level 2");
        secondLevelGroup.setGroupIdentifier(firstLevelGroup.getIdentifier());
        firstLevelGroup.getProcessGroups().add(secondLevelGroup);
        addOwnerInfoService(secondLevelGroup, NESTED_SERVICE_NAME);

        final VersionedExternalFlow flow = new VersionedExternalFlow();
        flow.setFlowContents(rootGroup);
        return flow;
    }

    @Override
    public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
        // This Connector's flow structure is static and does not depend on runtime configuration.
        return getInitialFlow();
    }

    @Override
    public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> propertyValueOverrides, final FlowContext flowContext) {
        final List<ConfigVerificationResult> results = new ArrayList<>();
        verifyControllerServices(flowContext.getRootGroup(), results);
        return results;
    }

    @Override
    public List<ConfigurationStep> getConfigurationSteps() {
        return List.of(CONFIGURATION_STEP);
    }

    @Override
    public void applyUpdate(final FlowContext workingFlowContext, final FlowContext activeFlowContext) {
    }

    private void addOwnerInfoService(final VersionedProcessGroup group, final String name) {
        final VersionedControllerService service = VersionedFlowUtils.addControllerService(group, OWNER_INFO_SERVICE_TYPE, SYSTEM_TEST_EXTENSIONS_BUNDLE, name);
        service.setScheduledState(ScheduledState.ENABLED);
    }

    private void verifyControllerServices(final ProcessGroupFacade group, final List<ConfigVerificationResult> results) {
        for (final ControllerServiceFacade service : group.getControllerServices()) {
            final String serviceName = service.getDefinition().getName();
            for (final ConfigVerificationResult result : service.verify(Map.of(), Map.of())) {
                results.add(new ConfigVerificationResult.Builder()
                    .subject(serviceName)
                    .verificationStepName(result.getVerificationStepName())
                    .outcome(result.getOutcome())
                    .explanation(result.getExplanation())
                    .build());
            }
        }

        for (final ProcessGroupFacade childGroup : group.getProcessGroups()) {
            verifyControllerServices(childGroup, results);
        }
    }
}
