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

package org.apache.nifi.cs.tests.system;

import org.apache.nifi.annotation.lifecycle.OnEnabled;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.ConfigVerificationResult.Outcome;
import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.controller.ConfigurationContext;
import org.apache.nifi.controller.ControllerServiceInitializationContext;
import org.apache.nifi.controller.RegisteredFlowInfo;
import org.apache.nifi.controller.VerifiableControllerService;
import org.apache.nifi.logging.ComponentLog;

import java.util.List;
import java.util.Map;

/**
 * Reports the Connector and the Process Group Summary returned by the initialization context, as verification results and in a log
 * message when the service is enabled.
 */
public class OwnerInfoService extends AbstractControllerService implements VerifiableControllerService {

    public static final String CONNECTOR_STEP_NAME = "Connector";
    public static final String PROCESS_GROUP_SUMMARY_STEP_NAME = "Process Group Summary";
    public static final String NONE = "none";

    private volatile ControllerServiceInitializationContext initializationContext;

    @Override
    protected void init(final ControllerServiceInitializationContext context) {
        initializationContext = context;
    }

    @OnEnabled
    public void onEnabled(final ConfigurationContext context) {
        getLogger().info("[NIP-54] connector={} processGroupSummary={}", describeConnector(), describeProcessGroupSummary());
    }

    @Override
    public List<ConfigVerificationResult> verify(final ConfigurationContext context, final ComponentLog verificationLogger, final Map<String, String> variables) {
        final String connector = describeConnector();
        final String processGroupSummary = describeProcessGroupSummary();
        verificationLogger.info("[NIP-54] connector={} processGroupSummary={}", connector, processGroupSummary);

        final ConfigVerificationResult connectorResult = new ConfigVerificationResult.Builder()
            .verificationStepName(CONNECTOR_STEP_NAME)
            .outcome(Outcome.SUCCESSFUL)
            .explanation(connector)
            .build();
        final ConfigVerificationResult processGroupSummaryResult = new ConfigVerificationResult.Builder()
            .verificationStepName(PROCESS_GROUP_SUMMARY_STEP_NAME)
            .outcome(Outcome.SUCCESSFUL)
            .explanation(processGroupSummary)
            .build();
        return List.of(connectorResult, processGroupSummaryResult);
    }

    private String describeConnector() {
        return initializationContext.getConnectorInfo()
            .map(connectorInfo -> "id=%s, name=%s, className=%s".formatted(connectorInfo.getIdentifier(), connectorInfo.getName(), connectorInfo.getClassName()))
            .orElse(NONE);
    }

    private String describeProcessGroupSummary() {
        return initializationContext.getProcessGroupSummary()
            .map(rootChildGroup -> "id=%s, name=%s, registeredFlow=%s".formatted(rootChildGroup.getIdentifier(), rootChildGroup.getName(),
                rootChildGroup.getRegisteredFlow().map(OwnerInfoService::describeRegisteredFlow).orElse(NONE)))
            .orElse(NONE);
    }

    private static String describeRegisteredFlow(final RegisteredFlowInfo registeredFlow) {
        return "[id=%s, name=%s, version=%s]".formatted(registeredFlow.getIdentifier(), registeredFlow.getName(), registeredFlow.getVersion());
    }
}
