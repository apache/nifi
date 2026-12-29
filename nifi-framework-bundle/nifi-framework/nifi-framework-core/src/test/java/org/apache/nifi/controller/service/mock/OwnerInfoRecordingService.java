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
package org.apache.nifi.controller.service.mock;

import org.apache.nifi.annotation.lifecycle.OnEnabled;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.controller.ConfigurationContext;
import org.apache.nifi.controller.ConnectorInfo;
import org.apache.nifi.controller.ControllerServiceInitializationContext;
import org.apache.nifi.controller.ProcessGroupSummary;
import org.apache.nifi.controller.VerifiableControllerService;
import org.apache.nifi.logging.ComponentLog;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Records the Connector and Process Group Summary reported by the initialization context when the service is
 * initialized and when it is enabled.
 */
public class OwnerInfoRecordingService extends AbstractControllerService implements VerifiableControllerService {

    private volatile ControllerServiceInitializationContext initializationContext;
    private volatile Optional<ConnectorInfo> connectorInfoAtInitialization;
    private volatile Optional<ProcessGroupSummary> processGroupSummaryAtInitialization;
    private volatile Optional<ConnectorInfo> connectorInfoAtEnable;
    private volatile Optional<ProcessGroupSummary> processGroupSummaryAtEnable;

    @Override
    protected void init(final ControllerServiceInitializationContext context) {
        initializationContext = context;
        connectorInfoAtInitialization = context.getConnectorInfo();
        processGroupSummaryAtInitialization = context.getProcessGroupSummary();
    }

    @OnEnabled
    public void onEnabled(final ConfigurationContext context) {
        connectorInfoAtEnable = initializationContext.getConnectorInfo();
        processGroupSummaryAtEnable = initializationContext.getProcessGroupSummary();
    }

    @Override
    public List<ConfigVerificationResult> verify(final ConfigurationContext context, final ComponentLog verificationLogger, final Map<String, String> variables) {
        return List.of();
    }

    public ControllerServiceInitializationContext getInitializationContext() {
        return initializationContext;
    }

    public Optional<ConnectorInfo> getConnectorInfoAtInitialization() {
        return connectorInfoAtInitialization;
    }

    public Optional<ProcessGroupSummary> getProcessGroupSummaryAtInitialization() {
        return processGroupSummaryAtInitialization;
    }

    public Optional<ConnectorInfo> getConnectorInfoAtEnable() {
        return connectorInfoAtEnable;
    }

    public Optional<ProcessGroupSummary> getProcessGroupSummaryAtEnable() {
        return processGroupSummaryAtEnable;
    }
}
