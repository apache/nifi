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
package org.apache.nifi.audit;

import org.apache.nifi.action.Action;
import org.apache.nifi.action.Component;
import org.apache.nifi.action.FlowChangeAction;
import org.apache.nifi.action.Operation;
import org.apache.nifi.action.component.details.FlowChangeExtensionDetails;
import org.apache.nifi.action.details.ActionDetails;
import org.apache.nifi.action.details.FlowChangeConfigureDetails;
import org.apache.nifi.bundle.BundleCoordinate;
import org.apache.nifi.components.connector.AssetReference;
import org.apache.nifi.components.connector.ConnectorConfiguration;
import org.apache.nifi.components.connector.ConnectorNode;
import org.apache.nifi.components.connector.ConnectorState;
import org.apache.nifi.components.connector.ConnectorSyncMode;
import org.apache.nifi.components.connector.ConnectorValueReference;
import org.apache.nifi.components.connector.NamedStepConfiguration;
import org.apache.nifi.components.connector.SecretReference;
import org.apache.nifi.components.connector.StepConfiguration;
import org.apache.nifi.components.connector.StringLiteralValue;
import org.apache.nifi.web.api.dto.AssetReferenceDTO;
import org.apache.nifi.web.api.dto.ConfigurationStepConfigurationDTO;
import org.apache.nifi.web.api.dto.ConnectorDTO;
import org.apache.nifi.web.api.dto.ConnectorValueReferenceDTO;
import org.apache.nifi.web.api.dto.PropertyGroupConfigurationDTO;
import org.apache.nifi.web.dao.ConnectorDAO;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Audits connector creation/removal and configuration changes.
 */
@Service
@Aspect
public class ConnectorAuditor extends NiFiAuditor {

    private static final Logger logger = LoggerFactory.getLogger(ConnectorAuditor.class);

    private static final String NAME = "Name";
    private static final String EXTENSION_VERSION = "Extension Version";

    /**
     * Audits the creation of connectors via createConnector().
     *
     * @param proceedingJoinPoint join point
     * @return connector node
     * @throws Throwable if an error occurs
     */
    @Around("within(org.apache.nifi.web.dao.ConnectorDAO+) && "
            + "execution(org.apache.nifi.components.connector.ConnectorNode createConnector(..))")
    public ConnectorNode createConnectorAdvice(final ProceedingJoinPoint proceedingJoinPoint) throws Throwable {
        final ConnectorNode connector = (ConnectorNode) proceedingJoinPoint.proceed();

        final Action action = generateAuditRecord(connector, Operation.Add);
        if (action != null) {
            saveAction(action, logger);
        }

        return connector;
    }

    /**
     * Audits the removal of a connector via deleteConnector().
     *
     * @param proceedingJoinPoint join point
     * @param connectorId connector id
     * @param connectorDAO connector dao
     * @throws Throwable if an error occurs
     */
    @Around("within(org.apache.nifi.web.dao.ConnectorDAO+) && "
            + "execution(void deleteConnector(java.lang.String)) && "
            + "args(connectorId) && "
            + "target(connectorDAO)")
    public void removeConnectorAdvice(final ProceedingJoinPoint proceedingJoinPoint, final String connectorId, final ConnectorDAO connectorDAO) throws Throwable {
        final ConnectorNode connector = connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY);

        proceedingJoinPoint.proceed();

        final Action action = generateAuditRecord(connector, Operation.Remove);
        if (action != null) {
            saveAction(action, logger);
        }
    }

    /**
     * Audits the starting of a connector via startConnector().
     *
     * @param proceedingJoinPoint join point
     * @param connectorId connector id
     * @param connectorDAO connector dao
     * @throws Throwable if an error occurs
     */
    @Around("within(org.apache.nifi.web.dao.ConnectorDAO+) && "
            + "execution(void startConnector(java.lang.String, ..)) && "
            + "args(connectorId, ..) && "
            + "target(connectorDAO)")
    public void startConnectorAdvice(final ProceedingJoinPoint proceedingJoinPoint, final String connectorId, final ConnectorDAO connectorDAO) throws Throwable {
        final ConnectorNode connector = connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY);
        final ConnectorState previousState = connector.getCurrentState();

        proceedingJoinPoint.proceed();

        if (isAuditable() && previousState != ConnectorState.RUNNING && previousState != ConnectorState.STARTING) {
            final Action action = generateAuditRecord(connector, Operation.Start);
            if (action != null) {
                saveAction(action, logger);
            }
        }
    }

    /**
     * Audits name and extension version changes via updateConnector().
     *
     * @param proceedingJoinPoint join point
     * @param connectorDTO connector dto
     * @param connectorDAO connector dao
     * @throws Throwable if an error occurs
     */
    @Around("within(org.apache.nifi.web.dao.ConnectorDAO+) && "
            + "execution(void updateConnector(org.apache.nifi.web.api.dto.ConnectorDTO)) && "
            + "args(connectorDTO) && "
            + "target(connectorDAO)")
    public void updateConnectorAdvice(final ProceedingJoinPoint proceedingJoinPoint, final ConnectorDTO connectorDTO, final ConnectorDAO connectorDAO) throws Throwable {
        ConnectorNode connector = connectorDAO.getConnector(connectorDTO.getId(), ConnectorSyncMode.LOCAL_ONLY);
        final Map<String, String> values = extractConfiguredPropertyValues(connector, connectorDTO);

        proceedingJoinPoint.proceed();

        connector = connectorDAO.getConnector(connectorDTO.getId(), ConnectorSyncMode.LOCAL_ONLY);
        if (!isAuditable()) {
            return;
        }

        final Map<String, String> updatedValues = extractConfiguredPropertyValues(connector, connectorDTO);
        final FlowChangeExtensionDetails connectorDetails = new FlowChangeExtensionDetails();
        connectorDetails.setType(connector.getComponentType());

        final Date actionTimestamp = new Date();
        final Collection<Action> actions = new ArrayList<>();

        for (Map.Entry<String, String> entry : updatedValues.entrySet()) {
            final String property = entry.getKey();
            final String newValue = entry.getValue();
            final String oldValue = values.get(property);
            if (oldValue != null && newValue != null && newValue.equals(oldValue)) {
                continue;
            }

            if (oldValue == null && newValue == null) {
                continue;
            }

            final FlowChangeConfigureDetails actionDetails = new FlowChangeConfigureDetails();
            actionDetails.setName(property);
            actionDetails.setValue(newValue);
            actionDetails.setPreviousValue(oldValue);

            final FlowChangeAction configurationAction = createFlowChangeAction();
            configurationAction.setOperation(Operation.Configure);
            configurationAction.setTimestamp(actionTimestamp);
            configurationAction.setSourceId(connector.getIdentifier());
            configurationAction.setSourceName(connector.getName());
            configurationAction.setComponentDetails(connectorDetails);
            configurationAction.setSourceType(Component.Connector);
            configurationAction.setActionDetails(actionDetails);
            actions.add(configurationAction);
        }

        if (!actions.isEmpty()) {
            saveActions(actions, logger);
        }
    }

    /**
     * Audits the stopping of a connector via stopConnector().
     *
     * @param proceedingJoinPoint join point
     * @param connectorId connector id
     * @param connectorDAO connector dao
     * @throws Throwable if an error occurs
     */
    @Around("within(org.apache.nifi.web.dao.ConnectorDAO+) && "
            + "execution(void stopConnector(java.lang.String)) && "
            + "args(connectorId) && "
            + "target(connectorDAO)")
    public void stopConnectorAdvice(final ProceedingJoinPoint proceedingJoinPoint, final String connectorId, final ConnectorDAO connectorDAO) throws Throwable {
        final ConnectorNode connector = connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY);
        final ConnectorState previousState = connector.getCurrentState();

        proceedingJoinPoint.proceed();

        if (isAuditable() && previousState != ConnectorState.STOPPED && previousState != ConnectorState.STOPPING) {
            final Action action = generateAuditRecord(connector, Operation.Stop);
            if (action != null) {
                saveAction(action, logger);
            }
        }
    }

    /**
     * Audits configuration step updates via updateConnectorConfigurationStep().
     *
     * @param proceedingJoinPoint join point
     * @param connectorId connector id
     * @param configurationStepName name of the configuration step
     * @param configurationStepConfiguration the configuration step configuration DTO
     * @param connectorDAO connector dao
     * @throws Throwable if an error occurs
     */
    @Around("within(org.apache.nifi.web.dao.ConnectorDAO+) && "
            + "execution(void updateConnectorConfigurationStep(java.lang.String, java.lang.String, org.apache.nifi.web.api.dto.ConfigurationStepConfigurationDTO)) && "
            + "args(connectorId, configurationStepName, configurationStepConfiguration) && "
            + "target(connectorDAO)")
    public void updateConfigurationStepAdvice(final ProceedingJoinPoint proceedingJoinPoint, final String connectorId, final String configurationStepName,
                                              final ConfigurationStepConfigurationDTO configurationStepConfiguration, final ConnectorDAO connectorDAO) throws Throwable {
        final ConnectorNode connector = connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY);

        final Map<String, String> previousValues = extractCurrentPropertyValues(connector, configurationStepName);

        proceedingJoinPoint.proceed();

        if (isAuditable()) {
            // Generate audit actions for each changed property, using the DTO for group structure
            final List<Action> actions = generateConfigurationChangeActions(connector, configurationStepName, previousValues, configurationStepConfiguration);
            if (!actions.isEmpty()) {
                saveActions(actions, logger);
            }
        }
    }

    /**
     * Extracts the current property values for a specific configuration step from the connector's working flow context.
     *
     * @param connector the connector node
     * @param configurationStepName the name of the configuration step
     * @return a map of property name to property value
     */
    private Map<String, String> extractCurrentPropertyValues(final ConnectorNode connector, final String configurationStepName) {
        final Map<String, String> result = new HashMap<>();

        final ConnectorConfiguration configuration = connector.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration();
        for (final NamedStepConfiguration namedStepConfig : configuration.getNamedStepConfigurations()) {
            if (Objects.equals(namedStepConfig.stepName(), configurationStepName)) {
                final StepConfiguration stepConfig = namedStepConfig.configuration();
                for (final Map.Entry<String, ConnectorValueReference> entry : stepConfig.getPropertyValues().entrySet()) {
                    result.put(entry.getKey(), formatValueReference(entry.getValue()));
                }
                break;
            }
        }

        return result;
    }

    /**
     * Formats a ConnectorValueReference as a string for audit logging.
     *
     * @param valueRef the value reference
     * @return the formatted string representation
     */
    private String formatValueReference(final ConnectorValueReference valueRef) {
        if (valueRef == null) {
            return null;
        }

        return switch (valueRef) {
            case StringLiteralValue stringLiteral -> stringLiteral.getValue();
            case AssetReference assetRef -> "assets:" + assetRef.getAssetIdentifiers();
            case SecretReference secretRef -> "secret:" + secretRef.getProviderId() + "/" + secretRef.getProviderName() + "/" + secretRef.getSecretName();
        };
    }

    /**
     * Formats a ConnectorValueReferenceDTO as a string for audit logging.
     *
     * @param valueRefDto the value reference DTO
     * @return the formatted string representation
     */
    private String formatValueReferenceDto(final ConnectorValueReferenceDTO valueRefDto) {
        if (valueRefDto == null) {
            return null;
        }

        final String valueType = valueRefDto.getValueType();
        if (valueType == null || "STRING_LITERAL".equals(valueType)) {
            return valueRefDto.getValue();
        } else if ("ASSET_REFERENCE".equals(valueType)) {
            return "assets:" + Stream.ofNullable(valueRefDto.getAssetReferences())
                .flatMap(List::stream)
                .map(AssetReferenceDTO::getId)
                .collect(Collectors.joining(","));
        } else if ("SECRET_REFERENCE".equals(valueType)) {
            return "secret:" + valueRefDto.getSecretProviderId() + "/" + valueRefDto.getSecretProviderName() + "/" + valueRefDto.getSecretName();
        }

        return valueRefDto.getValue();
    }

    /**
     * Generates audit actions for configuration changes by comparing previous values with the new values from the DTO.
     *
     * @param connector the connector node
     * @param configurationStepName the configuration step name
     * @param previousValues the previous property values (flat map: property name -> value)
     * @param configurationStepDto the configuration step DTO containing new values with group structure
     * @return list of actions for changed properties
     */
    private List<Action> generateConfigurationChangeActions(final ConnectorNode connector, final String configurationStepName,
                                                            final Map<String, String> previousValues, final ConfigurationStepConfigurationDTO configurationStepDto) {
        final List<Action> actions = new ArrayList<>();
        final Date timestamp = new Date();

        final FlowChangeExtensionDetails connectorDetails = new FlowChangeExtensionDetails();
        connectorDetails.setType(connector.getComponentType());

        if (configurationStepDto.getPropertyGroupConfigurations() == null) {
            return actions;
        }

        // Iterate through all property groups in the DTO to preserve group names for audit logging
        for (final PropertyGroupConfigurationDTO groupDto : configurationStepDto.getPropertyGroupConfigurations()) {
            final String groupName = groupDto.getPropertyGroupName();

            if (groupDto.getPropertyValues() == null) {
                continue;
            }

            // Check each property in this group
            for (final Map.Entry<String, ConnectorValueReferenceDTO> propertyEntry : groupDto.getPropertyValues().entrySet()) {
                final String propertyName = propertyEntry.getKey();
                final String newValue = formatValueReferenceDto(propertyEntry.getValue());
                final String previousValue = previousValues.get(propertyName);

                // Only create an action if the value changed
                if (!Objects.equals(previousValue, newValue)) {
                    final String fullPropertyName = formatPropertyName(configurationStepName, groupName, propertyName);

                    final FlowChangeConfigureDetails actionDetails = new FlowChangeConfigureDetails();
                    actionDetails.setName(fullPropertyName);
                    actionDetails.setPreviousValue(previousValue);
                    actionDetails.setValue(newValue);

                    final FlowChangeAction configurationAction = createFlowChangeAction();
                    configurationAction.setOperation(Operation.Configure);
                    configurationAction.setTimestamp(timestamp);
                    configurationAction.setSourceId(connector.getIdentifier());
                    configurationAction.setSourceName(connector.getName());
                    configurationAction.setSourceType(Component.Connector);
                    configurationAction.setComponentDetails(connectorDetails);
                    configurationAction.setActionDetails(actionDetails);

                    actions.add(configurationAction);
                }
            }
        }

        return actions;
    }

    /**
     * Formats the property name for audit logging, including step and group context.
     *
     * @param stepName the configuration step name
     * @param groupName the property group name
     * @param propertyName the property name
     * @return the formatted property name
     */
    private String formatPropertyName(final String stepName, final String groupName, final String propertyName) {
        if (groupName == null || groupName.isEmpty()) {
            return stepName + " / " + propertyName;
        }
        return stepName + " / " + groupName + " / " + propertyName;
    }

    /**
     * Audits application of connector updates via applyConnectorUpdate().
     *
     * @param proceedingJoinPoint join point
     * @param connectorId connector id
     * @param connectorDAO connector dao
     * @throws Throwable if an error occurs
     */
    @Around("within(org.apache.nifi.web.dao.ConnectorDAO+) && "
            + "execution(void applyConnectorUpdate(java.lang.String)) && "
            + "args(connectorId) && "
            + "target(connectorDAO)")
    public void applyConnectorUpdateAdvice(final ProceedingJoinPoint proceedingJoinPoint, final String connectorId, final ConnectorDAO connectorDAO) throws Throwable {
        final ConnectorNode connector = connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY);

        proceedingJoinPoint.proceed();

        if (isAuditable()) {
            final FlowChangeExtensionDetails connectorDetails = new FlowChangeExtensionDetails();
            connectorDetails.setType(connector.getComponentType());

            final FlowChangeConfigureDetails actionDetails = new FlowChangeConfigureDetails();
            actionDetails.setName("Applied Update");
            actionDetails.setValue("true");
            actionDetails.setPreviousValue(null);

            final FlowChangeAction configurationAction = createFlowChangeAction();
            configurationAction.setOperation(Operation.Configure);
            configurationAction.setTimestamp(new Date());
            configurationAction.setSourceId(connector.getIdentifier());
            configurationAction.setSourceName(connector.getName());
            configurationAction.setSourceType(Component.Connector);
            configurationAction.setComponentDetails(connectorDetails);
            configurationAction.setActionDetails(actionDetails);

            saveAction(configurationAction, logger);
        }
    }

    @Around("within(org.apache.nifi.web.dao.ConnectorDAO+) && "
            + "execution(void migrateFromVersionedFlow(java.lang.String, java.lang.String, org.apache.nifi.flow.VersionedExternalFlow, java.util.function.BooleanSupplier)) && "
            + "args(connectorId, processGroupId, sourceFlow, cancellationCheck) && "
            + "target(connectorDAO)")
    public void migrateConnectorAdvice(final ProceedingJoinPoint proceedingJoinPoint, final String connectorId, final String processGroupId,
                                       final Object sourceFlow, final Object cancellationCheck, final ConnectorDAO connectorDAO) throws Throwable {
        final ConnectorNode connector = connectorDAO.getConnector(connectorId);

        proceedingJoinPoint.proceed();

        if (isAuditable()) {
            final FlowChangeConfigureDetails actionDetails = new FlowChangeConfigureDetails();
            actionDetails.setName("Connector migrated from Versioned Process Group");
            actionDetails.setPreviousValue(null);
            actionDetails.setValue(processGroupId == null ? "Uploaded payload" : processGroupId);

            final Action action = generateAuditRecord(connector, Operation.Configure, actionDetails);
            if (action != null) {
                saveAction(action, logger);
            }
        }
    }

    private Map<String, String> extractConfiguredPropertyValues(final ConnectorNode connector, final ConnectorDTO connectorDTO) {
        final Map<String, String> values = new HashMap<>();
        if (connectorDTO.getName() != null) {
            values.put(NAME, connector.getName());
        }
        if (connectorDTO.getBundle() != null) {
            final BundleCoordinate bundle = connector.getBundleCoordinate();
            values.put(EXTENSION_VERSION, formatExtensionVersion(connector.getComponentType(), bundle));
        }
        return values;
    }

    /**
     * Generates an audit record for a connector.
     *
     * @param connector the connector
     * @param operation the operation
     * @return the action
     */
    public Action generateAuditRecord(final ConnectorNode connector, final Operation operation) {
        return generateAuditRecord(connector, operation, null);
    }

    /**
     * Generates an audit record for a connector.
     *
     * @param connector the connector
     * @param operation the operation
     * @param actionDetails the action details
     * @return the action
     */
    public Action generateAuditRecord(final ConnectorNode connector, final Operation operation, final ActionDetails actionDetails) {
        FlowChangeAction action = null;

        if (isAuditable()) {
            final FlowChangeExtensionDetails connectorDetails = new FlowChangeExtensionDetails();
            connectorDetails.setType(connector.getComponentType());

            action = createFlowChangeAction();
            action.setOperation(operation);
            action.setSourceId(connector.getIdentifier());
            action.setSourceName(connector.getName());
            action.setSourceType(Component.Connector);
            action.setComponentDetails(connectorDetails);

            if (actionDetails != null) {
                action.setActionDetails(actionDetails);
            }
        }

        return action;
    }
}

