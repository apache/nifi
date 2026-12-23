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
package org.apache.nifi.web;

import org.apache.nifi.action.Component;
import org.apache.nifi.action.FlowChangeAction;
import org.apache.nifi.action.Operation;
import org.apache.nifi.admin.service.AuditService;
import org.apache.nifi.asset.Asset;
import org.apache.nifi.asset.AssetManager;
import org.apache.nifi.authorization.AccessDeniedException;
import org.apache.nifi.authorization.AuthorizableLookup;
import org.apache.nifi.authorization.AuthorizationRequest;
import org.apache.nifi.authorization.AuthorizationResult;
import org.apache.nifi.authorization.Authorizer;
import org.apache.nifi.authorization.ComponentAuthorizable;
import org.apache.nifi.authorization.ConnectionAuthorizable;
import org.apache.nifi.authorization.Group;
import org.apache.nifi.authorization.ProcessGroupAuthorizable;
import org.apache.nifi.authorization.RequestAction;
import org.apache.nifi.authorization.Resource;
import org.apache.nifi.authorization.User;
import org.apache.nifi.authorization.resource.Authorizable;
import org.apache.nifi.authorization.resource.ResourceFactory;
import org.apache.nifi.authorization.resource.ResourceType;
import org.apache.nifi.authorization.user.NiFiUser;
import org.apache.nifi.authorization.user.NiFiUserDetails;
import org.apache.nifi.authorization.user.StandardNiFiUser;
import org.apache.nifi.authorization.user.StandardNiFiUser.Builder;
import org.apache.nifi.bundle.Bundle;
import org.apache.nifi.bundle.BundleCoordinate;
import org.apache.nifi.bundle.BundleDetails;
import org.apache.nifi.cluster.coordination.ClusterCoordinator;
import org.apache.nifi.cluster.coordination.node.NodeConnectionState;
import org.apache.nifi.cluster.protocol.NodeIdentifier;
import org.apache.nifi.components.Backlog;
import org.apache.nifi.components.BacklogReportingException;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.connector.BacklogReportingConnector;
import org.apache.nifi.components.connector.Connector;
import org.apache.nifi.components.connector.ConnectorMigrationSource;
import org.apache.nifi.components.connector.ConnectorNode;
import org.apache.nifi.components.connector.ConnectorState;
import org.apache.nifi.components.connector.ConnectorSyncMode;
import org.apache.nifi.components.connector.FrameworkFlowContext;
import org.apache.nifi.components.connector.Secret;
import org.apache.nifi.components.connector.secrets.AuthorizableSecret;
import org.apache.nifi.components.state.Scope;
import org.apache.nifi.components.state.StateManagerProvider;
import org.apache.nifi.components.state.StateMap;
import org.apache.nifi.components.validation.ValidationStatus;
import org.apache.nifi.connectable.Connectable;
import org.apache.nifi.connectable.ConnectableType;
import org.apache.nifi.connectable.Connection;
import org.apache.nifi.connectable.Port;
import org.apache.nifi.controller.ClusterTopologyProvider;
import org.apache.nifi.controller.ControllerService;
import org.apache.nifi.controller.Counter;
import org.apache.nifi.controller.FlowController;
import org.apache.nifi.controller.ProcessorNode;
import org.apache.nifi.controller.PropertyConfiguration;
import org.apache.nifi.controller.ScheduledState;
import org.apache.nifi.controller.flow.FlowManager;
import org.apache.nifi.controller.service.ControllerServiceNode;
import org.apache.nifi.controller.service.ControllerServiceProvider;
import org.apache.nifi.controller.service.ControllerServiceState;
import org.apache.nifi.controller.status.ProcessGroupStatus;
import org.apache.nifi.flow.ConnectableComponent;
import org.apache.nifi.flow.ConnectableComponentType;
import org.apache.nifi.flow.ExecutionEngine;
import org.apache.nifi.flow.ExternalControllerServiceReference;
import org.apache.nifi.flow.ParameterProviderReference;
import org.apache.nifi.flow.VersionedComponent;
import org.apache.nifi.flow.VersionedConnection;
import org.apache.nifi.flow.VersionedControllerService;
import org.apache.nifi.flow.VersionedParameterContext;
import org.apache.nifi.flow.VersionedProcessGroup;
import org.apache.nifi.flow.VersionedProcessor;
import org.apache.nifi.flow.VersionedPropertyDescriptor;
import org.apache.nifi.flow.VersionedReportingTask;
import org.apache.nifi.flow.VersionedReportingTaskSnapshot;
import org.apache.nifi.flowanalysis.EnforcementPolicy;
import org.apache.nifi.groups.ComponentAdditions;
import org.apache.nifi.groups.ProcessGroup;
import org.apache.nifi.groups.RemoteProcessGroup;
import org.apache.nifi.groups.StatelessGroupScheduledState;
import org.apache.nifi.groups.VersionedComponentAdditions;
import org.apache.nifi.history.History;
import org.apache.nifi.history.HistoryQuery;
import org.apache.nifi.nar.ExtensionManager;
import org.apache.nifi.parameter.Parameter;
import org.apache.nifi.parameter.ParameterContext;
import org.apache.nifi.parameter.ParameterContextLookup;
import org.apache.nifi.parameter.ParameterDescriptor;
import org.apache.nifi.parameter.ParameterReferenceManager;
import org.apache.nifi.processor.Processor;
import org.apache.nifi.registry.flow.FlowRegistryClientNode;
import org.apache.nifi.registry.flow.FlowRegistryClientUserContext;
import org.apache.nifi.registry.flow.FlowRegistryException;
import org.apache.nifi.registry.flow.FlowRegistryUtil;
import org.apache.nifi.registry.flow.FlowSnapshotContainer;
import org.apache.nifi.registry.flow.FlowVersionLocation;
import org.apache.nifi.registry.flow.RegisteredFlowSnapshot;
import org.apache.nifi.registry.flow.StandardVersionControlInformation;
import org.apache.nifi.registry.flow.VersionControlInformation;
import org.apache.nifi.registry.flow.VersionedFlowState;
import org.apache.nifi.registry.flow.VersionedFlowStatus;
import org.apache.nifi.registry.flow.diff.ComparableDataFlow;
import org.apache.nifi.registry.flow.diff.DifferenceType;
import org.apache.nifi.registry.flow.diff.FlowComparator;
import org.apache.nifi.registry.flow.diff.FlowComparatorVersionedStrategy;
import org.apache.nifi.registry.flow.diff.FlowComparison;
import org.apache.nifi.registry.flow.diff.StandardComparableDataFlow;
import org.apache.nifi.registry.flow.diff.StandardFlowComparator;
import org.apache.nifi.registry.flow.diff.StandardFlowDifference;
import org.apache.nifi.registry.flow.diff.StaticDifferenceDescriptor;
import org.apache.nifi.registry.flow.mapping.FlowMappingOptions;
import org.apache.nifi.registry.flow.mapping.InstantiatedConnectableComponent;
import org.apache.nifi.registry.flow.mapping.InstantiatedVersionedConnection;
import org.apache.nifi.registry.flow.mapping.InstantiatedVersionedPort;
import org.apache.nifi.registry.flow.mapping.InstantiatedVersionedProcessGroup;
import org.apache.nifi.registry.flow.mapping.VersionedComponentFlowMapper;
import org.apache.nifi.remote.PublicPort;
import org.apache.nifi.remote.RemoteGroupPort;
import org.apache.nifi.reporting.Bulletin;
import org.apache.nifi.reporting.BulletinFactory;
import org.apache.nifi.reporting.BulletinQuery;
import org.apache.nifi.reporting.BulletinRepository;
import org.apache.nifi.reporting.ComponentType;
import org.apache.nifi.reporting.UserAwareEventAccess;
import org.apache.nifi.services.FlowService;
import org.apache.nifi.util.MockBulletinRepository;
import org.apache.nifi.util.NiFiProperties;
import org.apache.nifi.validation.RuleViolation;
import org.apache.nifi.validation.RuleViolationsManager;
import org.apache.nifi.web.api.dto.AffectedComponentDTO;
import org.apache.nifi.web.api.dto.BacklogDTO;
import org.apache.nifi.web.api.dto.BulletinBoardDTO;
import org.apache.nifi.web.api.dto.BulletinQueryDTO;
import org.apache.nifi.web.api.dto.BundleDTO;
import org.apache.nifi.web.api.dto.ComponentStateDTO;
import org.apache.nifi.web.api.dto.ConnectorDTO;
import org.apache.nifi.web.api.dto.CounterDTO;
import org.apache.nifi.web.api.dto.CountersDTO;
import org.apache.nifi.web.api.dto.CountersSnapshotDTO;
import org.apache.nifi.web.api.dto.DtoFactory;
import org.apache.nifi.web.api.dto.EntityFactory;
import org.apache.nifi.web.api.dto.ParameterContextDTO;
import org.apache.nifi.web.api.dto.ParameterContextReferenceDTO;
import org.apache.nifi.web.api.dto.ParameterDTO;
import org.apache.nifi.web.api.dto.ProcessGroupDTO;
import org.apache.nifi.web.api.dto.RemoteProcessGroupDTO;
import org.apache.nifi.web.api.dto.RevisionDTO;
import org.apache.nifi.web.api.dto.VersionControlInformationDTO;
import org.apache.nifi.web.api.dto.VersionedFlowMigrationSourceDTO;
import org.apache.nifi.web.api.dto.action.HistoryDTO;
import org.apache.nifi.web.api.dto.action.HistoryQueryDTO;
import org.apache.nifi.web.api.dto.search.SearchResultsDTO;
import org.apache.nifi.web.api.dto.status.StatusHistoryDTO;
import org.apache.nifi.web.api.entity.ActionEntity;
import org.apache.nifi.web.api.entity.AffectedComponentEntity;
import org.apache.nifi.web.api.entity.AssetEntity;
import org.apache.nifi.web.api.entity.BacklogEntity;
import org.apache.nifi.web.api.entity.ClearBulletinsForGroupResultsEntity;
import org.apache.nifi.web.api.entity.ClearBulletinsResultEntity;
import org.apache.nifi.web.api.entity.ConnectorEntity;
import org.apache.nifi.web.api.entity.CopyRequestEntity;
import org.apache.nifi.web.api.entity.CopyResponseEntity;
import org.apache.nifi.web.api.entity.ParameterContextEntity;
import org.apache.nifi.web.api.entity.ParameterContextReferenceEntity;
import org.apache.nifi.web.api.entity.ParameterEntity;
import org.apache.nifi.web.api.entity.ProcessGroupEntity;
import org.apache.nifi.web.api.entity.SecretsEntity;
import org.apache.nifi.web.api.entity.StatusHistoryEntity;
import org.apache.nifi.web.api.entity.TenantEntity;
import org.apache.nifi.web.api.entity.TenantsEntity;
import org.apache.nifi.web.api.entity.VersionControlInformationEntity;
import org.apache.nifi.web.api.entity.VersionedFlowMigrationSourcesEntity;
import org.apache.nifi.web.controller.ControllerFacade;
import org.apache.nifi.web.dao.ComponentStateDAO;
import org.apache.nifi.web.dao.ConnectorDAO;
import org.apache.nifi.web.dao.ConnectorManagedComponentLookup;
import org.apache.nifi.web.dao.FlowRegistryDAO;
import org.apache.nifi.web.dao.ParameterContextDAO;
import org.apache.nifi.web.dao.ProcessGroupDAO;
import org.apache.nifi.web.dao.ProcessorDAO;
import org.apache.nifi.web.dao.RemoteProcessGroupDAO;
import org.apache.nifi.web.dao.UserDAO;
import org.apache.nifi.web.dao.UserGroupDAO;
import org.apache.nifi.web.revision.NaiveRevisionManager;
import org.apache.nifi.web.revision.RevisionClaim;
import org.apache.nifi.web.revision.RevisionManager;
import org.apache.nifi.web.revision.RevisionUpdate;
import org.apache.nifi.web.revision.StandardRevisionUpdate;
import org.apache.nifi.web.revision.UpdateRevisionTask;
import org.apache.nifi.web.security.token.NiFiAuthenticationToken;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.Answer;
import org.springframework.security.authentication.TestingAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

public class StandardNiFiServiceFacadeTest {

    private static final String USER_PREFIX = "user";
    private static final String USER_1 = String.format("%s-1", USER_PREFIX);
    private static final String USER_1_ID = UUID.nameUUIDFromBytes(USER_1.getBytes(StandardCharsets.UTF_8)).toString();
    private static final String USER_2 = String.format("%s-2", USER_PREFIX);
    private static final String USER_GROUP_1 = String.format("%s-group-1", USER_PREFIX);
    private static final String USER_GROUP_1_ID = UUID.nameUUIDFromBytes(USER_GROUP_1.getBytes(StandardCharsets.UTF_8)).toString();

    private static final Integer UNKNOWN_ACTION_ID = 0;

    private static final Integer ACTION_ID_1 = 1;
    private static final String PROCESSOR_ID_1 = "processor-1";

    private static final Integer ACTION_ID_2 = 2;
    private static final String PROCESSOR_ID_2 = "processor-2";

    private static final String GROUP_NAME_1 = "group-name-1";
    private static final String GROUP_NAME_2 = "group-name-2";
    private static final String PROCESSOR_NAME_1 = "Processor1";
    private static final String PROCESSOR_NAME_2 = "Processor2";
    private static final String BULLETIN_CATEGORY = "Log Message";
    private static final String BULLETIN_SEVERITY = "ERROR";
    private static final String BULLETIN_MESSAGE_1 = "Error1";
    private static final String BULLETIN_MESSAGE_2 = "Error2";
    private static final String PATH_TO_GROUP_1 = "Path1";
    private static final String PATH_TO_GROUP_2 = "Path2";
    private static final String RANDOM_GROUP_ID = "randomGroupId";

    private static final String ASSET_ID = "asset-1";
    private static final String ASSET_NAME = "asset-1.bin";
    private static final String ASSET_PARAMETER_CONTEXT_ID = "parameter-context-1";
    private static final String OTHER_PARAMETER_CONTEXT_ID = "parameter-context-2";
    private static final String REFERENCING_PARAMETER_NAME = "asset-parameter";

    private StandardNiFiServiceFacade serviceFacade;
    private Authorizer authorizer;
    private AuthorizableLookup authorizableLookup;
    private FlowController flowController;
    private ProcessGroupDAO processGroupDAO;
    private ConnectorManagedComponentLookup connectorManagedComponentLookup;
    private RuleViolationsManager ruleViolationsManager;

    @BeforeEach
    public void setUp() {
        // audit service
        final AuditService auditService = mock(AuditService.class);
        when(auditService.getAction(anyInt())).then(invocation -> {
            final Integer actionId = invocation.getArgument(0);

            FlowChangeAction action = null;
            if (ACTION_ID_1.equals(actionId)) {
                action = getAction(actionId, PROCESSOR_ID_1);
            } else if (ACTION_ID_2.equals(actionId)) {
                action = getAction(actionId, PROCESSOR_ID_2);
            }

            return action;
        });
        when(auditService.getActions(any(HistoryQuery.class))).then(invocation -> {
            final History history = new History();
            history.setActions(Arrays.asList(getAction(ACTION_ID_1, PROCESSOR_ID_1), getAction(ACTION_ID_2, PROCESSOR_ID_2)));
            return history;
        });

        // authorizable lookup
        authorizableLookup = mock(AuthorizableLookup.class);
        final Answer<ComponentAuthorizable> processorLookupAnswer = getProcessorInvocation -> {
            final String processorId = getProcessorInvocation.getArgument(0);

            // processor-2 is no longer part of the flow
            if (processorId.equals(PROCESSOR_ID_2)) {
                throw new ResourceNotFoundException("");
            }

            // component authorizable
            final ComponentAuthorizable componentAuthorizable = mock(ComponentAuthorizable.class);
            when(componentAuthorizable.getAuthorizable()).then(getAuthorizableInvocation -> {

                // authorizable
                return new Authorizable() {
                    @Override
                    public Authorizable getParentAuthorizable() {
                        return null;
                    }

                    @Override
                    public Resource getResource() {
                        return ResourceFactory.getComponentResource(ResourceType.Processor, processorId, processorId);
                    }
                };
            });

            return componentAuthorizable;
        };
        when(authorizableLookup.getProcessor(anyString())).then(processorLookupAnswer);

        // authorizer
        authorizer = mock(Authorizer.class);
        when(authorizer.authorize(any(AuthorizationRequest.class))).then(invocation -> {
            final AuthorizationRequest request = invocation.getArgument(0);

            AuthorizationResult result = AuthorizationResult.denied();
            if (request.getResource().getIdentifier().endsWith(PROCESSOR_ID_1)) {
                if (USER_1.equals(request.getIdentity())) {
                    result = AuthorizationResult.approved();
                }
            } else if (request.getResource().equals(ResourceFactory.getControllerResource())) {
                if (USER_2.equals(request.getIdentity())) {
                    result = AuthorizationResult.approved();
                }
            }

            return result;
        });

        // flow controller
        flowController = mock(FlowController.class);
        when(flowController.getResource()).thenCallRealMethod();
        when(flowController.getParentAuthorizable()).thenCallRealMethod();

        final UserAwareEventAccess eventAccess = mock(UserAwareEventAccess.class);
        when(flowController.getEventAccess()).thenReturn(eventAccess);
        when(eventAccess.getGroupStatus(anyString(), any(NiFiUser.class), anyInt())).thenReturn(mock(ProcessGroupStatus.class));

        // props
        final NiFiProperties properties = mock(NiFiProperties.class);
        when(properties.getFlowServiceWriteDelay()).thenReturn("0 sec");

        // flow service
        final FlowService flowService = mock(FlowService.class);
        doNothing().when(flowService).saveFlowChanges(any(TimeUnit.class), anyLong());

        // controller facade
        final ControllerFacade controllerFacade = new ControllerFacade();
        controllerFacade.setFlowController(flowController);
        controllerFacade.setProperties(properties);
        controllerFacade.setFlowService(flowService);

        processGroupDAO = mock(ProcessGroupDAO.class, Answers.RETURNS_DEEP_STUBS);
        ruleViolationsManager = mock(RuleViolationsManager.class);
        connectorManagedComponentLookup = mock(ConnectorManagedComponentLookup.class);

        final DtoFactory dtoFactory = new DtoFactory();
        dtoFactory.setAuthorizer(authorizer);
        dtoFactory.setEntityFactory(new EntityFactory());

        serviceFacade = new StandardNiFiServiceFacade();
        serviceFacade.setAuditService(auditService);
        serviceFacade.setAuthorizableLookup(authorizableLookup);
        serviceFacade.setAuthorizer(authorizer);
        serviceFacade.setEntityFactory(new EntityFactory());
        serviceFacade.setDtoFactory(dtoFactory);
        serviceFacade.setControllerFacade(controllerFacade);
        serviceFacade.setProcessGroupDAO(processGroupDAO);
        serviceFacade.setRevisionManager(new NaiveRevisionManager());
        serviceFacade.setRuleViolationsManager(ruleViolationsManager);
        serviceFacade.setConnectorManagedComponentLookup(connectorManagedComponentLookup);

    }

    @Test
    public void testGetComponentsAffectedByFlowUpdateForStatelessGroups() {
        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);
        final FlowManager flowManager = mock(FlowManager.class);
        final ExtensionManager extensionManager = mock(ExtensionManager.class);
        final ControllerServiceProvider controllerServiceProvider = mock(ControllerServiceProvider.class);
        when(flowController.getFlowManager()).thenReturn(flowManager);
        when(flowController.getExtensionManager()).thenReturn(extensionManager);
        when(flowController.getControllerServiceProvider()).thenReturn(controllerServiceProvider);

        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        final VersionedComponentFlowMapper flowMapper = mock(VersionedComponentFlowMapper.class);
        doReturn(flowMapper).when(serviceFacadeSpy).makeNiFiRegistryFlowMapper(extensionManager);

        final InstantiatedVersionedProcessGroup localRoot = new InstantiatedVersionedProcessGroup("local-root-instance", groupId);
        when(flowMapper.mapProcessGroup(any(ProcessGroup.class), any(ControllerServiceProvider.class), any(FlowManager.class), eq(true)))
                .thenReturn(localRoot);

        final VersionedProcessGroup proposedRoot = new VersionedProcessGroup();
        proposedRoot.setIdentifier("root");
        proposedRoot.setName("root");

        final VersionedProcessGroup newChild = new VersionedProcessGroup();
        newChild.setIdentifier("child");
        newChild.setName("child");
        newChild.setGroupIdentifier("root");
        newChild.setExecutionEngine(ExecutionEngine.STATELESS);
        proposedRoot.getProcessGroups().add(newChild);

        final RegisteredFlowSnapshot updatedSnapshot = new RegisteredFlowSnapshot();
        updatedSnapshot.setFlowContents(proposedRoot);

        final ComparableDataFlow localFlow = new StandardComparableDataFlow("Current Flow", localRoot);
        final ComparableDataFlow proposedFlow = new StandardComparableDataFlow("New Flow", proposedRoot);
        final FlowComparator flowComparator = new StandardFlowComparator(
                localFlow,
                proposedFlow,
                new StaticDifferenceDescriptor(),
                Function.identity(),
                VersionedComponent::getIdentifier,
                FlowComparatorVersionedStrategy.DEEP);

        final FlowComparison comparison = flowComparator.compare();
        final boolean hasExecEngineChange = comparison.getDifferences().stream()
                .anyMatch(difference -> difference.getDifferenceType() == DifferenceType.EXECUTION_ENGINE_CHANGED
                        && difference.getComponentA() == null
                        && difference.getComponentB() instanceof VersionedProcessGroup
                        && "child".equals(difference.getComponentB().getIdentifier()));
        assertTrue(hasExecEngineChange);

        final Set<AffectedComponentEntity> affectedByAddedGroup = serviceFacadeSpy.getComponentsAffectedByFlowUpdate(groupId, updatedSnapshot);
        assertNotNull(affectedByAddedGroup);
        assertTrue(affectedByAddedGroup.isEmpty());

        final InstantiatedVersionedProcessGroup localStatelessGroup = new InstantiatedVersionedProcessGroup(groupId, "parent");
        localStatelessGroup.setIdentifier("root");
        localStatelessGroup.setName("root");
        localStatelessGroup.setExecutionEngine(ExecutionEngine.STATELESS);
        localStatelessGroup.setStatelessFlowFileContentInMemoryHeapPercentage(10);
        when(flowMapper.mapProcessGroup(any(ProcessGroup.class), any(ControllerServiceProvider.class), any(FlowManager.class), eq(true)))
                .thenReturn(localStatelessGroup);

        final VersionedProcessGroup proposedStatelessGroup = new VersionedProcessGroup();
        proposedStatelessGroup.setIdentifier("root");
        proposedStatelessGroup.setName("root");
        proposedStatelessGroup.setExecutionEngine(ExecutionEngine.STATELESS);
        proposedStatelessGroup.setStatelessFlowFileContentInMemoryHeapPercentage(20);
        updatedSnapshot.setFlowContents(proposedStatelessGroup);

        when(processGroup.getIdentifier()).thenReturn(groupId);
        when(processGroup.getProcessGroupIdentifier()).thenReturn("parent");
        when(processGroup.resolveExecutionEngine()).thenReturn(ExecutionEngine.STATELESS);
        when(processGroup.getStatelessScheduledState()).thenReturn(StatelessGroupScheduledState.RUNNING);
        serviceFacadeSpy.setRevisionManager(new NaiveRevisionManager());
        serviceFacadeSpy.setDtoFactory(mock(DtoFactory.class));
        serviceFacadeSpy.setAuthorizableLookup(mock(AuthorizableLookup.class, Answers.RETURNS_DEEP_STUBS));

        final Set<AffectedComponentEntity> affectedByLimitChange = serviceFacadeSpy.getComponentsAffectedByFlowUpdate(groupId, updatedSnapshot);
        assertEquals(1, affectedByLimitChange.size());
        final AffectedComponentEntity affectedGroup = affectedByLimitChange.iterator().next();
        assertEquals(AffectedComponentDTO.COMPONENT_TYPE_STATELESS_GROUP, affectedGroup.getComponent().getReferenceType());
        assertEquals(StatelessGroupScheduledState.RUNNING.name(), affectedGroup.getComponent().getState());
    }

    @Test
    public void testGetFlowUpdateImpactExtractsRemovedConnectionMetadataAndAffectedProjection() {
        final String rootGroupId = "root-group-instance";
        final String removedGroupId = "removed-group-instance";

        final ProcessGroup rootGroup = mock(ProcessGroup.class);
        when(processGroupDAO.getProcessGroup(rootGroupId)).thenReturn(rootGroup);

        final ProcessGroup rootGroupMetadata = mock(ProcessGroup.class);
        when(rootGroupMetadata.getIdentifier()).thenReturn(rootGroupId);
        when(rootGroupMetadata.getName()).thenReturn("Root Group");

        final ProcessGroup removedGroup = mock(ProcessGroup.class);
        when(removedGroup.getIdentifier()).thenReturn(removedGroupId);
        when(removedGroup.getStatelessScheduledState()).thenReturn(StatelessGroupScheduledState.STOPPED);
        when(processGroupDAO.getProcessGroup(removedGroupId)).thenReturn(removedGroup);
        when(removedGroup.findAllProcessors()).thenReturn(List.of());
        when(removedGroup.findAllFunnels()).thenReturn(List.of());
        when(removedGroup.findAllInputPorts()).thenReturn(List.of());
        when(removedGroup.findAllOutputPorts()).thenReturn(List.of());
        when(removedGroup.findAllRemoteProcessGroups()).thenReturn(List.of());
        when(removedGroup.findAllControllerServices()).thenReturn(Set.of());

        final ProcessorNode removedSource = createLocalConnectableProcessor(
                "removed-source-instance", "removed-source-versioned", ConnectableType.PROCESSOR, rootGroupMetadata);
        final Port removedDestination = createLocalConnectablePort(
                "removed-destination-instance", "removed-destination-versioned", ConnectableType.OUTPUT_PORT, rootGroupMetadata);
        final Port changedSource = createLocalConnectablePort(
                "changed-source-instance", "changed-source-versioned", ConnectableType.INPUT_PORT, rootGroupMetadata);
        final ProcessorNode changedDestination = createLocalConnectableProcessor(
                "changed-destination-instance", "changed-destination-versioned", ConnectableType.PROCESSOR, rootGroupMetadata);

        when(rootGroup.findAllProcessors()).thenReturn(List.of(removedSource, changedDestination));
        when(rootGroup.findAllFunnels()).thenReturn(List.of());
        when(rootGroup.findAllInputPorts()).thenReturn(List.of(changedSource));
        when(rootGroup.findAllOutputPorts()).thenReturn(List.of(removedDestination));
        when(rootGroup.findAllRemoteProcessGroups()).thenReturn(List.of());

        stubLocalConnectableAuthorizable(removedSource.getIdentifier());
        stubLocalConnectableAuthorizable(removedDestination.getIdentifier());
        stubLocalConnectableAuthorizable(changedSource.getIdentifier());
        stubLocalConnectableAuthorizable(changedDestination.getIdentifier());
        stubConnectionAuthorizable("removed-connection-instance");
        stubConnectionAuthorizable("changed-connection-instance");
        stubProcessGroupAuthorizable(removedGroupId, removedGroup);
        stubInputPortAuthorizable("removed-endpoint-instance");

        final FlowComparison comparison = mock(FlowComparison.class);
        when(comparison.getDifferences()).thenReturn(Set.of(
                new StandardFlowDifference(DifferenceType.COMPONENT_REMOVED, createRemovedConnection(), null, null, null, "Removed connection"),
                new StandardFlowDifference(DifferenceType.SOURCE_CHANGED, createSourceChangedConnection(), createReplacementConnection(), null, null, "Source changed connection"),
                new StandardFlowDifference(DifferenceType.COMPONENT_REMOVED, createRemovedGroup(removedGroupId), null, null, null, "Removed group"),
                new StandardFlowDifference(DifferenceType.COMPONENT_REMOVED, createRemovedEndpoint(removedGroupId), null, null, null, "Removed endpoint")
        ));

        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        doReturn(comparison).when(serviceFacadeSpy).compareFlowUpdate(eq(rootGroup), any(RegisteredFlowSnapshot.class));

        final RegisteredFlowSnapshot updatedSnapshot = new RegisteredFlowSnapshot();
        final FlowUpdateImpact impact = serviceFacadeSpy.getFlowUpdateImpact(rootGroupId, updatedSnapshot);

        assertNotNull(impact);
        assertEquals(Set.of(removedGroupId), impact.getRemovedProcessGroupIds());
        assertEquals(Set.of("removed-endpoint-instance"), impact.getRemovedEndpointIds());

        final Map<String, RemovedConnectionDescriptor> removedConnectionByInstanceId = impact.getRemovedConnections().stream()
                .collect(Collectors.toMap(RemovedConnectionDescriptor::getConnectionInstanceId, Function.identity()));
        assertEquals(Set.of("removed-connection-instance", "changed-connection-instance"), removedConnectionByInstanceId.keySet());

        final RemovedConnectionDescriptor pureRemoval = removedConnectionByInstanceId.get("removed-connection-instance");
        assertEquals(RemovalReason.COMPONENT_REMOVED, pureRemoval.getRemovalReason());
        assertEquals("removed-connection-versioned", pureRemoval.getConnectionVersionedId());
        assertEquals("root-group-instance", pureRemoval.getContainingProcessGroupId());
        assertEquals("removed-source-instance", pureRemoval.getSourceInstanceId());
        assertEquals("removed-source-versioned", pureRemoval.getSourceVersionedId());
        assertEquals("removed-source-group-instance", pureRemoval.getSourceProcessGroupId());
        assertEquals(ConnectableType.PROCESSOR, pureRemoval.getSourceType());
        assertEquals("removed-destination-instance", pureRemoval.getDestinationInstanceId());
        assertEquals("removed-destination-versioned", pureRemoval.getDestinationVersionedId());
        assertEquals("removed-destination-group-instance", pureRemoval.getDestinationProcessGroupId());
        assertEquals(ConnectableType.OUTPUT_PORT, pureRemoval.getDestinationType());

        final RemovedConnectionDescriptor sourceChanged = removedConnectionByInstanceId.get("changed-connection-instance");
        assertEquals(RemovalReason.SOURCE_CHANGED, sourceChanged.getRemovalReason());
        assertEquals("changed-source-instance", sourceChanged.getSourceInstanceId());
        assertEquals("changed-destination-instance", sourceChanged.getDestinationInstanceId());

        final Set<String> affectedIdsFromImpact = impact.getAffectedComponents().stream()
                .map(AffectedComponentEntity::getId)
                .collect(Collectors.toCollection(LinkedHashSet::new));
        assertEquals(Set.of(
                "removed-source-instance",
                "removed-destination-instance",
                "removed-connection-instance",
                "removed-endpoint-instance",
                "removed-group-instance",
                "changed-source-instance",
                "changed-destination-instance",
                "changed-connection-instance"), affectedIdsFromImpact);
    }

    @Test
    public void testGetFlowUpdateImpactUsesInstanceIdentifiersForRemovedRuntimeIdentities() {
        final String rootGroupId = "root-group-instance";
        final ProcessGroup rootGroup = mock(ProcessGroup.class);
        when(processGroupDAO.getProcessGroup(rootGroupId)).thenReturn(rootGroup);
        when(rootGroup.findAllProcessors()).thenReturn(List.of());
        when(rootGroup.findAllFunnels()).thenReturn(List.of());
        when(rootGroup.findAllInputPorts()).thenReturn(List.of());
        when(rootGroup.findAllOutputPorts()).thenReturn(List.of());
        when(rootGroup.findAllRemoteProcessGroups()).thenReturn(List.of());

        final InstantiatedVersionedProcessGroup removedGroup = createRemovedGroup("runtime-group-id");
        removedGroup.setIdentifier("versioned-group-id");

        final InstantiatedVersionedPort removedEndpoint = createRemovedEndpoint("runtime-group-id");
        removedEndpoint.setIdentifier("versioned-endpoint-id");

        stubProcessGroupAuthorizable("runtime-group-id", mock(ProcessGroup.class));
        stubInputPortAuthorizable("removed-endpoint-instance");

        final FlowComparison comparison = mock(FlowComparison.class);
        when(comparison.getDifferences()).thenReturn(Set.of(
                new StandardFlowDifference(DifferenceType.COMPONENT_REMOVED, removedGroup, null, null, null, "Removed group"),
                new StandardFlowDifference(DifferenceType.COMPONENT_REMOVED, removedEndpoint, null, null, null, "Removed endpoint")
        ));

        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        doReturn(comparison).when(serviceFacadeSpy).compareFlowUpdate(eq(rootGroup), any(RegisteredFlowSnapshot.class));

        final FlowUpdateImpact impact = serviceFacadeSpy.getFlowUpdateImpact(rootGroupId, new RegisteredFlowSnapshot());

        assertEquals(Set.of("runtime-group-id"), impact.getRemovedProcessGroupIds());
        assertEquals(Set.of("removed-endpoint-instance"), impact.getRemovedEndpointIds());
        assertFalse(impact.getRemovedProcessGroupIds().contains("versioned-group-id"));
        assertFalse(impact.getRemovedEndpointIds().contains("versioned-endpoint-id"));
    }

    private FlowChangeAction getAction(final Integer actionId, final String processorId) {
        final FlowChangeAction action = new FlowChangeAction();
        action.setId(actionId);
        action.setSourceId(processorId);
        action.setSourceType(Component.Processor);
        action.setOperation(Operation.Add);
        return action;
    }

    private ProcessorNode createLocalConnectableProcessor(final String instanceId, final String versionedId,
                                                          final ConnectableType connectableType, final ProcessGroup processGroup) {
        final ProcessorNode connectable = mock(ProcessorNode.class);
        stubLocalConnectable(connectable, instanceId, versionedId, connectableType, processGroup);
        return connectable;
    }

    private Port createLocalConnectablePort(final String instanceId, final String versionedId,
                                                                        final ConnectableType connectableType, final ProcessGroup processGroup) {
        final Port connectable = mock(Port.class);
        stubLocalConnectable(connectable, instanceId, versionedId, connectableType, processGroup);
        return connectable;
    }

    private void stubLocalConnectable(final Connectable connectable, final String instanceId, final String versionedId,
                                      final ConnectableType connectableType, final ProcessGroup processGroup) {
        final String processGroupId = processGroup.getIdentifier();
        when(connectable.getIdentifier()).thenReturn(instanceId);
        when(connectable.getVersionedComponentId()).thenReturn(Optional.of(versionedId));
        when(connectable.getConnectableType()).thenReturn(connectableType);
        when(connectable.getProcessGroup()).thenReturn(processGroup);
        when(connectable.getProcessGroupIdentifier()).thenReturn(processGroupId);
        when(connectable.getScheduledState()).thenReturn(ScheduledState.RUNNING);
        when(connectable.getName()).thenReturn(instanceId);
    }

    private void stubLocalConnectableAuthorizable(final String componentId) {
        final Authorizable authorizable = mock(Authorizable.class);
        when(authorizable.isAuthorized(any(Authorizer.class), any(RequestAction.class), any())).thenReturn(true);
        when(authorizableLookup.getLocalConnectable(componentId)).thenReturn(authorizable);
    }

    private void stubInputPortAuthorizable(final String componentId) {
        final Authorizable authorizable = mock(Authorizable.class);
        when(authorizable.isAuthorized(any(Authorizer.class), any(RequestAction.class), any())).thenReturn(true);
        when(authorizableLookup.getInputPort(componentId)).thenReturn(authorizable);
    }

    private void stubConnectionAuthorizable(final String connectionId) {
        final ConnectionAuthorizable connectionAuthorizable = mock(ConnectionAuthorizable.class);
        final Authorizable authorizable = mock(Authorizable.class);
        when(authorizable.isAuthorized(any(Authorizer.class), any(RequestAction.class), any())).thenReturn(true);
        when(connectionAuthorizable.getAuthorizable()).thenReturn(authorizable);
        when(authorizableLookup.getConnection(connectionId)).thenReturn(connectionAuthorizable);
    }

    private void stubProcessGroupAuthorizable(final String groupId, final ProcessGroup processGroup) {
        final ProcessGroupAuthorizable processGroupAuthorizable = mock(ProcessGroupAuthorizable.class);
        final Authorizable authorizable = mock(Authorizable.class);
        when(authorizable.isAuthorized(any(Authorizer.class), any(RequestAction.class), any())).thenReturn(true);
        when(processGroupAuthorizable.getAuthorizable()).thenReturn(authorizable);
        when(processGroupAuthorizable.getProcessGroup()).thenReturn(processGroup);
        when(authorizableLookup.getProcessGroup(groupId)).thenReturn(processGroupAuthorizable);
    }

    private InstantiatedVersionedConnection createRemovedConnection() {
        final InstantiatedVersionedConnection connection = new InstantiatedVersionedConnection("removed-connection-instance", "root-group-instance");
        connection.setIdentifier("removed-connection-versioned");
        connection.setSource(createConnectableComponent("removed-source-instance", "removed-source-versioned",
                "removed-source-group-instance", "removed-source-group-versioned", ConnectableType.PROCESSOR));
        connection.setDestination(createConnectableComponent("removed-destination-instance", "removed-destination-versioned",
                "removed-destination-group-instance", "removed-destination-group-versioned", ConnectableType.OUTPUT_PORT));
        return connection;
    }

    private InstantiatedVersionedConnection createSourceChangedConnection() {
        final InstantiatedVersionedConnection connection = new InstantiatedVersionedConnection("changed-connection-instance", "root-group-instance");
        connection.setIdentifier("changed-connection-versioned");
        connection.setSource(createConnectableComponent("changed-source-instance", "changed-source-versioned",
                "changed-source-group-instance", "changed-source-group-versioned", ConnectableType.INPUT_PORT));
        connection.setDestination(createConnectableComponent("changed-destination-instance", "changed-destination-versioned",
                "changed-destination-group-instance", "changed-destination-group-versioned", ConnectableType.PROCESSOR));
        return connection;
    }

    private VersionedConnection createReplacementConnection() {
        final VersionedConnection connection = new VersionedConnection();
        connection.setIdentifier("replacement-connection-versioned");
        connection.setSource(createConnectableComponent("replacement-source-instance", "replacement-source-versioned",
                "replacement-source-group-instance", "replacement-source-group-versioned", ConnectableType.PROCESSOR));
        connection.setDestination(createConnectableComponent("changed-destination-instance", "changed-destination-versioned",
                "changed-destination-group-instance", "changed-destination-group-versioned", ConnectableType.PROCESSOR));
        return connection;
    }

    private InstantiatedVersionedProcessGroup createRemovedGroup(final String instanceId) {
        final InstantiatedVersionedProcessGroup group = new InstantiatedVersionedProcessGroup(instanceId, "root-group-instance");
        group.setIdentifier("removed-group-versioned");
        group.setComponentType(org.apache.nifi.flow.ComponentType.PROCESS_GROUP);
        return group;
    }

    private InstantiatedVersionedPort createRemovedEndpoint(final String parentGroupId) {
        final InstantiatedVersionedPort port = new InstantiatedVersionedPort("removed-endpoint-instance", parentGroupId);
        port.setIdentifier("removed-endpoint-versioned");
        port.setGroupIdentifier("removed-endpoint-group-versioned");
        port.setComponentType(org.apache.nifi.flow.ComponentType.INPUT_PORT);
        return port;
    }

    private ConnectableComponent createConnectableComponent(final String instanceId, final String versionedId,
                                                            final String instanceGroupId, final String versionedGroupId,
                                                            final ConnectableType connectableType) {
        final InstantiatedConnectableComponent component = new InstantiatedConnectableComponent(instanceId, instanceGroupId);
        component.setId(versionedId);
        component.setGroupId(versionedGroupId);
        component.setType(ConnectableComponentType.valueOf(connectableType.name()));
        return component;
    }

    @Test
    public void testGetUnknownAction() {
        assertThrows(ResourceNotFoundException.class, () -> serviceFacade.getAction(UNKNOWN_ACTION_ID));
    }

    @Test
    public void testGetActionApprovedThroughAction() {
        // set the user
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_1).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        // get the action
        final ActionEntity entity = serviceFacade.getAction(ACTION_ID_1);

        // verify
        assertEquals(ACTION_ID_1, entity.getId());
        assertTrue(entity.getCanRead());

        // resource exists and is approved, no need to check the controller
        verify(authorizer, times(1)).authorize(argThat(o -> o.getResource().getIdentifier().endsWith(PROCESSOR_ID_1)));
        verify(authorizer, times(0)).authorize(argThat(o -> o.getResource().equals(ResourceFactory.getControllerResource())));
    }

    @Test
    public void testGetActionDeniedDespiteControllerAccess() {
        // set the user
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_2).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        assertThrows(AccessDeniedException.class, () -> serviceFacade.getAction(ACTION_ID_1));
        // resource exists, but should trigger access denied and will not check the controller
        verify(authorizer, times(1)).authorize(argThat(o -> o.getResource().getIdentifier().endsWith(PROCESSOR_ID_1)));
        verify(authorizer, times(0)).authorize(argThat(o -> o.getResource().equals(ResourceFactory.getControllerResource())));
    }

    @Test
    public void testGetStatusHistory() {
        // given
        final Date generated = new Date();
        final StatusHistoryDTO dto = new StatusHistoryDTO();
        dto.setGenerated(generated);
        final ControllerFacade controllerFacade = mock(ControllerFacade.class);
        when(controllerFacade.getNodeStatusHistory()).thenReturn(dto);
        serviceFacade.setControllerFacade(controllerFacade);

        // when
        final StatusHistoryEntity result = serviceFacade.getNodeStatusHistory();

        // then
        verify(controllerFacade).getNodeStatusHistory();
        assertNotNull(result);
        assertEquals(generated, result.getStatusHistory().getGenerated());
    }

    @Test
    public void testGetActionApprovedThroughController() {
        // set the user
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_2).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        // get the action
        final ActionEntity entity = serviceFacade.getAction(ACTION_ID_2);

        // verify
        assertEquals(ACTION_ID_2, entity.getId());
        assertTrue(entity.getCanRead());

        // component does not exists, so only checks against the controller
        verify(authorizer, times(0)).authorize(argThat(o -> o.getResource().getIdentifier().endsWith(PROCESSOR_ID_2)));
        verify(authorizer, times(1)).authorize(argThat(o -> o.getResource().equals(ResourceFactory.getControllerResource())));
    }

    @Test
    public void testGetActionsForUser1() {
        // set the user
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_1).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        final HistoryDTO dto = serviceFacade.getActions(new HistoryQueryDTO());

        // verify user 1 only has access to actions for processor 1
        dto.getActions().forEach(action -> {
            if (PROCESSOR_ID_1.equals(action.getSourceId())) {
                assertTrue(action.getCanRead());
            } else if (PROCESSOR_ID_2.equals(action.getSourceId())) {
                assertFalse(action.getCanRead());
                assertNull(action.getAction());
            }
        });
    }

    @Test
    public void testGetActionsForUser2() {
        // set the user
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_2).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        final HistoryDTO dto = serviceFacade.getActions(new HistoryQueryDTO());

        // verify user 2 only has access to actions for processor 2
        dto.getActions().forEach(action -> {
            if (PROCESSOR_ID_1.equals(action.getSourceId())) {
                assertFalse(action.getCanRead());
                assertNull(action.getAction());
            } else if (PROCESSOR_ID_2.equals(action.getSourceId())) {
                assertTrue(action.getCanRead());
            }
        });
    }

    @Test
    public void testCopyComponents() {
        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);

        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);

        final FlowManager flowManager = mock(FlowManager.class);
        final ExtensionManager extensionManager = mock(ExtensionManager.class);
        when(flowController.getFlowManager()).thenReturn(flowManager);
        when(flowController.getExtensionManager()).thenReturn(extensionManager);

        final ControllerServiceProvider controllerServiceProvider = mock(ControllerServiceProvider.class);
        when(flowController.getControllerServiceProvider()).thenReturn(controllerServiceProvider);

        final VersionControlInformation versionControlInformation = mock(VersionControlInformation.class);
        when(processGroup.getVersionControlInformation()).thenReturn(versionControlInformation);

        // use spy to mock the make() method for generating a new flow mapper to make this testable
        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        final VersionedComponentFlowMapper flowMapper = mock(VersionedComponentFlowMapper.class);
        doReturn(flowMapper).when(serviceFacadeSpy).makeNiFiRegistryFlowMapper(eq(extensionManager), any(FlowMappingOptions.class));

        final InstantiatedVersionedProcessGroup nonVersionedProcessGroup = mock(InstantiatedVersionedProcessGroup.class);
        when(flowMapper.mapProcessGroup(processGroup, controllerServiceProvider, flowManager, true)).thenReturn(nonVersionedProcessGroup);

        final String controllerServiceId = "controllerServiceId";
        final String processorOneId = "processorOneId";
        final String processorTwoId = "processorTwoId";
        final VersionedProcessor one = mock(VersionedProcessor.class);
        when(one.getInstanceIdentifier()).thenReturn(processorOneId);
        final VersionedProcessor two = mock(VersionedProcessor.class);
        when(two.getInstanceIdentifier()).thenReturn(processorTwoId);
        when(two.getProperties()).thenReturn(Map.of("CS Property", controllerServiceId));

        final Set<VersionedProcessor> versionedProcessors = Set.of(one, two);
        when(nonVersionedProcessGroup.getProcessors()).thenReturn(versionedProcessors);

        final ExternalControllerServiceReference externalControllerServiceReference = mock(ExternalControllerServiceReference.class);
        final Map<String, ExternalControllerServiceReference> externalControllerServiceReferences = new LinkedHashMap<>();
        externalControllerServiceReferences.put(controllerServiceId, externalControllerServiceReference);
        when(nonVersionedProcessGroup.getExternalControllerServiceReferences()).thenReturn(externalControllerServiceReferences);

        final CopyRequestEntity copyRequestEntity = new CopyRequestEntity();
        copyRequestEntity.setProcessors(Set.of(processorOneId));
        CopyResponseEntity copyResponseEntity = serviceFacadeSpy.copyComponents(groupId, copyRequestEntity);

        assertNotNull(copyResponseEntity);
        assertEquals(1, copyResponseEntity.getProcessors().size());
        assertEquals(processorOneId, copyResponseEntity.getProcessors().iterator().next().getInstanceIdentifier());
        assertTrue(copyResponseEntity.getExternalControllerServiceReferences().isEmpty());
        assertTrue(copyResponseEntity.getParameterContexts().isEmpty());
        assertTrue(copyResponseEntity.getParameterProviders().isEmpty());

        final CopyRequestEntity copyRequestEntityTwo = new CopyRequestEntity();
        copyRequestEntityTwo.setProcessors(Set.of(processorTwoId));
        copyResponseEntity = serviceFacadeSpy.copyComponents(groupId, copyRequestEntityTwo);

        assertNotNull(copyResponseEntity);
        assertEquals(1, copyResponseEntity.getProcessors().size());
        assertEquals(processorTwoId, copyResponseEntity.getProcessors().iterator().next().getInstanceIdentifier());
        assertEquals(1, copyResponseEntity.getExternalControllerServiceReferences().size());
        assertTrue(copyResponseEntity.getParameterContexts().isEmpty());
        assertTrue(copyResponseEntity.getParameterProviders().isEmpty());
    }

    @Test
    public void testPasteComponents() {
        // set the user
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_1).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        final String groupId = "groupId";
        final String seed = "seed";

        final String sensitiveValue = "sensitiveValue";
        final String sensitiveProperty = "sensitiveProperty";

        final FlowManager flowManager = mock(FlowManager.class);
        when(flowController.getFlowManager()).thenReturn(flowManager);

        final RevisionManager revisionManager = new NaiveRevisionManager();
        serviceFacade.setRevisionManager(revisionManager);

        final VersionedPropertyDescriptor versionedPropertyDescriptor = new VersionedPropertyDescriptor();
        versionedPropertyDescriptor.setName(sensitiveProperty);
        versionedPropertyDescriptor.setSensitive(true);

        final Map<String, VersionedPropertyDescriptor> propertyDescriptors = new HashMap<>();
        propertyDescriptors.put(sensitiveProperty, versionedPropertyDescriptor);

        final Map<String, String> properties = new HashMap<>();
        properties.put(sensitiveProperty, null);

        final String instanceId = "67890";
        final VersionedProcessor versionedProcessor = new VersionedProcessor();
        versionedProcessor.setIdentifier("12345");
        versionedProcessor.setInstanceIdentifier(instanceId);
        versionedProcessor.setPropertyDescriptors(propertyDescriptors);
        versionedProcessor.setProperties(properties);

        final PropertyDescriptor propertyDescriptor = mock(PropertyDescriptor.class);
        when(propertyDescriptor.getName()).thenReturn(sensitiveProperty);
        when(propertyDescriptor.isSensitive()).thenReturn(true);

        final Map<PropertyDescriptor, PropertyConfiguration> copiedInstanceProperties = new HashMap<>();
        copiedInstanceProperties.put(propertyDescriptor, null);

        final ProcessorNode copiedInstance = mock(ProcessorNode.class);
        when(copiedInstance.getProperties()).thenReturn(copiedInstanceProperties);
        when(copiedInstance.getRawPropertyValue(propertyDescriptor)).thenReturn(sensitiveValue);
        when(flowManager.getProcessorNode(eq(instanceId))).thenReturn(copiedInstance);

        final VersionedComponentAdditions additions = new VersionedComponentAdditions.Builder()
                .setProcessors(Set.of(versionedProcessor))
                .build();

        when(processGroupDAO.addVersionedComponents(groupId, additions, seed)).thenReturn(new ComponentAdditions.Builder().build());

        final ArgumentCaptor<VersionedComponentAdditions> additionsCaptor = ArgumentCaptor.forClass(VersionedComponentAdditions.class);

        serviceFacade.pasteComponents(new Revision(0L, "", groupId), groupId, additions, seed);

        verify(processGroupDAO).addVersionedComponents(eq(groupId), additionsCaptor.capture(), eq(seed));
        final VersionedComponentAdditions capturedAdditions = additionsCaptor.getValue();

        // verify the sensitive value was mapped to the local instance
        assertEquals(sensitiveValue, capturedAdditions.getProcessors().iterator().next().getProperties().get(propertyDescriptor.getName()));
    }

    @Test
    public void testGetCurrentFlowSnapshotByGroupId() {
        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);

        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);

        final FlowManager flowManager = mock(FlowManager.class);
        final ExtensionManager extensionManager = mock(ExtensionManager.class);
        when(flowController.getFlowManager()).thenReturn(flowManager);
        when(flowController.getExtensionManager()).thenReturn(extensionManager);

        final ControllerServiceProvider controllerServiceProvider = mock(ControllerServiceProvider.class);
        when(flowController.getControllerServiceProvider()).thenReturn(controllerServiceProvider);

        final VersionControlInformation versionControlInformation = mock(VersionControlInformation.class);
        when(processGroup.getVersionControlInformation()).thenReturn(versionControlInformation);

        // use spy to mock the make() method for generating a new flow mapper to make this testable
        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        final VersionedComponentFlowMapper flowMapper = mock(VersionedComponentFlowMapper.class);
        when(serviceFacadeSpy.makeNiFiRegistryFlowMapper(extensionManager)).thenReturn(flowMapper);

        final InstantiatedVersionedProcessGroup nonVersionedProcessGroup = mock(InstantiatedVersionedProcessGroup.class);
        when(flowMapper.mapNonVersionedProcessGroup(processGroup, controllerServiceProvider)).thenReturn(nonVersionedProcessGroup);

        final Map<String, ParameterProviderReference> parameterProviderReferences = new HashMap<>();
        final String parameterName = "foo";
        final VersionedParameterContext versionedParameterContext = mock(VersionedParameterContext.class);
        when(versionedParameterContext.getName()).thenReturn(parameterName);
        final Map<String, VersionedParameterContext> parameterContexts = new LinkedHashMap<>();
        parameterContexts.put(parameterName, versionedParameterContext);
        when(flowMapper.mapParameterContexts(processGroup, true, parameterProviderReferences)).thenReturn(parameterContexts);

        final ExternalControllerServiceReference externalControllerServiceReference = mock(ExternalControllerServiceReference.class);
        final Map<String, ExternalControllerServiceReference> externalControllerServiceReferences = new LinkedHashMap<>();
        externalControllerServiceReferences.put("test", externalControllerServiceReference);
        when(nonVersionedProcessGroup.getExternalControllerServiceReferences()).thenReturn(externalControllerServiceReferences);

        final RegisteredFlowSnapshot versionedFlowSnapshot = serviceFacadeSpy.getCurrentFlowSnapshotByGroupId(groupId);

        assertEquals(nonVersionedProcessGroup, versionedFlowSnapshot.getFlowContents());
        assertEquals(1, versionedFlowSnapshot.getParameterContexts().size());
        assertEquals(versionedParameterContext, versionedFlowSnapshot.getParameterContexts().get(parameterName));
        assertEquals(externalControllerServiceReferences, versionedFlowSnapshot.getExternalControllerServices());
        assertEquals(FlowRegistryUtil.FLOW_ENCODING_VERSION, versionedFlowSnapshot.getFlowEncodingVersion());
        assertNull(versionedFlowSnapshot.getFlow());
        assertNull(versionedFlowSnapshot.getBucket());
        assertNull(versionedFlowSnapshot.getSnapshotMetadata());
    }

    @Test
    public void testGetConnectorCurrentFlowSnapshot() {
        final String connectorId = UUID.randomUUID().toString();
        final String groupId = UUID.randomUUID().toString();
        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedGroup = mock(ProcessGroup.class);
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedGroup);
        when(managedGroup.findProcessGroup(groupId)).thenReturn(processGroup);
        when(processGroup.getIdentifier()).thenReturn(groupId);

        final ExtensionManager extensionManager = mock(ExtensionManager.class);
        when(flowController.getExtensionManager()).thenReturn(extensionManager);
        final ControllerServiceProvider controllerServiceProvider = mock(ControllerServiceProvider.class);
        when(flowController.getControllerServiceProvider()).thenReturn(controllerServiceProvider);

        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        final VersionedComponentFlowMapper flowMapper = mock(VersionedComponentFlowMapper.class);
        when(serviceFacadeSpy.makeNiFiRegistryFlowMapper(extensionManager)).thenReturn(flowMapper);
        final InstantiatedVersionedProcessGroup nonVersionedProcessGroup = mock(InstantiatedVersionedProcessGroup.class);
        when(flowMapper.mapNonVersionedProcessGroup(processGroup, controllerServiceProvider)).thenReturn(nonVersionedProcessGroup);

        final RegisteredFlowSnapshot flowSnapshot =
                serviceFacadeSpy.getConnectorCurrentFlowSnapshot(connectorId, groupId, false, false);

        assertEquals(nonVersionedProcessGroup, flowSnapshot.getFlowContents());
        verify(connectorDAO).getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY);
        verify(processGroupDAO, never()).getProcessGroup(anyString());
    }

    @Test
    public void testGetConnectorCurrentFlowSnapshotRejectsProcessGroupOutsideConnector() {
        final String connectorId = UUID.randomUUID().toString();
        final String groupId = UUID.randomUUID().toString();
        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedGroup = mock(ProcessGroup.class);
        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedGroup);

        assertThrows(ResourceNotFoundException.class,
                () -> serviceFacade.getConnectorCurrentFlowSnapshot(connectorId, groupId, false, false));
        verify(processGroupDAO, never()).getProcessGroup(anyString());
    }

    @Test
    public void testGetConnectorCurrentFlowSnapshotValidatesComponentState() {
        final String connectorId = UUID.randomUUID().toString();
        final String groupId = UUID.randomUUID().toString();
        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedGroup = mock(ProcessGroup.class);
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedGroup);
        when(managedGroup.findProcessGroup(groupId)).thenReturn(processGroup);

        final ProcessorNode processor = mock(ProcessorNode.class);
        when(processor.getPhysicalScheduledState()).thenReturn(ScheduledState.RUNNING, ScheduledState.STOPPED);
        when(processGroup.findAllProcessors()).thenReturn(List.of(processor));

        assertThrows(IllegalStateException.class,
                () -> serviceFacade.getConnectorCurrentFlowSnapshot(connectorId, groupId, false, true));

        final ControllerServiceNode controllerService = mock(ControllerServiceNode.class);
        when(controllerService.getState()).thenReturn(ControllerServiceState.ENABLED);
        when(processGroup.findAllControllerServices()).thenReturn(Set.of(controllerService));

        assertThrows(IllegalStateException.class,
                () -> serviceFacade.getConnectorCurrentFlowSnapshot(connectorId, groupId, false, true));
    }

    @Test
    public void testGetCurrentFlowSnapshotMapsAssetReferencesOnlyWhenRequested() {
        // Asset references are NiFi-internal identifiers that are meaningful only on this instance, so the general
        // export path must leave them out while the Connector migration source-capture path must include them.
        assertTrue(captureComponentStateSnapshotMappingOptions(true).isMapAssetReferences());
        assertFalse(captureComponentStateSnapshotMappingOptions(false).isMapAssetReferences());
    }

    private FlowMappingOptions captureComponentStateSnapshotMappingOptions(final boolean mapAssetReferences) {
        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);

        final ExtensionManager extensionManager = mock(ExtensionManager.class);
        when(flowController.getExtensionManager()).thenReturn(extensionManager);

        final ClusterTopologyProvider clusterTopologyProvider = mock(ClusterTopologyProvider.class);
        serviceFacade.setClusterTopologyProvider(clusterTopologyProvider);
        serviceFacade.setStateManagerProvider(mock(StateManagerProvider.class));

        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        final VersionedComponentFlowMapper flowMapper = mock(VersionedComponentFlowMapper.class);
        final ArgumentCaptor<FlowMappingOptions> optionsCaptor = ArgumentCaptor.forClass(FlowMappingOptions.class);
        doReturn(flowMapper).when(serviceFacadeSpy).makeNiFiRegistryFlowMapper(eq(extensionManager), optionsCaptor.capture());

        final InstantiatedVersionedProcessGroup nonVersionedProcessGroup = mock(InstantiatedVersionedProcessGroup.class);
        when(flowMapper.mapNonVersionedProcessGroup(eq(processGroup), any())).thenReturn(nonVersionedProcessGroup);

        serviceFacadeSpy.getCurrentFlowSnapshotByGroupId(groupId, false, true, mapAssetReferences);

        return optionsCaptor.getValue();
    }

    @Test
    public void testGetCurrentFlowSnapshotByGroupIdWithReferencedControllerServices() {
        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        final ProcessGroup parentProcessGroup = mock(ProcessGroup.class);

        final Set<ControllerServiceNode> parentControllerServices = new HashSet<>();
        final ControllerServiceNode parentControllerService1 = mock(ControllerServiceNode.class);
        final ControllerServiceNode parentControllerService2 = mock(ControllerServiceNode.class);
        parentControllerServices.add(parentControllerService1);
        parentControllerServices.add(parentControllerService2);

        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);
        when(processGroup.getParent()).thenReturn(parentProcessGroup);
        when(parentProcessGroup.getControllerServices(anyBoolean())).thenReturn(parentControllerServices);

        final FlowManager flowManager = mock(FlowManager.class);
        final ExtensionManager extensionManager = mock(ExtensionManager.class);
        when(flowController.getFlowManager()).thenReturn(flowManager);
        when(flowController.getExtensionManager()).thenReturn(extensionManager);

        final ControllerServiceProvider controllerServiceProvider = mock(ControllerServiceProvider.class);
        when(flowController.getControllerServiceProvider()).thenReturn(controllerServiceProvider);

        final VersionControlInformation versionControlInformation = mock(VersionControlInformation.class);
        when(processGroup.getVersionControlInformation()).thenReturn(versionControlInformation);

        // use spy to mock the make() method for generating a new flow mapper to make this testable
        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        final VersionedComponentFlowMapper flowMapper = mock(VersionedComponentFlowMapper.class);
        when(serviceFacadeSpy.makeNiFiRegistryFlowMapper(extensionManager)).thenReturn(flowMapper);

        final InstantiatedVersionedProcessGroup nonVersionedProcessGroup = spy(new InstantiatedVersionedProcessGroup(UUID.randomUUID().toString(), UUID.randomUUID().toString()));
        when(flowMapper.mapNonVersionedProcessGroup(processGroup, controllerServiceProvider)).thenReturn(nonVersionedProcessGroup);

        final VersionedControllerService versionedControllerService1 = mock(VersionedControllerService.class);
        final VersionedControllerService versionedControllerService2 = mock(VersionedControllerService.class);

        when(versionedControllerService1.getIdentifier()).thenReturn("test");
        when(versionedControllerService2.getIdentifier()).thenReturn("test2");

        when(flowMapper.mapControllerService(same(parentControllerService1), same(controllerServiceProvider), anySet(), anyMap())).thenReturn(versionedControllerService1);
        when(flowMapper.mapControllerService(same(parentControllerService2), same(controllerServiceProvider), anySet(), anyMap())).thenReturn(versionedControllerService2);
        when(flowMapper.mapParameterContexts(processGroup, true, null)).thenReturn(new HashMap<>());

        final ExternalControllerServiceReference externalControllerServiceReference = mock(ExternalControllerServiceReference.class);
        final Map<String, ExternalControllerServiceReference> externalControllerServiceReferences = new LinkedHashMap<>();
        externalControllerServiceReferences.put("test", externalControllerServiceReference);
        when(nonVersionedProcessGroup.getExternalControllerServiceReferences()).thenReturn(externalControllerServiceReferences);

        final RegisteredFlowSnapshot versionedFlowSnapshot = serviceFacadeSpy.getCurrentFlowSnapshotByGroupIdWithReferencedControllerServices(groupId);

        assertEquals(1, versionedFlowSnapshot.getFlowContents().getControllerServices().size());
        assertEquals("test", versionedFlowSnapshot.getFlowContents().getControllerServices().iterator().next().getIdentifier());
    }

    @Test
    public void testIsAnyProcessGroupUnderVersionControl_None() {
        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        final ProcessGroup childProcessGroup = mock(ProcessGroup.class);

        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);

        when(processGroup.getVersionControlInformation()).thenReturn(null);
        when(processGroup.getProcessGroups()).thenReturn(Collections.singleton(childProcessGroup));
        when(childProcessGroup.getVersionControlInformation()).thenReturn(null);

        assertFalse(serviceFacade.isAnyProcessGroupUnderVersionControl(groupId));
    }

    @Test
    public void testIsAnyProcessGroupUnderVersionControl_PrimaryGroup() {
        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);

        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);

        final VersionControlInformation vci = mock(VersionControlInformation.class);
        when(processGroup.getVersionControlInformation()).thenReturn(vci);
        when(processGroup.getProcessGroups()).thenReturn(new HashSet<>());

        assertTrue(serviceFacade.isAnyProcessGroupUnderVersionControl(groupId));
    }

    @Test
    public void testIsAnyProcessGroupUnderVersionControl_ChildGroup() {
        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        final ProcessGroup childProcessGroup = mock(ProcessGroup.class);

        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);

        final VersionControlInformation vci = mock(VersionControlInformation.class);
        when(processGroup.getVersionControlInformation()).thenReturn(null);
        when(processGroup.getProcessGroups()).thenReturn(Collections.singleton(childProcessGroup));
        when(childProcessGroup.getVersionControlInformation()).thenReturn(vci);

        assertTrue(serviceFacade.isAnyProcessGroupUnderVersionControl(groupId));
    }

    @Test
    public void testVerifyUpdateRemoteProcessGroups() {
        // GIVEN
        RemoteProcessGroupDAO remoteProcessGroupDAO = mock(RemoteProcessGroupDAO.class);
        serviceFacade.setRemoteProcessGroupDAO(remoteProcessGroupDAO);

        String groupId = "groupId";
        boolean shouldTransmit = true;

        String remoteProcessGroupId1 = "remoteProcessGroupId1";
        String remoteProcessGroupId2 = "remoteProcessGroupId2";

        List<RemoteProcessGroup> remoteProcessGroups = Arrays.asList(
                // Current 'transmitting' status should not influence the verification, which should be solely based on the 'shouldTransmitting' value
                mockRemoteProcessGroup(remoteProcessGroupId1, true),
                mockRemoteProcessGroup(remoteProcessGroupId2, false)
        );

        List<RemoteProcessGroupDTO> expected = Arrays.asList(
                createRemoteProcessGroupDTO(remoteProcessGroupId1, shouldTransmit),
                createRemoteProcessGroupDTO(remoteProcessGroupId2, shouldTransmit)
        );

        when(processGroupDAO.getProcessGroup(groupId).findAllRemoteProcessGroups()).thenReturn(remoteProcessGroups);
        expected.stream()
                .map(RemoteProcessGroupDTO::getId)
                .forEach(remoteProcessGroupId -> when(remoteProcessGroupDAO.hasRemoteProcessGroup(remoteProcessGroupId)).thenReturn(true));

        // WHEN
        serviceFacade.verifyUpdateRemoteProcessGroups(groupId, shouldTransmit);

        // THEN
        ArgumentCaptor<RemoteProcessGroupDTO> remoteProcessGroupDTOArgumentCaptor = ArgumentCaptor.forClass(RemoteProcessGroupDTO.class);

        verify(remoteProcessGroupDAO, times(remoteProcessGroups.size())).verifyUpdate(remoteProcessGroupDTOArgumentCaptor.capture());

        List<RemoteProcessGroupDTO> actual = remoteProcessGroupDTOArgumentCaptor.getAllValues();

        assertEquals(toMap(expected), toMap(actual));
    }

    private Map<String, Boolean> toMap(List<RemoteProcessGroupDTO> list) {
        return list.stream().collect(Collectors.toMap(RemoteProcessGroupDTO::getId, RemoteProcessGroupDTO::isTransmitting));
    }

    private RemoteProcessGroup mockRemoteProcessGroup(String identifier, boolean transmitting) {
        RemoteProcessGroup remoteProcessGroup = mock(RemoteProcessGroup.class);

        when(remoteProcessGroup.getIdentifier()).thenReturn(identifier);
        when(remoteProcessGroup.isTransmitting()).thenReturn(transmitting);

        return remoteProcessGroup;
    }

    private RemoteProcessGroupDTO createRemoteProcessGroupDTO(String id, boolean transmitting) {
        RemoteProcessGroupDTO remoteProcessGroup = new RemoteProcessGroupDTO();

        remoteProcessGroup.setId(id);
        remoteProcessGroup.setTransmitting(transmitting);

        return remoteProcessGroup;
    }

    @Test
    public void testUpdateProcessGroup_WithProcessorBulletin() {
        //GIVEN
        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(processGroup.getIdentifier()).thenReturn(groupId);

        ProcessGroupStatus processGroupStatus = new ProcessGroupStatus();
        processGroupStatus.setId(groupId);
        processGroupStatus.setName(GROUP_NAME_1);
        processGroupStatus.setStatelessActiveThreadCount(1);

        final ControllerFacade controllerFacade = mock(ControllerFacade.class);
        when(controllerFacade.getProcessGroupStatus(any())).thenReturn(processGroupStatus);

        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        serviceFacadeSpy.setControllerFacade(controllerFacade);
        ProcessGroupDTO processGroupDTO = new ProcessGroupDTO();
        processGroupDTO.setId(groupId);
        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);
        when(processGroupDAO.updateProcessGroup(processGroupDTO)).thenReturn(processGroup);

        final RevisionManager revisionManager = mock(RevisionManager.class);
        Revision revision = new Revision(1L, "a", "b");
        final FlowModification lastModification = new FlowModification(revision, "a");
        RevisionUpdate<Object> snapshot = new StandardRevisionUpdate<>(processGroupDTO, lastModification);
        when(revisionManager.updateRevision(any(), any(), any())).thenReturn(snapshot);
        serviceFacadeSpy.setRevisionManager(revisionManager);

        MockTestBulletinRepository bulletinRepository = new MockTestBulletinRepository();
        serviceFacadeSpy.setBulletinRepository(bulletinRepository);

        //add a bulletin for a processor in the current processor group
        bulletinRepository.addBulletin(
                BulletinFactory.createBulletin(groupId, GROUP_NAME_1, PROCESSOR_ID_1,
                        ComponentType.PROCESSOR, PROCESSOR_NAME_1,
                        BULLETIN_CATEGORY, BULLETIN_SEVERITY, BULLETIN_MESSAGE_1, PATH_TO_GROUP_1));

        //add a bulletin for a processor in a different processor group
        bulletinRepository.addBulletin(
                BulletinFactory.createBulletin(RANDOM_GROUP_ID, GROUP_NAME_2, PROCESSOR_ID_2,
                        ComponentType.PROCESSOR, PROCESSOR_NAME_2,
                        BULLETIN_CATEGORY, BULLETIN_SEVERITY, BULLETIN_MESSAGE_2, PATH_TO_GROUP_2));

        //WHEN
        ProcessGroupEntity result = serviceFacadeSpy.updateProcessGroup(revision, processGroupDTO);

        //THEN
        assertNotNull(result);
        assertEquals(1, result.getBulletins().size());
        assertEquals(groupId, result.getBulletins().get(0).getGroupId());
    }

    @Test
    public void testUpdateProcessGroup_WithNoBulletinForProcessGroup() {
        //GIVEN
        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(processGroup.getIdentifier()).thenReturn(groupId);

        ProcessGroupStatus processGroupStatus = new ProcessGroupStatus();
        processGroupStatus.setId(groupId);
        processGroupStatus.setName(GROUP_NAME_1);
        processGroupStatus.setStatelessActiveThreadCount(1);

        final ControllerFacade controllerFacade = mock(ControllerFacade.class);
        when(controllerFacade.getProcessGroupStatus(any())).thenReturn(processGroupStatus);

        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        serviceFacadeSpy.setControllerFacade(controllerFacade);

        ProcessGroupDTO processGroupDTO = new ProcessGroupDTO();
        processGroupDTO.setId(groupId);
        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);
        when(processGroupDAO.updateProcessGroup(processGroupDTO)).thenReturn(processGroup);

        final RevisionManager revisionManager = mock(RevisionManager.class);
        Revision revision = new Revision(1L, "a", "b");
        final FlowModification lastModification = new FlowModification(revision, "a");

        RevisionUpdate<Object> snapshot = new StandardRevisionUpdate<>(processGroupDTO, lastModification);
        when(revisionManager.updateRevision(any(), any(), any())).thenReturn(snapshot);
        serviceFacadeSpy.setRevisionManager(revisionManager);

        MockTestBulletinRepository bulletinRepository = new MockTestBulletinRepository();
        serviceFacadeSpy.setBulletinRepository(bulletinRepository);

        //add a bulletin for a processor in a different processor group
        bulletinRepository.addBulletin(
                BulletinFactory.createBulletin(RANDOM_GROUP_ID, GROUP_NAME_2, PROCESSOR_ID_2,
                        ComponentType.PROCESSOR, PROCESSOR_NAME_2,
                        BULLETIN_CATEGORY, BULLETIN_SEVERITY, BULLETIN_MESSAGE_2, PATH_TO_GROUP_2));

        //WHEN
        ProcessGroupEntity result = serviceFacadeSpy.updateProcessGroup(revision, processGroupDTO);

        //THEN
        assertNotNull(result);
        assertEquals(0, result.getBulletins().size());
    }

    @Test
    public void testUpdateProcessGroup_WithProcessorGroupBulletin() {
        //GIVEN
        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(processGroup.getIdentifier()).thenReturn(groupId);

        ProcessGroupStatus processGroupStatus = new ProcessGroupStatus();
        processGroupStatus.setId(groupId);
        processGroupStatus.setName(GROUP_NAME_1);
        processGroupStatus.setStatelessActiveThreadCount(0);

        final ControllerFacade controllerFacade = mock(ControllerFacade.class);
        when(controllerFacade.getProcessGroupStatus(any())).thenReturn(processGroupStatus);

        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        serviceFacadeSpy.setControllerFacade(controllerFacade);

        ProcessGroupDTO processGroupDTO = new ProcessGroupDTO();
        processGroupDTO.setId(groupId);
        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);
        when(processGroupDAO.updateProcessGroup(processGroupDTO)).thenReturn(processGroup);

        final RevisionManager revisionManager = mock(RevisionManager.class);
        Revision revision = new Revision(1L, "a", "b");
        final FlowModification lastModification = new FlowModification(revision, "a");

        RevisionUpdate<Object> snapshot = new StandardRevisionUpdate<>(processGroupDTO, lastModification);
        when(revisionManager.updateRevision(any(), any(), any())).thenReturn(snapshot);
        serviceFacadeSpy.setRevisionManager(revisionManager);

        MockTestBulletinRepository bulletinRepository = new MockTestBulletinRepository();
        serviceFacadeSpy.setBulletinRepository(bulletinRepository);

        //add a bulletin for current processor group, meaning the source is also the process group
        bulletinRepository.addBulletin(
                BulletinFactory.createBulletin(groupId, GROUP_NAME_1, groupId,
                        ComponentType.PROCESSOR, GROUP_NAME_1,
                        BULLETIN_CATEGORY, BULLETIN_SEVERITY, BULLETIN_MESSAGE_1, PATH_TO_GROUP_1));

        //add a bulletin for a processor in a different processor group
        bulletinRepository.addBulletin(
                BulletinFactory.createBulletin(RANDOM_GROUP_ID, GROUP_NAME_2, PROCESSOR_ID_2,
                        ComponentType.PROCESSOR, PROCESSOR_NAME_2,
                        BULLETIN_CATEGORY, BULLETIN_SEVERITY, BULLETIN_MESSAGE_2, PATH_TO_GROUP_2));

        //WHEN
        ProcessGroupEntity result = serviceFacadeSpy.updateProcessGroup(revision, processGroupDTO);

        //THEN
        assertNotNull(result);
        assertEquals(1, result.getBulletins().size());
        assertEquals(groupId, result.getBulletins().get(0).getGroupId());
    }

    /**
     * Regression test for the connector canvas case: bulletins generated by a processor that
     * lives inside a connector's managed flow cannot be resolved by the standard
     * {@link AuthorizableLookup} (which only walks the FlowManager's root group). Without
     * resolving the source through the owning {@link ProcessGroup}, every bulletin would
     * report {@code canRead=false} and the canvas would never render the bulletin icon
     * for the connector or its child groups.
     */
    @Test
    public void testUpdateProcessGroup_BulletinAuthorizedViaGroupLookupWhenAuthorizableLookupMisses() {
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_1).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(processGroup.getIdentifier()).thenReturn(groupId);

        // Simulate the source residing inside a connector-managed flow context: not findable
        // through the global authorizable lookup (PROCESSOR_ID_2 throws ResourceNotFoundException
        // in the test fixture) but resolvable through the owning ProcessGroup with an
        // Authorizable that approves READ for the current user. The processor mock is built
        // before the outer stubbing call so its own stubbing does not interleave with this
        // when()/thenReturn() pair.
        final ProcessorNode approvingProcessor = approvingProcessorNode();
        when(processGroup.findProcessor(PROCESSOR_ID_2)).thenReturn(approvingProcessor);

        final ProcessGroupEntity result = invokeUpdateProcessGroupWithBulletin(groupId, processGroup, PROCESSOR_ID_2, PROCESSOR_NAME_2, BULLETIN_MESSAGE_2);

        assertNotNull(result);
        assertEquals(1, result.getBulletins().size());
        assertTrue(result.getBulletins().get(0).getCanRead(),
                "Bulletin canRead should be true when the source is resolved via the owning ProcessGroup");
    }

    /**
     * When the bulletin source cannot be located inside the owning {@link ProcessGroup}
     * (the standard root-flow case), authorization must fall back to the global
     * {@link AuthorizableLookup} so existing non-connector behavior is preserved.
     */
    @Test
    public void testUpdateProcessGroup_BulletinAuthorizationFallsBackToAuthorizableLookupWhenGroupLookupMisses() {
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_1).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(processGroup.getIdentifier()).thenReturn(groupId);
        // findProcessor returns null by default; the fallback to authorizableLookup must succeed.

        // PROCESSOR_ID_1 resolves through the global authorizable lookup and is approved for USER_1.
        final ProcessGroupEntity result = invokeUpdateProcessGroupWithBulletin(groupId, processGroup, PROCESSOR_ID_1, PROCESSOR_NAME_1, BULLETIN_MESSAGE_1);

        assertNotNull(result);
        assertEquals(1, result.getBulletins().size());
        assertTrue(result.getBulletins().get(0).getCanRead(),
                "Bulletin canRead should be true when the global authorizable lookup approves the source");
    }

    /**
     * When neither the owning {@link ProcessGroup} nor the global {@link AuthorizableLookup}
     * can resolve the bulletin source (the source component has been deleted), authorization
     * must deny so the bulletin is reported as unreadable rather than surfacing the
     * underlying {@link ResourceNotFoundException} as a 500.
     */
    @Test
    public void testUpdateProcessGroup_BulletinDeniedWhenNeitherLookupResolvesSource() {
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_1).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(processGroup.getIdentifier()).thenReturn(groupId);
        // findProcessor returns null, and PROCESSOR_ID_2 throws ResourceNotFoundException in the global lookup.

        final ProcessGroupEntity result = invokeUpdateProcessGroupWithBulletin(groupId, processGroup, PROCESSOR_ID_2, PROCESSOR_NAME_2, BULLETIN_MESSAGE_2);

        assertNotNull(result);
        assertEquals(1, result.getBulletins().size());
        assertFalse(result.getBulletins().get(0).getCanRead(),
                "Bulletin canRead should be false when the source cannot be resolved by either lookup");
    }

    /**
     * The bulletin board authorizes each row independently of process group flow responses. Connector-managed
     * sources must resolve through the bulletin's owning group (including connector-managed process groups)
     * or the board reports {@code canRead=false} even when the user can read the connector.
     */
    @Test
    public void testGetBulletinBoard_BulletinAuthorizedViaOwningProcessGroupWhenAuthorizableLookupMisses() {
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_1).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        final String groupId = UUID.randomUUID().toString();
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(processGroup.getIdentifier()).thenReturn(groupId);

        final ProcessorNode approvingProcessor = approvingProcessorNode();
        when(processGroup.findProcessor(PROCESSOR_ID_2)).thenReturn(approvingProcessor);
        when(connectorManagedComponentLookup.getProcessGroup(groupId)).thenReturn(processGroup);

        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        final MockTestBulletinRepository bulletinRepository = new MockTestBulletinRepository();
        serviceFacadeSpy.setBulletinRepository(bulletinRepository);

        bulletinRepository.addBulletin(
                BulletinFactory.createBulletin(groupId, GROUP_NAME_1, PROCESSOR_ID_2,
                        ComponentType.PROCESSOR, PROCESSOR_NAME_2,
                        BULLETIN_CATEGORY, BULLETIN_SEVERITY, BULLETIN_MESSAGE_2, PATH_TO_GROUP_1));

        final BulletinBoardDTO board = serviceFacadeSpy.getBulletinBoard(new BulletinQueryDTO());

        assertNotNull(board);
        assertEquals(1, board.getBulletins().size());
        assertTrue(board.getBulletins().get(0).getCanRead(),
                "Bulletin board canRead should be true when the source is resolved via the owning ProcessGroup");
        verify(connectorManagedComponentLookup).getProcessGroup(groupId);
    }

    private ProcessGroupEntity invokeUpdateProcessGroupWithBulletin(final String groupId, final ProcessGroup processGroup,
                                                                    final String sourceId, final String sourceName, final String message) {
        final ProcessGroupStatus processGroupStatus = new ProcessGroupStatus();
        processGroupStatus.setId(groupId);
        processGroupStatus.setName(GROUP_NAME_1);
        processGroupStatus.setStatelessActiveThreadCount(0);

        final ControllerFacade controllerFacade = mock(ControllerFacade.class);
        when(controllerFacade.getProcessGroupStatus(any())).thenReturn(processGroupStatus);

        final StandardNiFiServiceFacade serviceFacadeSpy = spy(serviceFacade);
        serviceFacadeSpy.setControllerFacade(controllerFacade);

        final ProcessGroupDTO processGroupDTO = new ProcessGroupDTO();
        processGroupDTO.setId(groupId);
        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);
        when(processGroupDAO.updateProcessGroup(processGroupDTO)).thenReturn(processGroup);

        final RevisionManager revisionManager = mock(RevisionManager.class);
        final Revision revision = new Revision(1L, "a", "b");
        final FlowModification lastModification = new FlowModification(revision, "a");
        final RevisionUpdate<Object> snapshot = new StandardRevisionUpdate<>(processGroupDTO, lastModification);
        when(revisionManager.updateRevision(any(), any(), any())).thenReturn(snapshot);
        serviceFacadeSpy.setRevisionManager(revisionManager);

        final MockTestBulletinRepository bulletinRepository = new MockTestBulletinRepository();
        serviceFacadeSpy.setBulletinRepository(bulletinRepository);

        bulletinRepository.addBulletin(
                BulletinFactory.createBulletin(groupId, GROUP_NAME_1, sourceId,
                        ComponentType.PROCESSOR, sourceName,
                        BULLETIN_CATEGORY, BULLETIN_SEVERITY, message, PATH_TO_GROUP_1));

        return serviceFacadeSpy.updateProcessGroup(revision, processGroupDTO);
    }

    private ProcessorNode approvingProcessorNode() {
        // The production code calls Authorizable#checkAuthorization on whatever findProcessor
        // returns. Stubbing it directly keeps the test focused on the resolution path and
        // avoids reproducing the entire AbstractComponentNode authorization machinery.
        final ProcessorNode processorNode = mock(ProcessorNode.class);
        when(processorNode.checkAuthorization(any(Authorizer.class), any(), any(NiFiUser.class))).thenReturn(AuthorizationResult.approved());
        return processorNode;
    }

    @Test
    public void testSearchTenantsNullQuery() {
        setupSearchTenants();

        final TenantsEntity tenantsEntity = serviceFacade.searchTenants(null);

        assertUserFound(tenantsEntity);
        assertUserGroupFound(tenantsEntity);
    }

    @Test
    public void testSearchTenantsMatchedQuery() {
        setupSearchTenants();

        final TenantsEntity tenantsEntity = serviceFacade.searchTenants(USER_PREFIX);

        assertUserFound(tenantsEntity);
        assertUserGroupFound(tenantsEntity);
    }

    @Test
    public void testSearchTenantsGroupMatchedQuery() {
        setupSearchTenants();

        final TenantsEntity tenantsEntity = serviceFacade.searchTenants(USER_GROUP_1);

        assertUserGroupFound(tenantsEntity);

        final Collection<TenantEntity> usersFound = tenantsEntity.getUsers();
        assertTrue(usersFound.isEmpty());
    }

    @Test
    public void testSearchTenantsNotMatchedQuery() {
        setupSearchTenants();

        final TenantsEntity tenantsEntity = serviceFacade.searchTenants(String.class.getSimpleName());

        assertNotNull(tenantsEntity);

        final Collection<TenantEntity> usersFound = tenantsEntity.getUsers();
        assertTrue(usersFound.isEmpty());

        final Collection<TenantEntity> userGroupsFound = tenantsEntity.getUserGroups();
        assertTrue(userGroupsFound.isEmpty());
    }

    private void setupSearchTenants() {
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_1).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        authorizer = mock(Authorizer.class);
        serviceFacade.setAuthorizer(authorizer);
        final AuthorizableLookup authorizableLookup = mock(AuthorizableLookup.class);
        serviceFacade.setAuthorizableLookup(authorizableLookup);

        final Authorizable authorizable = mock(Authorizable.class);
        when(authorizableLookup.getTenant()).thenReturn(authorizable);

        final RevisionManager revisionManager = mock(RevisionManager.class);
        serviceFacade.setRevisionManager(revisionManager);
        final Revision revision = new Revision(1L, USER_1_ID, USER_1_ID);
        when(revisionManager.getRevision(anyString())).thenReturn(revision);

        final UserDAO userDAO = mock(UserDAO.class);
        serviceFacade.setUserDAO(userDAO);
        final UserGroupDAO userGroupDAO = mock(UserGroupDAO.class);
        serviceFacade.setUserGroupDAO(userGroupDAO);

        final User user = new User.Builder().identity(USER_1).identifier(USER_1_ID).build();
        final Set<User> users = Collections.singleton(user);
        when(userDAO.getUsers()).thenReturn(users);

        final Group group = new Group.Builder().name(USER_GROUP_1).identifier(USER_GROUP_1_ID).build();
        final Set<Group> groups = Collections.singleton(group);
        when(userGroupDAO.getUserGroups()).thenReturn(groups);
    }

    private void assertUserFound(final TenantsEntity tenantsEntity) {
        assertNotNull(tenantsEntity);
        final Collection<TenantEntity> usersFound = tenantsEntity.getUsers();
        assertFalse(usersFound.isEmpty());
        final TenantEntity firstUserFound = usersFound.iterator().next();
        assertEquals(USER_1_ID, firstUserFound.getId());
    }

    private void assertUserGroupFound(final TenantsEntity tenantsEntity) {
        assertNotNull(tenantsEntity);
        final Collection<TenantEntity> userGroupsFound = tenantsEntity.getUserGroups();
        assertFalse(userGroupsFound.isEmpty());
        final TenantEntity firstUserGroup = userGroupsFound.iterator().next();
        assertEquals(USER_GROUP_1_ID, firstUserGroup.getId());
    }

    private static class MockTestBulletinRepository extends MockBulletinRepository {

        final List<Bulletin> bulletinList;

        public MockTestBulletinRepository() {
            bulletinList = new ArrayList<>();
        }

        @Override
        public void addBulletin(Bulletin bulletin) {
            bulletinList.add(bulletin);
        }

        @Override
        public List<Bulletin> findBulletins(BulletinQuery bulletinQuery) {
            return new ArrayList<>(bulletinList);
        }

        @Override
        public List<Bulletin> findBulletinsForSource(String sourceId) {
            List<Bulletin> ans = new ArrayList<>();
            for (Bulletin b : bulletinList) {
                if (sourceId.equals(b.getSourceId())) {
                    ans.add(b);
                }
            }
            return ans;
        }

        @Override
        public List<Bulletin> findBulletinsForGroupBySource(String groupId) {
            List<Bulletin> ans = new ArrayList<>();
            for (Bulletin b : bulletinList) {
                if (b.getGroupId().equals(groupId)) {
                    ans.add(b);
                }
            }
            return ans;
        }

        @Override
        public int clearBulletinsForComponent(String sourceId, Instant fromTimestamp) {
            int cleared = 0;
            final Iterator<Bulletin> iterator = bulletinList.iterator();
            while (iterator.hasNext()) {
                final Bulletin bulletin = iterator.next();
                if (sourceId.equals(bulletin.getSourceId())
                        && bulletin.getTimestamp() != null
                        && !bulletin.getTimestamp().toInstant().isAfter(fromTimestamp)) {
                    iterator.remove();
                    cleared++;
                }
            }
            return cleared;
        }

        @Override
        public int clearBulletinsForComponents(Collection<String> sourceIds, Instant fromTimestamp) {
            if (sourceIds == null || sourceIds.isEmpty()) {
                throw new IllegalArgumentException("Source ID cannot be null or empty");
            }

            int cleared = 0;
            final Iterator<Bulletin> iterator = bulletinList.iterator();
            while (iterator.hasNext()) {
                final Bulletin bulletin = iterator.next();
                if (sourceIds.contains(bulletin.getSourceId())
                        && bulletin.getTimestamp() != null
                        && !bulletin.getTimestamp().toInstant().isAfter(fromTimestamp)) {
                    iterator.remove();
                    cleared++;
                }
            }
            return cleared;
        }

        public void addTestBulletin(String sourceId, String message, Instant timestamp) {
            TestBulletin bulletin = new TestBulletin(sourceId, message, Date.from(timestamp));
            bulletinList.add(bulletin);
        }

    }

    private static class TestBulletin extends Bulletin {
        private final String sourceId;
        private final String message;
        private final Date timestamp;

        public TestBulletin(String sourceId, String message, Date timestamp) {
            super(System.nanoTime());
            this.sourceId = sourceId;
            this.message = message;
            this.timestamp = timestamp;
        }

        @Override
        public String getSourceId() {
            return sourceId;
        }

        @Override
        public String getMessage() {
            return message;
        }

        @Override
        public Date getTimestamp() {
            return timestamp;
        }

        @Override
        public String getCategory() {
            return "Test";
        }

        @Override
        public String getLevel() {
            return "INFO";
        }

        @Override
        public ComponentType getSourceType() {
            return ComponentType.PROCESSOR;
        }

        @Override
        public String getSourceName() {
            return "Test Component";
        }

        @Override
        public String getGroupId() {
            return "test-group";
        }

        @Override
        public String getGroupName() {
            return "Test Group";
        }

        @Override
        public String getGroupPath() {
            return "/";
        }

        @Override
        public String getNodeAddress() {
            return null;
        }

        @Override
        public String getFlowFileUuid() {
            return null;
        }
    }

    @Test
    public void testGetRuleViolationsForRoot() {
        // GIVEN
        int ruleViolationCounter = 0;

        String groupId = "groupId";
        String childGroupId = "childGroupId";
        String grandChildGroupId = "grandChildGroupId";

        RuleViolation ruleViolation1 = createRuleViolation(groupId, ruleViolationCounter++);
        RuleViolation ruleViolation2 = createRuleViolation(groupId, ruleViolationCounter++);

        RuleViolation childRuleViolation1 = createRuleViolation(childGroupId, ruleViolationCounter++);
        RuleViolation childRuleViolation2 = createRuleViolation(childGroupId, ruleViolationCounter++);

        RuleViolation grandChildRuleViolation1 = createRuleViolation(grandChildGroupId, ruleViolationCounter++);
        RuleViolation grandChildRuleViolation2 = createRuleViolation(grandChildGroupId, ruleViolationCounter++);
        RuleViolation grandChildRuleViolation3 = createRuleViolation(grandChildGroupId, ruleViolationCounter++);

        ProcessGroup grandChildProcessGroup = mockProcessGroup(
                grandChildGroupId,
                Collections.emptyList(),
                Arrays.asList(grandChildRuleViolation1, grandChildRuleViolation2, grandChildRuleViolation3)
        );
        ProcessGroup childProcessGroup = mockProcessGroup(
                childGroupId,
                Arrays.asList(grandChildProcessGroup),
                Arrays.asList(childRuleViolation1, childRuleViolation2)
        );
        ProcessGroup processGroup = mockProcessGroup(
                groupId,
                Arrays.asList(childProcessGroup),
                Arrays.asList(ruleViolation1, ruleViolation2)
        );

        Collection<RuleViolation> expected = new HashSet<>(Arrays.asList(
                ruleViolation1, ruleViolation2,
                childRuleViolation1, childRuleViolation2,
                grandChildRuleViolation1, grandChildRuleViolation2, grandChildRuleViolation3
        ));

        when(processGroupDAO.getProcessGroup(FlowManager.ROOT_GROUP_ID_ALIAS)).thenReturn(processGroup);
        when(ruleViolationsManager.getAllRuleViolations()).thenReturn(expected);

        // WHEN
        Collection<RuleViolation> actual = serviceFacade.getRuleViolationStream(processGroup.getIdentifier()).collect(Collectors.toSet());

        // THEN
        assertEquals(expected, actual);
    }

    @Test
    public void testGetRuleViolationsForRootWithAlias() {
        // GIVEN
        int ruleViolationCounter = 0;

        String groupId = "groupId";
        String childGroupId = "childGroupId";
        String grandChildGroupId = "grandChildGroupId";

        RuleViolation ruleViolation1 = createRuleViolation(groupId, ruleViolationCounter++);
        RuleViolation ruleViolation2 = createRuleViolation(groupId, ruleViolationCounter++);

        RuleViolation childRuleViolation1 = createRuleViolation(childGroupId, ruleViolationCounter++);
        RuleViolation childRuleViolation2 = createRuleViolation(childGroupId, ruleViolationCounter++);

        RuleViolation grandChildRuleViolation1 = createRuleViolation(grandChildGroupId, ruleViolationCounter++);
        RuleViolation grandChildRuleViolation2 = createRuleViolation(grandChildGroupId, ruleViolationCounter++);
        RuleViolation grandChildRuleViolation3 = createRuleViolation(grandChildGroupId, ruleViolationCounter++);

        ProcessGroup grandChildProcessGroup = mockProcessGroup(
                grandChildGroupId,
                Collections.emptyList(),
                Arrays.asList(grandChildRuleViolation1, grandChildRuleViolation2, grandChildRuleViolation3)
        );
        ProcessGroup childProcessGroup = mockProcessGroup(
                childGroupId,
                Arrays.asList(grandChildProcessGroup),
                Arrays.asList(childRuleViolation1, childRuleViolation2)
        );
        ProcessGroup processGroup = mockProcessGroup(
                groupId,
                Arrays.asList(childProcessGroup),
                Arrays.asList(ruleViolation1, ruleViolation2)
        );

        Collection<RuleViolation> expected = new HashSet<>(Arrays.asList(
                ruleViolation1, ruleViolation2,
                childRuleViolation1, childRuleViolation2,
                grandChildRuleViolation1, grandChildRuleViolation2, grandChildRuleViolation3
        ));

        when(processGroupDAO.getProcessGroup(FlowManager.ROOT_GROUP_ID_ALIAS)).thenReturn(processGroup);
        when(ruleViolationsManager.getAllRuleViolations()).thenReturn(expected);

        // WHEN
        Collection<RuleViolation> actual = serviceFacade.getRuleViolationStream(FlowManager.ROOT_GROUP_ID_ALIAS).collect(Collectors.toSet());

        // THEN
        assertEquals(expected, actual);
    }

    @Test
    public void testGetRuleViolationsEmpty() {
        // GIVEN
        String groupId = "groupId";

        ProcessGroup processGroup = mockProcessGroup(
                groupId,
                Arrays.asList(),
                Arrays.asList()
        );

        Collection<RuleViolation> expected = new HashSet<>(List.of());

        when(ruleViolationsManager.isEmpty()).thenReturn(true);

        // WHEN
        Collection<RuleViolation> actual = serviceFacade.getRuleViolationStream(processGroup.getIdentifier()).collect(Collectors.toSet());

        // THEN
        assertEquals(expected, actual);
    }

    @Test
    public void testGetRuleViolationsForGroupIsRecursive() {
        // GIVEN
        int ruleViolationCounter = 0;

        String rootGroupId = "groupId";
        String childGroupId = "childGroupId";
        String grandChildGroupId = "grandChildGroupId";

        RuleViolation ruleViolation1 = createRuleViolation(rootGroupId, ruleViolationCounter++);
        RuleViolation ruleViolation2 = createRuleViolation(rootGroupId, ruleViolationCounter++);

        RuleViolation childRuleViolation1 = createRuleViolation(childGroupId, ruleViolationCounter++);
        RuleViolation childRuleViolation2 = createRuleViolation(childGroupId, ruleViolationCounter++);

        RuleViolation grandChildRuleViolation1 = createRuleViolation(grandChildGroupId, ruleViolationCounter++);
        RuleViolation grandChildRuleViolation2 = createRuleViolation(grandChildGroupId, ruleViolationCounter++);
        RuleViolation grandChildRuleViolation3 = createRuleViolation(grandChildGroupId, ruleViolationCounter);

        ProcessGroup grandChildProcessGroup = mockProcessGroup(
                grandChildGroupId,
                Collections.emptyList(),
                Arrays.asList(grandChildRuleViolation1, grandChildRuleViolation2, grandChildRuleViolation3)
        );
        ProcessGroup childProcessGroup = mockProcessGroup(
                childGroupId,
                Arrays.asList(grandChildProcessGroup),
                Arrays.asList(childRuleViolation1, childRuleViolation2)
        );
        mockProcessGroup(
                rootGroupId,
                Arrays.asList(childProcessGroup),
                Arrays.asList(ruleViolation1, ruleViolation2)
        );

        when(ruleViolationsManager.getRuleViolationsForGroups(Set.of(childGroupId, grandChildGroupId))).thenReturn(
                Arrays.asList(
                        childRuleViolation1, childRuleViolation2,
                        grandChildRuleViolation1, grandChildRuleViolation2, grandChildRuleViolation3)
        );

        Collection<RuleViolation> expected = new HashSet<>(Arrays.asList(
                childRuleViolation1, childRuleViolation2,
                grandChildRuleViolation1, grandChildRuleViolation2, grandChildRuleViolation3
        ));

        // WHEN
        Collection<RuleViolation> actual = serviceFacade.getRuleViolationStream(childProcessGroup.getIdentifier()).collect(Collectors.toSet());

        // THEN
        assertEquals(expected, actual);
    }

    private RuleViolation createRuleViolation(String groupId, int ruleViolationCounter) {
        return new RuleViolation(
                EnforcementPolicy.WARN,
                "scope" + ruleViolationCounter,
                "subjectId" + ruleViolationCounter,
                "subjectDisplayName" + ruleViolationCounter,
                null,
                groupId,
                "ruleId" + ruleViolationCounter,
                "issueId" + ruleViolationCounter,
                "violationMessage" + ruleViolationCounter,
                "violationExplanation" + ruleViolationCounter
        );
    }

    private ProcessGroup mockProcessGroup(String groupId, Collection<ProcessGroup> children, Collection<RuleViolation> violations) {
        ProcessGroup processGroup = mock(ProcessGroup.class, groupId);

        when(processGroup.getIdentifier()).thenReturn(groupId);
        when(processGroup.getProcessGroups()).thenReturn(new HashSet<>(children));

        when(processGroupDAO.getProcessGroup(groupId)).thenReturn(processGroup);

        when(ruleViolationsManager.getRuleViolationsForGroup(groupId)).thenReturn(violations);

        return processGroup;
    }

    @Test
    public void testGenerateIdsForImportingReportingTaskSnapshot() {
        final String originalServiceId = "s1";
        final VersionedControllerService service = new VersionedControllerService();
        service.setIdentifier(originalServiceId);

        final VersionedPropertyDescriptor serviceDescriptor = new VersionedPropertyDescriptor();
        serviceDescriptor.setName("My Service");
        serviceDescriptor.setIdentifiesControllerService(true);

        final Map<String, VersionedPropertyDescriptor> reportingTaskDescriptors = new HashMap<>();
        reportingTaskDescriptors.put(serviceDescriptor.getName(), serviceDescriptor);

        final Map<String, String> reportingTaskPropertyValues = new HashMap<>();
        reportingTaskPropertyValues.put(serviceDescriptor.getName(), service.getIdentifier());

        final String originalReportingTaskId = "r1";
        final VersionedReportingTask reportingTask = new VersionedReportingTask();
        reportingTask.setIdentifier(originalReportingTaskId);
        reportingTask.setPropertyDescriptors(reportingTaskDescriptors);
        reportingTask.setProperties(reportingTaskPropertyValues);

        final VersionedReportingTaskSnapshot reportingTaskSnapshot = new VersionedReportingTaskSnapshot();
        reportingTaskSnapshot.setReportingTasks(Collections.singletonList(reportingTask));
        reportingTaskSnapshot.setControllerServices(Collections.singletonList(service));

        serviceFacade.generateIdentifiersForImport(reportingTaskSnapshot, () -> UUID.randomUUID().toString());

        assertNotNull(service.getIdentifier());
        assertNotNull(service.getInstanceIdentifier());
        assertNotEquals(originalServiceId, service.getIdentifier());

        assertNotNull(reportingTask.getIdentifier());
        assertNotNull(reportingTask.getInstanceIdentifier());
        assertNotEquals(originalReportingTaskId, reportingTask.getIdentifier());

        assertEquals(service.getInstanceIdentifier(), reportingTask.getProperties().get(serviceDescriptor.getName()));
    }

    @Test
    public void testUpdateAllCounters() {
        // Mock ControllerFacade to return a list of reset counters
        final ControllerFacade controllerFacade = mock(ControllerFacade.class);
        final List<Counter> mockCounters = new ArrayList<>();

        // Create mock counters that would be returned after reset
        final Counter counter1 = mock(Counter.class);
        when(counter1.getIdentifier()).thenReturn("counter1-id");
        when(counter1.getName()).thenReturn("counter1");
        when(counter1.getContext()).thenReturn("context1");
        when(counter1.getValue()).thenReturn(0L); // Should be 0 after reset

        final Counter counter2 = mock(Counter.class);
        when(counter2.getIdentifier()).thenReturn("counter2-id");
        when(counter2.getName()).thenReturn("counter2");
        when(counter2.getContext()).thenReturn("context2");
        when(counter2.getValue()).thenReturn(0L); // Should be 0 after reset

        mockCounters.add(counter1);
        mockCounters.add(counter2);

        when(controllerFacade.resetAllCounters()).thenReturn(mockCounters);

        // Mock DtoFactory to create CounterDTOs
        final DtoFactory dtoFactory = mock(DtoFactory.class);
        final CounterDTO counterDto1 = new CounterDTO();
        counterDto1.setId("counter1-id");
        counterDto1.setName("counter1");
        counterDto1.setContext("context1");
        counterDto1.setValue("0");

        final CounterDTO counterDto2 = new CounterDTO();
        counterDto2.setId("counter2-id");
        counterDto2.setName("counter2");
        counterDto2.setContext("context2");
        counterDto2.setValue("0");

        when(dtoFactory.createCounterDto(counter1)).thenReturn(counterDto1);
        when(dtoFactory.createCounterDto(counter2)).thenReturn(counterDto2);

        final CountersSnapshotDTO snapshotDto = new CountersSnapshotDTO();
        snapshotDto.setCounters(Set.of(counterDto1, counterDto2));
        when(dtoFactory.createCountersDto(any())).thenReturn(snapshotDto);

        // Set up the facade
        serviceFacade.setControllerFacade(controllerFacade);
        serviceFacade.setDtoFactory(dtoFactory);

        // Test the updateAllCounters method
        final CountersDTO result = serviceFacade.updateAllCounters();

        // Verify the result
        assertNotNull(result);
        assertNotNull(result.getAggregateSnapshot());
        assertEquals(2, result.getAggregateSnapshot().getCounters().size());

        // Verify that resetAllCounters was called on the controller facade
        verify(controllerFacade, times(1)).resetAllCounters();

        // Verify that DTOs were created for each counter
        verify(dtoFactory, times(1)).createCounterDto(counter1);
        verify(dtoFactory, times(1)).createCounterDto(counter2);
        verify(dtoFactory, times(1)).createCountersDto(any());
    }

    @Test
    public void testSearchConnector() {
        final String connectorId = "connector-id";
        final String searchQuery = "test-search";
        final String managedGroupId = "managed-group-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.getIdentifier()).thenReturn(managedGroupId);

        final ControllerFacade controllerFacade = mock(ControllerFacade.class);
        final SearchResultsDTO expectedResults = new SearchResultsDTO();
        when(controllerFacade.searchConnector(searchQuery, managedProcessGroup)).thenReturn(expectedResults);
        serviceFacade.setControllerFacade(controllerFacade);

        final SearchResultsDTO results = serviceFacade.searchConnector(connectorId, searchQuery);

        assertNotNull(results);
        verify(connectorDAO).getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY);
        verify(connectorNode).getActiveFlowContext();
        verify(flowContext).getManagedProcessGroup();
        verify(controllerFacade).searchConnector(searchQuery, managedProcessGroup);
    }

    @Test
    public void testUpdateAllCountersWithEmptyCounters() {
        // Mock ControllerFacade to return empty list
        final ControllerFacade controllerFacade = mock(ControllerFacade.class);
        when(controllerFacade.resetAllCounters()).thenReturn(new ArrayList<>());

        // Mock DtoFactory
        final DtoFactory dtoFactory = mock(DtoFactory.class);
        final CountersSnapshotDTO snapshotDto = new CountersSnapshotDTO();
        snapshotDto.setCounters(Collections.emptySet());
        when(dtoFactory.createCountersDto(any())).thenReturn(snapshotDto);

        // Set up the facade
        serviceFacade.setControllerFacade(controllerFacade);
        serviceFacade.setDtoFactory(dtoFactory);

        // Test the updateAllCounters method
        final CountersDTO result = serviceFacade.updateAllCounters();

        // Verify the result
        assertNotNull(result);
        assertNotNull(result.getAggregateSnapshot());
        assertTrue(result.getAggregateSnapshot().getCounters().isEmpty());

        // Verify that resetAllCounters was called
        verify(controllerFacade, times(1)).resetAllCounters();
        verify(dtoFactory, times(1)).createCountersDto(any());
    }

    @Test
    public void testClearBulletinsForComponent() {
        final String componentId = "test-component-123";
        final Instant fromTimestamp = Instant.now();

        MockTestBulletinRepository bulletinRepository = new MockTestBulletinRepository();

        // Add some test bulletins with different timestamps
        Instant beforeTime = fromTimestamp.minusSeconds(10);
        Instant afterTime = fromTimestamp.plusSeconds(10);

        bulletinRepository.addTestBulletin(componentId, "Before message", beforeTime);
        bulletinRepository.addTestBulletin(componentId, "At time message", fromTimestamp);
        bulletinRepository.addTestBulletin(componentId, "After message", afterTime);
        bulletinRepository.addTestBulletin("other-component", "Other component message", afterTime);

        serviceFacade.setBulletinRepository(bulletinRepository);

        ClearBulletinsResultEntity result = serviceFacade.clearBulletinsForComponent(componentId, fromTimestamp);

        assertNotNull(result);
        assertEquals(componentId, result.getComponentId());
        assertEquals(2, result.getBulletinsCleared()); // Should clear bulletins older than or equal to fromTimestamp
        assertEquals(2, bulletinRepository.bulletinList.size()); // 2 bulletins should remain (after time + other component)
    }

    @Test
    public void testClearBulletinsForComponents() {
        final String processGroupId = "test-process-group-123";
        final Instant fromTimestamp = Instant.now();
        final Set<String> componentIds = Set.of("component-1", "component-2");

        MockTestBulletinRepository bulletinRepository = new MockTestBulletinRepository();

        // Add test bulletins for multiple components
        Instant beforeTime = fromTimestamp.minusSeconds(10);
        Instant afterTime = fromTimestamp.plusSeconds(10);

        bulletinRepository.addTestBulletin("component-1", "Component 1 before", beforeTime);
        bulletinRepository.addTestBulletin("component-1", "Component 1 after", afterTime);
        bulletinRepository.addTestBulletin("component-2", "Component 2 after", afterTime);
        bulletinRepository.addTestBulletin("component-3", "Component 3 after", afterTime);

        serviceFacade.setBulletinRepository(bulletinRepository);

        ClearBulletinsForGroupResultsEntity result = serviceFacade.clearBulletinsForComponents(
                processGroupId, fromTimestamp, componentIds);

        assertNotNull(result);
        assertEquals(1, result.getBulletinsCleared()); // Should clear 1 bulletin (component-1 before only)
        assertEquals(3, bulletinRepository.bulletinList.size()); // 3 bulletins should remain (all "after" bulletins)
    }

    @Test
    public void testClearBulletinsForComponentWithZeroResult() {
        final String componentId = "non-existent-component";
        final Instant fromTimestamp = Instant.now();

        MockTestBulletinRepository bulletinRepository = new MockTestBulletinRepository();

        // Add a bulletin for a different component
        bulletinRepository.addTestBulletin("other-component", "Other message", Instant.now());

        serviceFacade.setBulletinRepository(bulletinRepository);

        ClearBulletinsResultEntity result = serviceFacade.clearBulletinsForComponent(componentId, fromTimestamp);

        assertNotNull(result);
        assertEquals(componentId, result.getComponentId());
        assertEquals(0, result.getBulletinsCleared());
        assertEquals(1, bulletinRepository.bulletinList.size()); // Original bulletin should remain
    }

    @Test
    public void testClearBulletinsForComponentsWithEmptySet() {
        final String processGroupId = "test-process-group-123";
        final Instant fromTimestamp = Instant.now();
        final Set<String> emptyComponentIds = Collections.emptySet();

        MockTestBulletinRepository bulletinRepository = new MockTestBulletinRepository();
        serviceFacade.setBulletinRepository(bulletinRepository);

        ClearBulletinsForGroupResultsEntity result = serviceFacade.clearBulletinsForComponents(
                processGroupId, fromTimestamp, emptyComponentIds);

        assertNotNull(result);
        assertEquals(0, result.getBulletinsCleared());
    }

    @Test
    public void testGetSecretsFiltersUnauthorizedSecrets() {
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_1).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        final ControllerFacade controllerFacade = mock(ControllerFacade.class);
        serviceFacade.setControllerFacade(controllerFacade);

        final AuthorizableSecret authorizedSecret = mock(AuthorizableSecret.class);
        when(authorizedSecret.getProviderName()).thenReturn("provider1");
        when(authorizedSecret.getGroupName()).thenReturn("group1");
        when(authorizedSecret.getName()).thenReturn("authorized-secret");
        when(authorizedSecret.getDescription()).thenReturn("An authorized secret");
        when(authorizedSecret.checkAuthorization(any(Authorizer.class), any(), any())).thenReturn(AuthorizationResult.approved());

        final AuthorizableSecret unauthorizedSecret = mock(AuthorizableSecret.class);
        when(unauthorizedSecret.getProviderName()).thenReturn("provider2");
        when(unauthorizedSecret.getGroupName()).thenReturn("group2");
        when(unauthorizedSecret.getName()).thenReturn("unauthorized-secret");
        when(unauthorizedSecret.getDescription()).thenReturn("An unauthorized secret");
        when(unauthorizedSecret.checkAuthorization(any(Authorizer.class), any(), any())).thenReturn(AuthorizationResult.denied());

        when(controllerFacade.getAllSecrets()).thenReturn(List.of(authorizedSecret, unauthorizedSecret));

        final SecretsEntity result = serviceFacade.getSecrets();

        assertNotNull(result);
        assertNotNull(result.getSecrets());
        assertEquals(1, result.getSecrets().size());
        assertEquals("authorized-secret", result.getSecrets().get(0).getName());
    }

    @Test
    public void testGetSecretsWithNonAuthorizableSecrets() {
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_1).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        final ControllerFacade controllerFacade = mock(ControllerFacade.class);
        serviceFacade.setControllerFacade(controllerFacade);

        final Secret nonAuthorizableSecret = mock(Secret.class);
        when(nonAuthorizableSecret.getProviderName()).thenReturn("provider1");
        when(nonAuthorizableSecret.getGroupName()).thenReturn("group1");
        when(nonAuthorizableSecret.getName()).thenReturn("non-authorizable-secret");
        when(nonAuthorizableSecret.getDescription()).thenReturn("A non-authorizable secret");

        when(controllerFacade.getAllSecrets()).thenReturn(List.of(nonAuthorizableSecret));

        final SecretsEntity result = serviceFacade.getSecrets();

        assertNotNull(result);
        assertNotNull(result.getSecrets());
        assertEquals(1, result.getSecrets().size());
        assertEquals("non-authorizable-secret", result.getSecrets().get(0).getName());
    }

    @Test
    public void testGetSecretsWithEmptyList() {
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_1).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        final ControllerFacade controllerFacade = mock(ControllerFacade.class);
        serviceFacade.setControllerFacade(controllerFacade);

        when(controllerFacade.getAllSecrets()).thenReturn(List.of());

        final SecretsEntity result = serviceFacade.getSecrets();

        assertNotNull(result);
        assertNotNull(result.getSecrets());
        assertTrue(result.getSecrets().isEmpty());
    }

    // -----------------
    // Connector State Tests
    // -----------------

    @Test
    public void testGetConnectorProcessorState() {
        final String connectorId = "connector-id";
        final String processorId = "processor-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        final ComponentStateDAO componentStateDAO = mock(ComponentStateDAO.class);
        final DtoFactory dtoFactory = mock(DtoFactory.class);
        serviceFacade.setConnectorDAO(connectorDAO);
        serviceFacade.setComponentStateDAO(componentStateDAO);
        serviceFacade.setDtoFactory(dtoFactory);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);
        final ProcessorNode processorNode = mock(ProcessorNode.class);
        final Processor processor = mock(Processor.class);
        final StateMap localStateMap = mock(StateMap.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findProcessor(processorId)).thenReturn(processorNode);
        when(processorNode.getProcessor()).thenReturn(processor);
        when(componentStateDAO.getState(processorNode, Scope.LOCAL)).thenReturn(localStateMap);

        final ComponentStateDTO expectedDto = new ComponentStateDTO();
        expectedDto.setComponentId(processorId);
        when(dtoFactory.createComponentStateDTO(eq(processorId), eq(processor.getClass()), eq(localStateMap), any())).thenReturn(expectedDto);

        final ComponentStateDTO result = serviceFacade.getConnectorProcessorState(connectorId, processorId);

        assertNotNull(result);
        assertEquals(processorId, result.getComponentId());
        verify(connectorDAO).getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY);
        verify(managedProcessGroup).findProcessor(processorId);
        verify(componentStateDAO).getState(processorNode, Scope.LOCAL);
    }

    @Test
    public void testGetConnectorProcessorStateNotFound() {
        final String connectorId = "connector-id";
        final String processorId = "non-existent-processor-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findProcessor(processorId)).thenReturn(null);

        assertThrows(ResourceNotFoundException.class, () -> serviceFacade.getConnectorProcessorState(connectorId, processorId));
    }

    @Test
    public void testGetConnectorMigrationSourcesReturnsAuthorizedProcessGroups() {
        final Authentication authentication = new NiFiAuthenticationToken(new NiFiUserDetails(new Builder().identity(USER_1).build()));
        SecurityContextHolder.getContext().setAuthentication(authentication);

        final String connectorId = "connector-id";
        final String authorizedGroupId = "authorized-group-id";
        final String deniedGroupId = "denied-group-id";
        final String removedGroupId = "removed-group-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);
        when(connectorDAO.getMigrationSources(connectorId)).thenReturn(List.of(
                createMigrationSource(authorizedGroupId),
                createMigrationSource(deniedGroupId),
                createMigrationSource(removedGroupId)));

        final ProcessGroupAuthorizable authorizedGroup = createProcessGroupAuthorizable(true);
        final ProcessGroupAuthorizable deniedGroup = createProcessGroupAuthorizable(false);

        final AuthorizableLookup migrationLookup = mock(AuthorizableLookup.class);
        serviceFacade.setAuthorizableLookup(migrationLookup);
        when(migrationLookup.getProcessGroup(authorizedGroupId)).thenReturn(authorizedGroup);
        when(migrationLookup.getProcessGroup(deniedGroupId)).thenReturn(deniedGroup);
        when(migrationLookup.getProcessGroup(removedGroupId)).thenThrow(new ResourceNotFoundException("Process Group was removed"));

        final VersionedFlowMigrationSourcesEntity entity = serviceFacade.getConnectorMigrationSources(connectorId);

        final List<VersionedFlowMigrationSourceDTO> migrationSources = entity.getMigrationSources();
        assertEquals(1, migrationSources.size());
        assertEquals(authorizedGroupId, migrationSources.getFirst().getProcessGroupId());
    }

    private ConnectorMigrationSource createMigrationSource(final String processGroupId) {
        final ConnectorMigrationSource migrationSource = new ConnectorMigrationSource();
        migrationSource.setProcessGroupId(processGroupId);
        return migrationSource;
    }

    private ProcessGroupAuthorizable createProcessGroupAuthorizable(final boolean readAuthorized) {
        final Authorizable authorizable = mock(Authorizable.class);
        when(authorizable.isAuthorized(any(Authorizer.class), eq(RequestAction.READ), any(NiFiUser.class))).thenReturn(readAuthorized);

        final ProcessGroupAuthorizable processGroupAuthorizable = mock(ProcessGroupAuthorizable.class);
        when(processGroupAuthorizable.getAuthorizable()).thenReturn(authorizable);
        return processGroupAuthorizable;
    }

    @Test
    public void testVerifyCanClearConnectorProcessorState() {
        final String connectorId = "connector-id";
        final String processorId = "processor-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);
        final ProcessorNode processorNode = mock(ProcessorNode.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findProcessor(processorId)).thenReturn(processorNode);

        serviceFacade.verifyCanClearConnectorProcessorState(connectorId, processorId);

        verify(processorNode).verifyCanClearState();
    }

    @Test
    public void testClearConnectorProcessorState() {
        final String connectorId = "connector-id";
        final String processorId = "processor-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        final ComponentStateDAO componentStateDAO = mock(ComponentStateDAO.class);
        final DtoFactory dtoFactory = mock(DtoFactory.class);
        serviceFacade.setConnectorDAO(connectorDAO);
        serviceFacade.setComponentStateDAO(componentStateDAO);
        serviceFacade.setDtoFactory(dtoFactory);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);
        final ProcessorNode processorNode = mock(ProcessorNode.class);
        final Processor processor = mock(Processor.class);
        final StateMap localStateMap = mock(StateMap.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findProcessor(processorId)).thenReturn(processorNode);
        when(processorNode.getProcessor()).thenReturn(processor);
        when(componentStateDAO.getState(processorNode, Scope.LOCAL)).thenReturn(localStateMap);

        final ComponentStateDTO expectedDto = new ComponentStateDTO();
        expectedDto.setComponentId(processorId);
        when(dtoFactory.createComponentStateDTO(eq(processorId), eq(processor.getClass()), eq(localStateMap), any())).thenReturn(expectedDto);

        final ComponentStateDTO result = serviceFacade.clearConnectorProcessorState(connectorId, processorId, null);

        assertNotNull(result);
        assertEquals(processorId, result.getComponentId());
        verify(componentStateDAO).clearState(processorNode, null);
    }

    @Test
    public void testGetConnectorControllerServiceNotFound() {
        final String connectorId = "connector-id";
        final String controllerServiceId = "non-existent-controller-service-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findControllerService(controllerServiceId, false, true)).thenReturn(null);

        assertThrows(ResourceNotFoundException.class, () -> serviceFacade.getConnectorControllerService(connectorId, controllerServiceId, false));
    }

    @Test
    public void testGetConnectorProcessGroupNotFound() {
        final String connectorId = "connector-id";
        final String processGroupId = "non-existent-process-group-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findProcessGroup(processGroupId)).thenReturn(null);

        assertThrows(ResourceNotFoundException.class, () -> serviceFacade.getConnectorProcessGroup(connectorId, processGroupId));
    }

    @Test
    public void testGetConnectorControllerServiceState() {
        final String connectorId = "connector-id";
        final String controllerServiceId = "controller-service-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        final ComponentStateDAO componentStateDAO = mock(ComponentStateDAO.class);
        final DtoFactory dtoFactory = mock(DtoFactory.class);
        serviceFacade.setConnectorDAO(connectorDAO);
        serviceFacade.setComponentStateDAO(componentStateDAO);
        serviceFacade.setDtoFactory(dtoFactory);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);
        final ControllerServiceNode controllerServiceNode = mock(ControllerServiceNode.class);
        final ControllerService controllerService = mock(ControllerService.class);
        final StateMap localStateMap = mock(StateMap.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findControllerService(controllerServiceId, false, true)).thenReturn(controllerServiceNode);
        when(controllerServiceNode.getControllerServiceImplementation()).thenReturn(controllerService);
        when(componentStateDAO.getState(controllerServiceNode, Scope.LOCAL)).thenReturn(localStateMap);

        final ComponentStateDTO expectedDto = new ComponentStateDTO();
        expectedDto.setComponentId(controllerServiceId);
        when(dtoFactory.createComponentStateDTO(eq(controllerServiceId), eq(controllerService.getClass()), eq(localStateMap), any())).thenReturn(expectedDto);

        final ComponentStateDTO result = serviceFacade.getConnectorControllerServiceState(connectorId, controllerServiceId);

        assertNotNull(result);
        assertEquals(controllerServiceId, result.getComponentId());
        verify(connectorDAO).getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY);
        verify(managedProcessGroup).findControllerService(controllerServiceId, false, true);
        verify(componentStateDAO).getState(controllerServiceNode, Scope.LOCAL);
    }

    @Test
    public void testGetConnectorControllerServiceStateNotFound() {
        final String connectorId = "connector-id";
        final String controllerServiceId = "non-existent-controller-service-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findControllerService(controllerServiceId, false, true)).thenReturn(null);

        assertThrows(ResourceNotFoundException.class, () -> serviceFacade.getConnectorControllerServiceState(connectorId, controllerServiceId));
    }

    @Test
    public void testVerifyCanClearConnectorControllerServiceState() {
        final String connectorId = "connector-id";
        final String controllerServiceId = "controller-service-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);
        final ControllerServiceNode controllerServiceNode = mock(ControllerServiceNode.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findControllerService(controllerServiceId, false, true)).thenReturn(controllerServiceNode);

        serviceFacade.verifyCanClearConnectorControllerServiceState(connectorId, controllerServiceId);

        verify(controllerServiceNode).verifyCanClearState();
    }

    @Test
    public void testClearConnectorControllerServiceState() {
        final String connectorId = "connector-id";
        final String controllerServiceId = "controller-service-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        final ComponentStateDAO componentStateDAO = mock(ComponentStateDAO.class);
        final DtoFactory dtoFactory = mock(DtoFactory.class);
        serviceFacade.setConnectorDAO(connectorDAO);
        serviceFacade.setComponentStateDAO(componentStateDAO);
        serviceFacade.setDtoFactory(dtoFactory);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);
        final ControllerServiceNode controllerServiceNode = mock(ControllerServiceNode.class);
        final ControllerService controllerService = mock(ControllerService.class);
        final StateMap localStateMap = mock(StateMap.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findControllerService(controllerServiceId, false, true)).thenReturn(controllerServiceNode);
        when(controllerServiceNode.getControllerServiceImplementation()).thenReturn(controllerService);
        when(componentStateDAO.getState(controllerServiceNode, Scope.LOCAL)).thenReturn(localStateMap);

        final ComponentStateDTO expectedDto = new ComponentStateDTO();
        expectedDto.setComponentId(controllerServiceId);
        when(dtoFactory.createComponentStateDTO(eq(controllerServiceId), eq(controllerService.getClass()), eq(localStateMap), any())).thenReturn(expectedDto);

        final ComponentStateDTO result = serviceFacade.clearConnectorControllerServiceState(connectorId, controllerServiceId, null);

        assertNotNull(result);
        assertEquals(controllerServiceId, result.getComponentId());
        verify(componentStateDAO).clearState(controllerServiceNode, null);
    }

    @Test
    public void testVerifyUpdateConnectorSkipsReloadVerificationWhenBundleUnchanged() {
        final String connectorId = "connector-id";
        final String type = "org.apache.nifi.connectors.TestConnector";
        final BundleCoordinate coordinate = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "1.0.0");

        final ConnectorNode connectorNode = configureConnectorForBundleUpdate(connectorId, type, coordinate, coordinate);
        doThrow(new IllegalStateException("Connector cannot be reloaded in its current state")).when(connectorNode).verifyCanReload();

        final ConnectorDTO connectorDTO = new ConnectorDTO();
        connectorDTO.setId(connectorId);
        connectorDTO.setName("Renamed Connector");
        connectorDTO.setBundle(new BundleDTO(coordinate.getGroup(), coordinate.getId(), coordinate.getVersion()));

        serviceFacade.verifyUpdateConnector(connectorDTO);

        verify(connectorNode, never()).verifyCanReload();
        verify(connectorNode, never()).verifyCanUpdateBundle(any());
    }

    @Test
    public void testVerifyUpdateConnectorRejectsRenameWhileUpdating() {
        final String connectorId = "connector-id";
        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getCurrentState()).thenReturn(ConnectorState.UPDATING);

        final ConnectorDTO connectorDTO = new ConnectorDTO();
        connectorDTO.setId(connectorId);
        connectorDTO.setName("Renamed Connector");
        doThrow(new IllegalStateException("update in progress")).when(connectorDAO).verifyUpdateConnector(connectorDTO);

        assertThrows(IllegalStateException.class, () -> serviceFacade.verifyUpdateConnector(connectorDTO));
    }

    @Test
    public void testVerifyUpdateConnectorRequiresReloadVerificationWhenBundleChanges() {
        final String connectorId = "connector-id";
        final String type = "org.apache.nifi.connectors.TestConnector";
        final BundleCoordinate existingCoordinate = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "1.0.0");
        final BundleCoordinate incomingCoordinate = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "2.0.0");

        final ConnectorNode connectorNode = configureConnectorForBundleUpdate(connectorId, type, existingCoordinate, incomingCoordinate);

        final ConnectorDTO connectorDTO = new ConnectorDTO();
        connectorDTO.setId(connectorId);
        connectorDTO.setBundle(new BundleDTO(incomingCoordinate.getGroup(), incomingCoordinate.getId(), incomingCoordinate.getVersion()));

        serviceFacade.verifyUpdateConnector(connectorDTO);

        verify(connectorNode).verifyCanUpdateBundle(incomingCoordinate);
        verify(connectorNode).verifyCanReload();
    }

    @Test
    public void testVerifyUpdateConnectorRejectsVersionChangeWithUnconnectedNode() {
        final String connectorId = "connector-id";
        final BundleCoordinate existingCoordinate = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "1.0.0");
        final BundleCoordinate incomingCoordinate = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "2.0.0");
        final ConnectorNode connectorNode = configureConnectorForBundleUpdate(connectorId, "org.apache.nifi.connectors.TestConnector", existingCoordinate, incomingCoordinate);
        final NodeIdentifier unconnectedNode = configureClusterWithUnconnectedNode();

        final ConnectorDTO connectorDTO = new ConnectorDTO();
        connectorDTO.setId(connectorId);
        connectorDTO.setBundle(new BundleDTO(incomingCoordinate.getGroup(), incomingCoordinate.getId(), incomingCoordinate.getVersion()));

        final IllegalStateException exception = assertThrows(IllegalStateException.class, () -> serviceFacade.verifyUpdateConnector(connectorDTO));

        assertTrue(exception.getMessage().contains(unconnectedNode.toString()));
        verify(connectorNode, never()).verifyCanReload();
    }

    @Test
    public void testVerifyUpdateConnectorRejectsVersionChangeOnDisconnectedLocalNode() {
        final String connectorId = "connector-id";
        final BundleCoordinate existingCoordinate = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "1.0.0");
        final BundleCoordinate incomingCoordinate = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "2.0.0");
        configureConnectorForBundleUpdate(connectorId, "org.apache.nifi.connectors.TestConnector", existingCoordinate, incomingCoordinate);
        final ClusterCoordinator clusterCoordinator = mock(ClusterCoordinator.class);
        when(clusterCoordinator.isConnected()).thenReturn(false);
        when(clusterCoordinator.getConnectionStates()).thenReturn(Map.of());
        serviceFacade.setClusterCoordinator(clusterCoordinator);

        final ConnectorDTO connectorDTO = new ConnectorDTO();
        connectorDTO.setId(connectorId);
        connectorDTO.setBundle(new BundleDTO(incomingCoordinate.getGroup(), incomingCoordinate.getId(), incomingCoordinate.getVersion()));

        assertThrows(IllegalStateException.class, () -> serviceFacade.verifyUpdateConnector(connectorDTO));
    }

    @Test
    public void testVerifyUpdateConnectorRejectsMismatchedExpectedBundle() {
        final BundleCoordinate loadedCoordinate = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "1.0.0");
        final BundleCoordinate expectedCoordinate = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "2.0.0");
        final StartRequest startRequest = configureStartRequest(loadedCoordinate, expectedCoordinate);
        startRequest.connectorDTO().setExpectedBundle(new BundleDTO(expectedCoordinate.getGroup(), expectedCoordinate.getId(), expectedCoordinate.getVersion()));

        final IllegalStateException exception = assertThrows(IllegalStateException.class, () -> serviceFacade.verifyUpdateConnector(startRequest.connectorDTO()));

        assertTrue(exception.getMessage().contains(loadedCoordinate.toString()));
        assertTrue(exception.getMessage().contains(expectedCoordinate.toString()));
        verify(startRequest.connectorNode(), never()).verifyCanStart();
    }

    @Test
    public void testVerifyUpdateConnectorAcceptsMatchingExpectedBundle() {
        final BundleCoordinate coordinate = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "1.0.0");
        final StartRequest startRequest = configureStartRequest(coordinate, coordinate);
        startRequest.connectorDTO().setExpectedBundle(new BundleDTO(coordinate.getGroup(), coordinate.getId(), coordinate.getVersion()));

        serviceFacade.verifyUpdateConnector(startRequest.connectorDTO());

        verify(startRequest.connectorNode()).verifyCanStart();
    }

    @Test
    public void testVerifyUpdateConnectorAllowsMissingExpectedBundle() {
        final BundleCoordinate coordinate = new BundleCoordinate("org.apache.nifi", "nifi-test-nar", "1.0.0");
        final StartRequest startRequest = configureStartRequest(coordinate, coordinate);

        serviceFacade.verifyUpdateConnector(startRequest.connectorDTO());

        verify(startRequest.connectorNode()).verifyCanStart();
    }

    private record StartRequest(ConnectorNode connectorNode, ConnectorDTO connectorDTO) {
    }

    private StartRequest configureStartRequest(final BundleCoordinate loadedCoordinate, final BundleCoordinate availableCoordinate) {
        final String connectorId = "connector-id";
        final ConnectorNode connectorNode = configureConnectorForBundleUpdate(connectorId, "org.apache.nifi.connectors.TestConnector", loadedCoordinate, availableCoordinate);

        final ConnectorDTO connectorDTO = new ConnectorDTO();
        connectorDTO.setId(connectorId);
        connectorDTO.setState(ScheduledState.RUNNING.name());
        return new StartRequest(connectorNode, connectorDTO);
    }

    private NodeIdentifier configureClusterWithUnconnectedNode() {
        final NodeIdentifier connectedNode = new NodeIdentifier("node-1", "node-1.example.com", 8443, "node-1.example.com", 9999, null, null, null, false);
        final NodeIdentifier unconnectedNode = new NodeIdentifier("node-2", "node-2.example.com", 8443, "node-2.example.com", 9999, null, null, null, false);
        final ClusterCoordinator clusterCoordinator = mock(ClusterCoordinator.class);
        when(clusterCoordinator.isConnected()).thenReturn(true);
        when(clusterCoordinator.getConnectionStates()).thenReturn(Map.of(
            NodeConnectionState.CONNECTED, List.of(connectedNode),
            NodeConnectionState.DISCONNECTED, List.of(unconnectedNode)));
        serviceFacade.setClusterCoordinator(clusterCoordinator);
        return unconnectedNode;
    }

    @Test
    public void testGetConnectorClusterNodeRequest() {
        final String connectorId = "connector-id";
        final String managedGroupId = "managed-group-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        final DtoFactory dtoFactory = mock(DtoFactory.class);
        final RevisionManager revisionManager = mock(RevisionManager.class);
        final ControllerFacade controllerFacade = mock(ControllerFacade.class);
        serviceFacade.setConnectorDAO(connectorDAO);
        serviceFacade.setDtoFactory(dtoFactory);
        serviceFacade.setRevisionManager(revisionManager);
        serviceFacade.setEntityFactory(new EntityFactory());
        serviceFacade.setControllerFacade(controllerFacade);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);
        when(connectorNode.getIdentifier()).thenReturn(connectorId);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.getIdentifier()).thenReturn(managedGroupId);
        when(connectorDAO.getConnector(connectorId)).thenReturn(connectorNode);

        final ProcessGroupStatus managedGroupStatus = new ProcessGroupStatus();
        when(controllerFacade.getProcessGroupStatus(managedGroupId)).thenReturn(managedGroupStatus);

        final ConnectorDTO connectorDTO = new ConnectorDTO();
        connectorDTO.setId(connectorId);
        connectorDTO.setState("RUNNING");
        when(dtoFactory.createConnectorDto(connectorNode)).thenReturn(connectorDTO);
        when(dtoFactory.createConnectorStatusDto(connectorNode, managedGroupStatus)).thenReturn(null);

        final RevisionDTO revisionDTO = new RevisionDTO();
        when(dtoFactory.createRevisionDTO(any(Revision.class))).thenReturn(revisionDTO);
        when(revisionManager.getRevision(connectorId)).thenReturn(new Revision(1L, null, connectorId));

        final ConnectorEntity entity = serviceFacade.getConnector(connectorId, true);

        assertNotNull(entity);
        assertNotNull(entity.getPermissions());
        assertTrue(entity.getPermissions().getCanRead());
        assertFalse(entity.getPermissions().getCanWrite());
        assertNotNull(entity.getComponent(), "Component should be populated when clusterNodeRequest is true");
        assertEquals("RUNNING", entity.getComponent().getState());
    }

    @Test
    public void testGetConnectorParameterContextReturnsEntityWhenContextBound() {
        final String connectorId = "connector-id";
        final String processGroupId = "process-group-id";
        final String parameterContextId = "parameter-context-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        final DtoFactory dtoFactory = mock(DtoFactory.class);
        final RevisionManager revisionManager = mock(RevisionManager.class);
        final EntityFactory entityFactory = new EntityFactory();
        serviceFacade.setConnectorDAO(connectorDAO);
        serviceFacade.setDtoFactory(dtoFactory);
        serviceFacade.setRevisionManager(revisionManager);
        serviceFacade.setEntityFactory(entityFactory);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);
        final ProcessGroup targetProcessGroup = mock(ProcessGroup.class);
        final ParameterContext parameterContext = mock(ParameterContext.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findProcessGroup(processGroupId)).thenReturn(targetProcessGroup);
        when(targetProcessGroup.getParameterContext()).thenReturn(parameterContext);
        when(parameterContext.getIdentifier()).thenReturn(parameterContextId);

        final ParameterContextDTO parameterContextDto = new ParameterContextDTO();
        parameterContextDto.setId(parameterContextId);
        parameterContextDto.setName("context-name");
        when(dtoFactory.createParameterContextDto(eq(parameterContext), eq(revisionManager), eq(true), any(ParameterContextLookup.class)))
                .thenReturn(parameterContextDto);
        when(dtoFactory.createPermissionsDto(eq(parameterContext), any())).thenReturn(null);
        when(dtoFactory.createRevisionDTO(any(Revision.class))).thenReturn(new RevisionDTO());
        when(revisionManager.getRevision(parameterContextId)).thenReturn(new Revision(1L, null, parameterContextId));

        final ParameterContextEntity entity = serviceFacade.getConnectorParameterContext(connectorId, processGroupId);

        assertNotNull(entity);
        assertEquals(parameterContextId, entity.getId());

        final ArgumentCaptor<ParameterContextLookup> lookupCaptor = ArgumentCaptor.forClass(ParameterContextLookup.class);
        verify(dtoFactory).createParameterContextDto(eq(parameterContext), eq(revisionManager), eq(true), lookupCaptor.capture());
        assertNotNull(lookupCaptor.getValue());
        assertNull(lookupCaptor.getValue().getParameterContext("any-id"));
        assertFalse(lookupCaptor.getValue().hasParameterContext("any-id"));
    }

    @Test
    public void testGetConnectorParameterContextReturnsNullWhenNoBoundContext() {
        final String connectorId = "connector-id";
        final String processGroupId = "process-group-id";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        final DtoFactory dtoFactory = mock(DtoFactory.class);
        serviceFacade.setConnectorDAO(connectorDAO);
        serviceFacade.setDtoFactory(dtoFactory);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);
        final ProcessGroup targetProcessGroup = mock(ProcessGroup.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findProcessGroup(processGroupId)).thenReturn(targetProcessGroup);
        when(targetProcessGroup.getParameterContext()).thenReturn(null);

        final ParameterContextEntity entity = serviceFacade.getConnectorParameterContext(connectorId, processGroupId);

        assertNull(entity);
        verifyNoInteractions(dtoFactory);
    }

    @Test
    public void testGetComponentsAffectedByParameterContextUpdateTwicePreservesParameterProvenanceAndDetectsAliasChanges() {
        final String targetContextId = "target-context";
        final String inheritedContextId = "inherited-context";
        final String inheritedParameterName = "inherited-provider-param";
        final String inheritedParameterValue = "provider-value";
        final String aliasParameterName = "alias-param";
        final String aliasParameterValue = "#{" + inheritedParameterName + "}";
        final String processorId = "processor-id";

        final ParameterDescriptor inheritedDescriptor = new ParameterDescriptor.Builder().name(inheritedParameterName).build();
        final Parameter inheritedParameter = new Parameter.Builder()
                .descriptor(inheritedDescriptor)
                .value(inheritedParameterValue)
                .provided(true)
                .parameterContextId(inheritedContextId)
                .build();
        final ParameterDescriptor aliasDescriptor = new ParameterDescriptor.Builder().name(aliasParameterName).build();
        final Parameter aliasParameter = new Parameter.Builder()
                .descriptor(aliasDescriptor)
                .value(aliasParameterValue)
                .parameterContextId(targetContextId)
                .build();
        final Parameter resolvedAliasParameter = new Parameter.Builder()
                .fromParameter(aliasParameter)
                .value(inheritedParameterValue)
                .build();

        final ParameterContext targetContext = mock(ParameterContext.class);
        when(targetContext.getIdentifier()).thenReturn(targetContextId);
        when(targetContext.getName()).thenReturn("Target Context");
        when(targetContext.getParameters()).thenReturn(Map.of(aliasDescriptor, aliasParameter));
        when(targetContext.getParameterReferenceManager()).thenReturn(ParameterReferenceManager.EMPTY);

        final ParameterContext inheritedContext = mock(ParameterContext.class);
        when(inheritedContext.getIdentifier()).thenReturn(inheritedContextId);
        when(inheritedContext.getName()).thenReturn("Inherited Context");
        when(inheritedContext.getInheritedParameterContexts()).thenReturn(List.of());

        final ParameterContextDAO parameterContextDAO = mock(ParameterContextDAO.class);
        when(parameterContextDAO.getParameterContext(targetContextId)).thenReturn(targetContext);
        when(parameterContextDAO.getParameterContext(inheritedContextId)).thenReturn(inheritedContext);
        when(parameterContextDAO.hasParameterContext(inheritedContextId)).thenReturn(true);
        when(parameterContextDAO.getParameters(any(ParameterContextDTO.class), same(targetContext))).thenReturn(Map.of());
        when(parameterContextDAO.getInheritedParameterContexts(any(ParameterContextDTO.class))).thenReturn(List.of(inheritedContext));
        when(targetContext.getEffectiveParameterUpdates(anyMap(), eq(List.of(inheritedContext))))
                .thenReturn(Map.of(inheritedParameterName, inheritedParameter, aliasParameterName, resolvedAliasParameter));

        final ProcessorNode processorNode = mock(ProcessorNode.class);
        when(processorNode.isRunning()).thenReturn(true);
        when(processorNode.getReferencedParameterNames()).thenReturn(Set.of(aliasParameterName));
        when(processorNode.getIdentifier()).thenReturn(processorId);
        when(processorNode.getName()).thenReturn("Processor");
        when(processorNode.getProcessGroupIdentifier()).thenReturn("group-id");
        when(processorNode.getDesiredState()).thenReturn(ScheduledState.STOPPED);
        when(processorNode.getActiveThreadCount()).thenReturn(0);
        when(processorNode.getValidationErrors()).thenReturn(List.of());

        final ProcessGroup referencingGroup = mock(ProcessGroup.class);
        when(referencingGroup.getParameterContext()).thenReturn(targetContext);
        when(referencingGroup.getProcessors()).thenReturn(List.of(processorNode));
        when(referencingGroup.getControllerServices(false)).thenReturn(Set.of());
        when(referencingGroup.getExecutionEngine()).thenReturn(null);
        when(referencingGroup.getParent()).thenReturn(null);
        when(referencingGroup.getIdentifier()).thenReturn("group-id");
        when(referencingGroup.getName()).thenReturn("Group");
        when(referencingGroup.isAuthorized(any(), any(), any())).thenReturn(false);
        when(processorNode.getProcessGroup()).thenReturn(referencingGroup);

        final ProcessGroup rootGroup = mock(ProcessGroup.class);
        when(processGroupDAO.getProcessGroup("root")).thenReturn(rootGroup);
        when(rootGroup.findAllProcessGroups(any())).thenAnswer(invocation -> {
            final java.util.function.Predicate<ProcessGroup> predicate = invocation.getArgument(0);
            return predicate.test(referencingGroup) ? List.of(referencingGroup) : List.of();
        });

        final ParameterContextReferenceDTO inheritedReference = new ParameterContextReferenceDTO();
        inheritedReference.setId(inheritedContextId);
        inheritedReference.setName("Inherited Context");

        final ParameterContextReferenceEntity inheritedReferenceEntity = new ParameterContextReferenceEntity();
        inheritedReferenceEntity.setId(inheritedContextId);
        inheritedReferenceEntity.setComponent(inheritedReference);

        final ParameterContextDTO parameterContextDto = new ParameterContextDTO();
        parameterContextDto.setId(targetContextId);
        parameterContextDto.setName("Target Context");
        parameterContextDto.setParameters(new HashSet<>());
        parameterContextDto.setInheritedParameterContexts(List.of(inheritedReferenceEntity));

        serviceFacade.setParameterContextDAO(parameterContextDAO);
        serviceFacade.setRevisionManager(new NaiveRevisionManager());
        final MockTestBulletinRepository bulletinRepository = new MockTestBulletinRepository();
        serviceFacade.setBulletinRepository(bulletinRepository);
        final DtoFactory dtoFactory = new DtoFactory();
        dtoFactory.setEntityFactory(new EntityFactory());
        final BulletinRepository dtoBulletinRepository = mock(BulletinRepository.class);
        when(dtoBulletinRepository.findBulletinsForSource(anyString(), anyString())).thenReturn(List.of());
        dtoFactory.setBulletinRepository(dtoBulletinRepository);
        serviceFacade.setDtoFactory(dtoFactory);

        final Set<AffectedComponentEntity> firstAffected = serviceFacade.getComponentsAffectedByParameterContextUpdate(List.of(parameterContextDto));
        assertEquals(1, firstAffected.size());
        assertEquals(processorId, firstAffected.iterator().next().getId());

        final Map<String, ParameterDTO> firstPassParameters = parameterContextDto.getParameters().stream()
                .map(ParameterEntity::getParameter)
                .collect(Collectors.toMap(ParameterDTO::getName, Function.identity()));
        final ParameterDTO firstPassParameter = firstPassParameters.get(inheritedParameterName);
        assertEquals(inheritedParameterName, firstPassParameter.getName());
        assertTrue(firstPassParameter.getInherited());
        assertTrue(firstPassParameter.getProvided());
        assertEquals(inheritedContextId, firstPassParameter.getParameterContext().getId());
        assertEquals(inheritedParameterValue, firstPassParameter.getValue());
        assertEquals(1, firstPassParameter.getReferencingComponents().size());
        assertFalse(firstPassParameters.containsKey(aliasParameterName));

        final Set<AffectedComponentEntity> secondAffected = serviceFacade.getComponentsAffectedByParameterContextUpdate(List.of(parameterContextDto));
        assertEquals(1, secondAffected.size());
        assertEquals(processorId, secondAffected.iterator().next().getId());

        final Map<String, ParameterDTO> secondPassParameters = parameterContextDto.getParameters().stream()
                .map(ParameterEntity::getParameter)
                .collect(Collectors.toMap(ParameterDTO::getName, Function.identity()));
        final ParameterDTO secondPassParameter = secondPassParameters.get(inheritedParameterName);
        assertEquals(inheritedParameterName, secondPassParameter.getName());
        assertTrue(secondPassParameter.getInherited());
        assertTrue(secondPassParameter.getProvided());
        assertEquals(inheritedContextId, secondPassParameter.getParameterContext().getId());
        assertEquals(inheritedParameterValue, secondPassParameter.getValue());
        assertEquals(1, secondPassParameter.getReferencingComponents().size());
        assertEquals(processorId, secondPassParameter.getReferencingComponents().iterator().next().getId());
        assertFalse(secondPassParameters.containsKey(aliasParameterName));
    }

    @Test
    public void testGetComponentsAffectedByParameterContextUpdateTwiceFallsBackWhenSourceContextDisappears() {
        final String targetContextId = "target-context";
        final String inheritedContextId = "inherited-context";
        final String inheritedParameterName = "inherited-provider-param";
        final String inheritedParameterValue = "provider-secret-value";
        final String processorId = "processor-id";

        final ParameterDescriptor inheritedDescriptor = new ParameterDescriptor.Builder().name(inheritedParameterName).build();
        final Parameter inheritedParameter = new Parameter.Builder()
                .descriptor(inheritedDescriptor)
                .value(inheritedParameterValue)
                .provided(true)
                .parameterContextId(inheritedContextId)
                .build();
        final Parameter maskedInheritedParameter = new Parameter.Builder()
                .descriptor(new ParameterDescriptor.Builder().name(inheritedParameterName).sensitive(true).build())
                .value(inheritedParameterValue)
                .provided(true)
                .parameterContextId(inheritedContextId)
                .build();

        final ParameterContext inheritedContext = mock(ParameterContext.class);
        when(inheritedContext.getIdentifier()).thenReturn(inheritedContextId);
        when(inheritedContext.getName()).thenReturn("Inherited Context");
        when(inheritedContext.getInheritedParameterContexts()).thenReturn(List.of());

        final ParameterContext targetContext = mock(ParameterContext.class);
        when(targetContext.getIdentifier()).thenReturn(targetContextId);
        when(targetContext.getName()).thenReturn("Target Context");
        when(targetContext.getParameters()).thenReturn(Map.of());
        when(targetContext.getParameterReferenceManager()).thenReturn(ParameterReferenceManager.EMPTY);
        when(targetContext.getInheritedParameterContexts()).thenReturn(List.of(inheritedContext));

        final ParameterContextDAO parameterContextDAO = mock(ParameterContextDAO.class);
        when(parameterContextDAO.getParameterContext(targetContextId)).thenReturn(targetContext);
        when(parameterContextDAO.getParameters(any(ParameterContextDTO.class), same(targetContext))).thenReturn(Map.of());
        when(parameterContextDAO.getInheritedParameterContexts(any(ParameterContextDTO.class))).thenReturn(List.of(inheritedContext));
        when(targetContext.getEffectiveParameterUpdates(anyMap(), eq(List.of(inheritedContext))))
                .thenReturn(Map.of(inheritedParameterName, inheritedParameter))
                .thenReturn(Map.of(inheritedParameterName, maskedInheritedParameter));
        when(parameterContextDAO.hasParameterContext(inheritedContextId)).thenReturn(true, true);
        when(parameterContextDAO.getParameterContext(inheritedContextId))
                .thenReturn(inheritedContext)
                .thenThrow(new ResourceNotFoundException("Source context was removed"));

        final ProcessorNode processorNode = mock(ProcessorNode.class);
        when(processorNode.isRunning()).thenReturn(true);
        when(processorNode.getReferencedParameterNames()).thenReturn(Set.of(inheritedParameterName));
        when(processorNode.getIdentifier()).thenReturn(processorId);
        when(processorNode.getName()).thenReturn("Processor");
        when(processorNode.getProcessGroupIdentifier()).thenReturn("group-id");
        when(processorNode.getDesiredState()).thenReturn(ScheduledState.STOPPED);
        when(processorNode.getActiveThreadCount()).thenReturn(0);
        when(processorNode.getValidationErrors()).thenReturn(List.of());

        final ProcessGroup referencingGroup = mock(ProcessGroup.class);
        when(referencingGroup.getParameterContext()).thenReturn(targetContext);
        when(referencingGroup.getProcessors()).thenReturn(List.of(processorNode));
        when(referencingGroup.getControllerServices(false)).thenReturn(Set.of());
        when(referencingGroup.getExecutionEngine()).thenReturn(null);
        when(referencingGroup.getParent()).thenReturn(null);
        when(referencingGroup.getIdentifier()).thenReturn("group-id");
        when(referencingGroup.getName()).thenReturn("Group");
        when(referencingGroup.isAuthorized(any(), any(), any())).thenReturn(false);
        when(processorNode.getProcessGroup()).thenReturn(referencingGroup);

        final ProcessGroup rootGroup = mock(ProcessGroup.class);
        when(processGroupDAO.getProcessGroup("root")).thenReturn(rootGroup);
        when(rootGroup.findAllProcessGroups(any())).thenAnswer(invocation -> {
            final java.util.function.Predicate<ProcessGroup> predicate = invocation.getArgument(0);
            return predicate.test(referencingGroup) ? List.of(referencingGroup) : List.of();
        });

        final ParameterContextReferenceDTO inheritedReference = new ParameterContextReferenceDTO();
        inheritedReference.setId(inheritedContextId);
        inheritedReference.setName("Inherited Context");
        final ParameterContextReferenceEntity inheritedReferenceEntity = new ParameterContextReferenceEntity();
        inheritedReferenceEntity.setId(inheritedContextId);
        inheritedReferenceEntity.setComponent(inheritedReference);

        final ParameterContextDTO parameterContextDto = new ParameterContextDTO();
        parameterContextDto.setId(targetContextId);
        parameterContextDto.setName("Target Context");
        parameterContextDto.setParameters(new HashSet<>());
        parameterContextDto.setInheritedParameterContexts(List.of(inheritedReferenceEntity));

        serviceFacade.setParameterContextDAO(parameterContextDAO);
        serviceFacade.setRevisionManager(new NaiveRevisionManager());
        final DtoFactory dtoFactory = new DtoFactory();
        dtoFactory.setEntityFactory(new EntityFactory());
        final BulletinRepository dtoBulletinRepository = mock(BulletinRepository.class);
        when(dtoBulletinRepository.findBulletinsForSource(anyString(), anyString())).thenReturn(List.of());
        dtoFactory.setBulletinRepository(dtoBulletinRepository);
        serviceFacade.setDtoFactory(dtoFactory);

        final Set<AffectedComponentEntity> firstAffected = serviceFacade.getComponentsAffectedByParameterContextUpdate(List.of(parameterContextDto));
        assertEquals(1, firstAffected.size());
        assertEquals(processorId, firstAffected.iterator().next().getId());

        final Map<String, ParameterDTO> firstPassParameters = parameterContextDto.getParameters().stream()
                .map(ParameterEntity::getParameter)
                .collect(Collectors.toMap(ParameterDTO::getName, Function.identity()));
        final ParameterDTO firstPassParameter = firstPassParameters.get(inheritedParameterName);
        assertTrue(firstPassParameter.getInherited());
        assertTrue(firstPassParameter.getProvided());
        assertEquals(inheritedContextId, firstPassParameter.getParameterContext().getId());
        assertEquals(inheritedParameterValue, firstPassParameter.getValue());

        final Set<AffectedComponentEntity> secondAffected = serviceFacade.getComponentsAffectedByParameterContextUpdate(List.of(parameterContextDto));
        assertEquals(1, secondAffected.size());
        assertEquals(processorId, secondAffected.iterator().next().getId());

        final Map<String, ParameterDTO> secondPassParameters = parameterContextDto.getParameters().stream()
                .map(ParameterEntity::getParameter)
                .collect(Collectors.toMap(ParameterDTO::getName, Function.identity()));
        final ParameterDTO secondPassParameter = secondPassParameters.get(inheritedParameterName);
        assertFalse(secondPassParameter.getInherited());
        assertTrue(secondPassParameter.getProvided());
        assertEquals(targetContextId, secondPassParameter.getParameterContext().getId());
        assertEquals(inheritedParameterValue, secondPassParameter.getValue());
        assertEquals(1, secondPassParameter.getReferencingComponents().size());
        assertEquals(processorId, secondPassParameter.getReferencingComponents().iterator().next().getId());

        verify(parameterContextDAO, times(2)).hasParameterContext(inheritedContextId);
        verify(parameterContextDAO, times(2)).getParameterContext(inheritedContextId);
    }

    @Test
    public void testGetComponentsAffectedByParameterContextUpdateDoesNotAddSensitiveLocalAliasToUpdate() {
        final String targetContextId = "target-context";
        final String inheritedContextId = "inherited-context";
        final String inheritedParameterName = "inherited-provider-param";
        final String aliasParameterName = "alias-param";

        final Parameter inheritedParameter = new Parameter.Builder()
                .name(inheritedParameterName)
                .value("provider-value")
                .provided(true)
                .parameterContextId(inheritedContextId)
                .build();
        final ParameterDescriptor aliasDescriptor = new ParameterDescriptor.Builder().name(aliasParameterName).sensitive(true).build();
        final Parameter aliasParameter = new Parameter.Builder()
                .descriptor(aliasDescriptor)
                .value("#{" + inheritedParameterName + "}")
                .parameterContextId(targetContextId)
                .build();
        final Parameter resolvedAliasParameter = new Parameter.Builder()
                .fromParameter(aliasParameter)
                .value("provider-value")
                .build();

        final ParameterContext targetContext = mock(ParameterContext.class);
        when(targetContext.getIdentifier()).thenReturn(targetContextId);
        when(targetContext.getParameters()).thenReturn(Map.of(aliasDescriptor, aliasParameter));
        when(targetContext.getParameterReferenceManager()).thenReturn(ParameterReferenceManager.EMPTY);

        final ParameterContext inheritedContext = mock(ParameterContext.class);
        when(inheritedContext.getIdentifier()).thenReturn(inheritedContextId);
        when(inheritedContext.getName()).thenReturn("Inherited Context");

        final ParameterContextDAO parameterContextDAO = mock(ParameterContextDAO.class);
        when(parameterContextDAO.getParameterContext(targetContextId)).thenReturn(targetContext);
        when(parameterContextDAO.getParameterContext(inheritedContextId)).thenReturn(inheritedContext);
        when(parameterContextDAO.getParameters(any(ParameterContextDTO.class), same(targetContext))).thenReturn(Map.of());
        when(parameterContextDAO.getInheritedParameterContexts(any(ParameterContextDTO.class))).thenReturn(List.of(inheritedContext));
        when(targetContext.getEffectiveParameterUpdates(anyMap(), eq(List.of(inheritedContext))))
                .thenReturn(Map.of(inheritedParameterName, inheritedParameter, aliasParameterName, resolvedAliasParameter));

        final ProcessGroup rootGroup = mock(ProcessGroup.class);
        when(processGroupDAO.getProcessGroup("root")).thenReturn(rootGroup);
        when(rootGroup.findAllProcessGroups(any())).thenReturn(List.of());

        final ParameterContextReferenceDTO inheritedReference = new ParameterContextReferenceDTO();
        inheritedReference.setId(inheritedContextId);
        inheritedReference.setName("Inherited Context");
        final ParameterContextReferenceEntity inheritedReferenceEntity = new ParameterContextReferenceEntity();
        inheritedReferenceEntity.setId(inheritedContextId);
        inheritedReferenceEntity.setComponent(inheritedReference);

        final ParameterContextDTO parameterContextDto = new ParameterContextDTO();
        parameterContextDto.setId(targetContextId);
        parameterContextDto.setParameters(new HashSet<>());
        parameterContextDto.setInheritedParameterContexts(List.of(inheritedReferenceEntity));

        serviceFacade.setParameterContextDAO(parameterContextDAO);
        serviceFacade.setRevisionManager(new NaiveRevisionManager());
        final DtoFactory dtoFactory = new DtoFactory();
        dtoFactory.setEntityFactory(new EntityFactory());
        serviceFacade.setDtoFactory(dtoFactory);

        serviceFacade.getComponentsAffectedByParameterContextUpdate(List.of(parameterContextDto));

        final Map<String, ParameterDTO> parameters = parameterContextDto.getParameters().stream()
                .map(ParameterEntity::getParameter)
                .collect(Collectors.toMap(ParameterDTO::getName, Function.identity()));
        assertTrue(parameters.containsKey(inheritedParameterName));
        assertFalse(parameters.containsKey(aliasParameterName));
    }

    @Test
    public void testGetConnectorParameterContextThrowsWhenProcessGroupNotFound() {
        final String connectorId = "connector-id";
        final String processGroupId = "missing-process-group";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final FrameworkFlowContext flowContext = mock(FrameworkFlowContext.class);
        final ProcessGroup managedProcessGroup = mock(ProcessGroup.class);

        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getActiveFlowContext()).thenReturn(flowContext);
        when(flowContext.getManagedProcessGroup()).thenReturn(managedProcessGroup);
        when(managedProcessGroup.findProcessGroup(processGroupId)).thenReturn(null);

        assertThrows(ResourceNotFoundException.class, () -> serviceFacade.getConnectorParameterContext(connectorId, processGroupId));
    }

    private StandardNiFiServiceFacade createBranchTestFacade(final ProcessGroupDAO branchProcessGroupDAO, final FlowRegistryDAO flowRegistryDAO,
                                                             final DtoFactory branchDtoFactory, final EntityFactory branchEntityFactory,
                                                             final FlowManager branchFlowManager) {
        final ControllerFacade branchControllerFacade = mock(ControllerFacade.class);
        lenient().when(branchControllerFacade.getFlowManager()).thenReturn(branchFlowManager);

        final RevisionManager branchRevisionManager = mock(RevisionManager.class);
        lenient().when(branchRevisionManager.updateRevision(any(RevisionClaim.class), any(NiFiUser.class), any(UpdateRevisionTask.class)))
                .thenAnswer(invocation -> {
                    final UpdateRevisionTask<?> task = invocation.getArgument(2);
                    return task.update();
                });
        lenient().when(branchRevisionManager.getRevision(anyString())).thenAnswer(invocation -> {
            final String componentId = invocation.getArgument(0, String.class);
            return new Revision(1L, "client-1", componentId);
        });

        final StandardNiFiServiceFacade facade = new StandardNiFiServiceFacade();
        facade.setProcessGroupDAO(branchProcessGroupDAO);
        facade.setFlowRegistryDAO(flowRegistryDAO);
        facade.setDtoFactory(branchDtoFactory);
        facade.setEntityFactory(branchEntityFactory);
        facade.setControllerFacade(branchControllerFacade);
        facade.setRevisionManager(branchRevisionManager);

        final NiFiUser user = new StandardNiFiUser.Builder().identity("unit-test").build();
        final TestingAuthenticationToken authenticationToken = new TestingAuthenticationToken(new NiFiUserDetails(user), null);
        SecurityContextHolder.getContext().setAuthentication(authenticationToken);

        return facade;
    }

    @Test
    public void testCreateFlowBranchSuccess() throws IOException, FlowRegistryException {
        final ProcessGroupDAO branchProcessGroupDAO = mock(ProcessGroupDAO.class);
        final FlowRegistryDAO flowRegistryDAO = mock(FlowRegistryDAO.class);
        final DtoFactory branchDtoFactory = mock(DtoFactory.class);
        final EntityFactory branchEntityFactory = mock(EntityFactory.class);
        final FlowManager branchFlowManager = mock(FlowManager.class);
        lenient().when(branchFlowManager.getFlowRegistryClient(anyString())).thenReturn(null);

        final StandardNiFiServiceFacade facade = createBranchTestFacade(branchProcessGroupDAO, flowRegistryDAO, branchDtoFactory, branchEntityFactory, branchFlowManager);
        final Revision revision = new Revision(1L, "client-1", "pg-1");

        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(branchProcessGroupDAO.getProcessGroup("pg-1")).thenReturn(processGroup);

        final VersionControlInformation versionControlInformation = mock(VersionControlInformation.class);
        when(processGroup.getVersionControlInformation()).thenReturn(versionControlInformation);
        when(versionControlInformation.getRegistryIdentifier()).thenReturn("registry-1");
        when(versionControlInformation.getBranch()).thenReturn("main");
        when(versionControlInformation.getBucketIdentifier()).thenReturn("bucket-1");
        when(versionControlInformation.getFlowIdentifier()).thenReturn("flow-1");
        when(versionControlInformation.getFlowDescription()).thenReturn("desc");
        when(versionControlInformation.getFlowName()).thenReturn("name");
        when(versionControlInformation.getStorageLocation()).thenReturn("loc");
        when(versionControlInformation.getVersion()).thenReturn("1");

        final VersionedFlowStatus flowStatus = mock(VersionedFlowStatus.class);
        when(versionControlInformation.getStatus()).thenReturn(flowStatus);
        when(flowStatus.getState()).thenReturn(VersionedFlowState.LOCALLY_MODIFIED_AND_STALE);
        when(flowStatus.getStateExplanation()).thenReturn("Up to date");

        when(branchProcessGroupDAO.updateVersionControlInformation(any(VersionControlInformationDTO.class), eq(Collections.emptyMap())))
                .thenReturn(processGroup);

        final VersionControlInformationDTO updatedDto = new VersionControlInformationDTO();
        updatedDto.setBranch("feature");
        updatedDto.setRegistryId("registry-1");

        final VersionControlInformationDTO refreshedDto = new VersionControlInformationDTO();
        refreshedDto.setBranch("feature");
        refreshedDto.setRegistryId("registry-1");
        refreshedDto.setState(VersionControlInformationDTO.LOCALLY_MODIFIED);
        refreshedDto.setStateExplanation("Process Group has local modifications");

        when(branchDtoFactory.createVersionControlInformationDto(processGroup)).thenReturn(updatedDto, refreshedDto);

        final VersionControlInformationEntity resultEntity = new VersionControlInformationEntity();
        resultEntity.setVersionControlInformation(refreshedDto);
        when(branchEntityFactory.createVersionControlInformationEntity(eq(refreshedDto), any(RevisionDTO.class))).thenReturn(resultEntity);
        when(branchDtoFactory.createRevisionDTO(any(FlowModification.class))).thenReturn(new RevisionDTO());

        final FlowRegistryClientNode registryClient = mock(FlowRegistryClientNode.class);
        when(branchFlowManager.getFlowRegistryClient("registry-1")).thenReturn(registryClient);
        final VersionedProcessGroup registrySnapshot = new VersionedProcessGroup();
        final RegisteredFlowSnapshot registeredFlowSnapshot = new RegisteredFlowSnapshot();
        registeredFlowSnapshot.setFlowContents(registrySnapshot);
        final FlowSnapshotContainer snapshotContainer = new FlowSnapshotContainer(registeredFlowSnapshot);
        when(registryClient.getFlowContents(any(), any(FlowVersionLocation.class), eq(false))).thenReturn(snapshotContainer);

        final VersionControlInformationEntity response = facade.createFlowBranch(revision, "pg-1", " feature ", null, null);
        assertEquals(resultEntity, response);

        final ArgumentCaptor<FlowVersionLocation> locationCaptor = ArgumentCaptor.forClass(FlowVersionLocation.class);
        verify(flowRegistryDAO).createBranchForUser(any(FlowRegistryClientUserContext.class), eq("registry-1"), locationCaptor.capture(), eq("feature"));

        final FlowVersionLocation capturedLocation = locationCaptor.getValue();
        assertEquals("main", capturedLocation.getBranch());
        assertEquals("bucket-1", capturedLocation.getBucketId());
        assertEquals("flow-1", capturedLocation.getFlowId());
        assertEquals("1", capturedLocation.getVersion());

        verify(registryClient).getFlowContents(any(), any(FlowVersionLocation.class), eq(false));
        verify(processGroup).setVersionControlInformation(argThat(vci -> vci instanceof StandardVersionControlInformation
                && vci.getFlowSnapshot() == registrySnapshot), eq(Collections.emptyMap()));
        verify(processGroup).synchronizeWithFlowRegistry(branchFlowManager);
    }

    @Test
    public void testCreateFlowBranchSameBranchRejected() {
        final ProcessGroupDAO branchProcessGroupDAO = mock(ProcessGroupDAO.class);
        final FlowRegistryDAO flowRegistryDAO = mock(FlowRegistryDAO.class);
        final FlowManager branchFlowManager = mock(FlowManager.class);
        final StandardNiFiServiceFacade facade = createBranchTestFacade(branchProcessGroupDAO, flowRegistryDAO, mock(DtoFactory.class), mock(EntityFactory.class), branchFlowManager);
        final Revision revision = new Revision(1L, "client-1", "pg-1");

        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(branchProcessGroupDAO.getProcessGroup("pg-1")).thenReturn(processGroup);

        final VersionControlInformation versionControlInformation = mock(VersionControlInformation.class);
        when(processGroup.getVersionControlInformation()).thenReturn(versionControlInformation);
        when(versionControlInformation.getBranch()).thenReturn("main");

        assertThrows(IllegalArgumentException.class, () -> facade.createFlowBranch(revision, "pg-1", "main", null, null));

        verify(flowRegistryDAO, never()).createBranchForUser(any(), any(), any(), any());
        verify(processGroup, never()).synchronizeWithFlowRegistry(any(FlowManager.class));
    }

    @Test
    public void testCreateFlowBranchUnsupportedRegistry() {
        final ProcessGroupDAO branchProcessGroupDAO = mock(ProcessGroupDAO.class);
        final FlowRegistryDAO flowRegistryDAO = mock(FlowRegistryDAO.class);
        final FlowManager branchFlowManager = mock(FlowManager.class);
        final StandardNiFiServiceFacade facade = createBranchTestFacade(branchProcessGroupDAO, flowRegistryDAO, mock(DtoFactory.class), mock(EntityFactory.class), branchFlowManager);
        final Revision revision = new Revision(1L, "client-1", "pg-1");

        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(branchProcessGroupDAO.getProcessGroup("pg-1")).thenReturn(processGroup);

        final VersionControlInformation versionControlInformation = mock(VersionControlInformation.class);
        when(processGroup.getVersionControlInformation()).thenReturn(versionControlInformation);
        when(versionControlInformation.getRegistryIdentifier()).thenReturn("registry-1");
        when(versionControlInformation.getBranch()).thenReturn("main");
        when(versionControlInformation.getBucketIdentifier()).thenReturn("bucket-1");
        when(versionControlInformation.getFlowIdentifier()).thenReturn("flow-1");
        when(versionControlInformation.getVersion()).thenReturn("1");

        doThrow(new UnsupportedOperationException("not supported"))
                .when(flowRegistryDAO)
                .createBranchForUser(any(FlowRegistryClientUserContext.class), eq("registry-1"), any(FlowVersionLocation.class), eq("feature"));

        assertThrows(IllegalArgumentException.class, () -> facade.createFlowBranch(revision, "pg-1", "feature", null, null));

        verify(processGroup, never()).synchronizeWithFlowRegistry(any(FlowManager.class));
    }

    @Test
    public void testCreateFlowBranchNotVersionControlled() {
        final ProcessGroupDAO branchProcessGroupDAO = mock(ProcessGroupDAO.class);
        final FlowRegistryDAO flowRegistryDAO = mock(FlowRegistryDAO.class);
        final FlowManager branchFlowManager = mock(FlowManager.class);
        final StandardNiFiServiceFacade facade = createBranchTestFacade(branchProcessGroupDAO, flowRegistryDAO, mock(DtoFactory.class), mock(EntityFactory.class), branchFlowManager);
        final Revision revision = new Revision(1L, "client-1", "pg-1");

        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(branchProcessGroupDAO.getProcessGroup("pg-1")).thenReturn(processGroup);
        when(processGroup.getVersionControlInformation()).thenReturn(null);

        assertThrows(IllegalStateException.class, () -> facade.createFlowBranch(revision, "pg-1", "feature", null, null));

        verify(flowRegistryDAO, never()).createBranchForUser(any(), any(), any(), any());
        verify(processGroup, never()).synchronizeWithFlowRegistry(any(FlowManager.class));
    }

    @Test
    public void testCreateFlowBranchPropagatesRegistryErrors() {
        final ProcessGroupDAO branchProcessGroupDAO = mock(ProcessGroupDAO.class);
        final FlowRegistryDAO flowRegistryDAO = mock(FlowRegistryDAO.class);
        final FlowManager branchFlowManager = mock(FlowManager.class);
        final StandardNiFiServiceFacade facade = createBranchTestFacade(branchProcessGroupDAO, flowRegistryDAO, mock(DtoFactory.class), mock(EntityFactory.class), branchFlowManager);
        final Revision revision = new Revision(1L, "client-1", "pg-1");

        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(branchProcessGroupDAO.getProcessGroup("pg-1")).thenReturn(processGroup);

        final VersionControlInformation versionControlInformation = mock(VersionControlInformation.class);
        when(processGroup.getVersionControlInformation()).thenReturn(versionControlInformation);
        when(versionControlInformation.getRegistryIdentifier()).thenReturn("registry-1");
        when(versionControlInformation.getBranch()).thenReturn("main");
        when(versionControlInformation.getBucketIdentifier()).thenReturn("bucket-1");
        when(versionControlInformation.getFlowIdentifier()).thenReturn("flow-1");
        when(versionControlInformation.getVersion()).thenReturn("1");

        final FlowRegistryException cause = new FlowRegistryException("Branch [feature] already exists");
        doThrow(new NiFiCoreException("Unable to create branch [feature] in registry with ID registry-1", cause))
                .when(flowRegistryDAO)
                .createBranchForUser(any(FlowRegistryClientUserContext.class), eq("registry-1"), any(FlowVersionLocation.class), eq("feature"));

        final NiFiCoreException exception = assertThrows(NiFiCoreException.class, () -> facade.createFlowBranch(revision, "pg-1", "feature", null, null));

        assertTrue(exception.getMessage().contains("registry-1"));
        assertTrue(exception.getMessage().contains("[feature]"));
        assertEquals(cause, exception.getCause());

        verify(processGroup, never()).synchronizeWithFlowRegistry(any(FlowManager.class));
    }

    // -----------------
    // Backlog Tests
    // -----------------

    @Test
    public void testGetProcessorBacklog() throws BacklogReportingException {
        final String processorId = "processor-backlog";
        final ProcessorDAO processorDAO = mock(ProcessorDAO.class);
        final DtoFactory dtoFactory = mock(DtoFactory.class);
        serviceFacade.setProcessorDAO(processorDAO);
        serviceFacade.setDtoFactory(dtoFactory);

        final Backlog reportedBacklog = Backlog.builder().records(42L).precision(Backlog.Precision.EXACT).build();
        when(processorDAO.getBacklog(processorId)).thenReturn(Optional.of(reportedBacklog));

        final BacklogDTO mappedDto = new BacklogDTO();
        mappedDto.setRecordCount(42L);
        mappedDto.setPrecision("EXACT");
        when(dtoFactory.createBacklogDto(reportedBacklog)).thenReturn(mappedDto);

        final BacklogEntity entity = serviceFacade.getProcessorBacklog(processorId);

        verify(processorDAO).getBacklog(processorId);
        assertNotNull(entity);
        assertNotNull(entity.getBacklog());
        assertEquals(42L, entity.getBacklog().getRecordCount());
        assertEquals("EXACT", entity.getBacklog().getPrecision());
    }

    @Test
    public void testGetProcessorBacklogMapsCaughtUpDirectly() throws BacklogReportingException {
        final String processorId = "processor-caught-up";
        final ProcessorDAO processorDAO = mock(ProcessorDAO.class);
        serviceFacade.setProcessorDAO(processorDAO);
        serviceFacade.setDtoFactory(new DtoFactory());

        final Backlog caughtUpBacklog = Backlog.caughtUp();
        when(processorDAO.getBacklog(processorId)).thenReturn(Optional.of(caughtUpBacklog));

        final BacklogEntity entity = serviceFacade.getProcessorBacklog(processorId);

        assertNotNull(entity);
        final BacklogDTO dto = entity.getBacklog();
        assertNotNull(dto);
        assertEquals(0L, dto.getFlowFileCount());
        assertEquals(0L, dto.getByteCount());
        assertEquals(0L, dto.getRecordCount());
        assertEquals("0", dto.getFormattedFlowFileCount());
        assertEquals("0 bytes", dto.getFormattedByteCount());
        assertEquals("0", dto.getFormattedRecordCount());
        assertEquals("EXACT", dto.getPrecision());
        assertNotNull(dto.getLastCaughtUp());
        assertNotNull(dto.getFormattedLastCaughtUp());
    }

    @Test
    public void testGetProcessorBacklogMapsEmptyOptionalToNullDto() throws BacklogReportingException {
        final String processorId = "processor-empty";
        final ProcessorDAO processorDAO = mock(ProcessorDAO.class);
        final DtoFactory dtoFactory = mock(DtoFactory.class);
        serviceFacade.setProcessorDAO(processorDAO);
        serviceFacade.setDtoFactory(dtoFactory);

        when(processorDAO.getBacklog(processorId)).thenReturn(Optional.empty());

        final BacklogEntity entity = serviceFacade.getProcessorBacklog(processorId);

        verify(processorDAO).getBacklog(processorId);
        assertNotNull(entity);
        assertNull(entity.getBacklog());
        verify(dtoFactory, times(0)).createBacklogDto(any(Backlog.class));
    }

    @Test
    public void testVerifyCanReportProcessorBacklogPropagatesIllegalState() {
        final String processorId = "processor-disabled";
        final ProcessorDAO processorDAO = mock(ProcessorDAO.class);
        serviceFacade.setProcessorDAO(processorDAO);

        doThrow(new IllegalStateException("Processor is disabled")).when(processorDAO).verifyReportBacklog(processorId);

        assertThrows(IllegalStateException.class, () -> serviceFacade.verifyCanReportProcessorBacklog(processorId));
    }

    @Test
    public void testGetProcessorBacklogPropagatesBacklogReportingException() throws BacklogReportingException {
        final String processorId = "processor-failure";
        final ProcessorDAO processorDAO = mock(ProcessorDAO.class);
        serviceFacade.setProcessorDAO(processorDAO);

        final BacklogReportingException failure = new BacklogReportingException("Source unreachable");
        when(processorDAO.getBacklog(processorId)).thenThrow(failure);

        final BacklogReportingException thrown = assertThrows(BacklogReportingException.class,
                () -> serviceFacade.getProcessorBacklog(processorId));
        assertEquals("Source unreachable", thrown.getMessage());
    }

    @Test
    public void testVerifyCanReportConnectorBacklogRejectsConnectorWithoutBacklogCapability() {
        final String connectorId = "connector-no-backlog";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        final Connector connector = mock(Connector.class);
        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getConnector()).thenReturn(connector);

        assertThrows(IllegalStateException.class, () -> serviceFacade.verifyCanReportConnectorBacklog(connectorId));
    }

    @Test
    public void testVerifyCanReportConnectorBacklogAcceptsBacklogReportingConnector() {
        final String connectorId = "connector-with-backlog";

        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        // The capability is declared by implementing BacklogReportingConnector, not by a flag, so
        // the mock must satisfy both Connector and BacklogReportingConnector for the instanceof
        // check to succeed.
        final Connector connector = mock(Connector.class, withSettings().extraInterfaces(BacklogReportingConnector.class));
        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getConnector()).thenReturn(connector);
        when(connectorNode.getValidationStatus()).thenReturn(ValidationStatus.VALID);
        when(connectorNode.getCurrentState()).thenReturn(ConnectorState.STOPPED);

        serviceFacade.verifyCanReportConnectorBacklog(connectorId);
    }

    @Test
    public void testVerifyDeleteAssetWithUnknownAssetIdThrowsResourceNotFound() {
        final ParameterContext parameterContext = mock(ParameterContext.class);
        final AssetManager assetManager = configureAssets(null, parameterContext);

        assertThrows(ResourceNotFoundException.class, () -> serviceFacade.verifyDeleteAsset(ASSET_PARAMETER_CONTEXT_ID, ASSET_ID));

        verify(parameterContext, never()).getParameters();
        verify(assetManager, never()).deleteAsset(anyString());
    }

    @Test
    public void testVerifyDeleteAssetOwnedByDifferentContextThrowsResourceNotFound() {
        final Asset asset = createAsset(ASSET_ID, OTHER_PARAMETER_CONTEXT_ID);
        final ParameterContext parameterContext = mock(ParameterContext.class);
        final AssetManager assetManager = configureAssets(asset, parameterContext);

        assertThrows(ResourceNotFoundException.class, () -> serviceFacade.verifyDeleteAsset(ASSET_PARAMETER_CONTEXT_ID, ASSET_ID));

        verify(parameterContext, never()).getParameters();
        verify(assetManager, never()).deleteAsset(anyString());
    }

    @Test
    public void testVerifyDeleteAssetOwnedByContextWithNoReferencesSucceeds() {
        final Asset asset = createAsset(ASSET_ID, ASSET_PARAMETER_CONTEXT_ID);
        final ParameterContext parameterContext = mock(ParameterContext.class);
        when(parameterContext.getParameters()).thenReturn(Map.of());
        configureAssets(asset, parameterContext);

        serviceFacade.verifyDeleteAsset(ASSET_PARAMETER_CONTEXT_ID, ASSET_ID);
    }

    @Test
    public void testVerifyDeleteAssetOwnedByContextThrowsWhenReferencedByParameter() {
        final Asset asset = createAsset(ASSET_ID, ASSET_PARAMETER_CONTEXT_ID);
        final ParameterDescriptor descriptor = new ParameterDescriptor.Builder().name(REFERENCING_PARAMETER_NAME).build();
        final Parameter parameter = new Parameter.Builder().descriptor(descriptor).referencedAssets(List.of(asset)).build();
        final ParameterContext parameterContext = mock(ParameterContext.class);
        when(parameterContext.getParameters()).thenReturn(Map.of(descriptor, parameter));
        final AssetManager assetManager = configureAssets(asset, parameterContext);

        final IllegalStateException exception = assertThrows(IllegalStateException.class,
                () -> serviceFacade.verifyDeleteAsset(ASSET_PARAMETER_CONTEXT_ID, ASSET_ID));
        assertTrue(exception.getMessage().contains(REFERENCING_PARAMETER_NAME));

        verify(assetManager, never()).deleteAsset(anyString());
    }

    @Test
    public void testDeleteAssetOwnedByDifferentContextDoesNotRemoveAsset() {
        final Asset asset = createAsset(ASSET_ID, OTHER_PARAMETER_CONTEXT_ID);
        final AssetManager assetManager = configureAssets(asset, mock(ParameterContext.class));

        assertThrows(ResourceNotFoundException.class, () -> serviceFacade.deleteAsset(ASSET_PARAMETER_CONTEXT_ID, ASSET_ID));

        verify(assetManager, never()).deleteAsset(anyString());
    }

    @Test
    public void testDeleteAssetOwnedByContextRemovesAsset() {
        final Asset asset = createAsset(ASSET_ID, ASSET_PARAMETER_CONTEXT_ID);
        when(asset.getDigest()).thenReturn(Optional.empty());
        final ParameterContext parameterContext = mock(ParameterContext.class);
        when(parameterContext.getParameters()).thenReturn(Map.of());
        final AssetManager assetManager = configureAssets(asset, parameterContext);

        final AssetEntity assetEntity = serviceFacade.deleteAsset(ASSET_PARAMETER_CONTEXT_ID, ASSET_ID);

        assertNotNull(assetEntity);
        assertEquals(ASSET_ID, assetEntity.getAsset().getId());
        verify(assetManager).deleteAsset(ASSET_ID);
    }

    @Test
    public void testFindSourceComponentIdsIncludesProcessorWithNoIncomingConnections() {
        final ProcessorNode processor = sourceProcessor("source-processor");
        final ProcessGroup group = sourceProcessGroup(List.of(processor), List.of(), List.of());

        assertEquals(Set.of("source-processor"), serviceFacade.findSourceComponentIds(group));
    }

    @Test
    public void testFindSourceComponentIdsIncludesProcessorWithSelfLoop() {
        final ProcessorNode processor = sourceProcessor("self-loop-processor");
        final Connection selfLoop = connectionFrom(processor);
        when(processor.getIncomingConnections()).thenReturn(List.of(selfLoop));
        final ProcessGroup group = sourceProcessGroup(List.of(processor), List.of(), List.of());

        assertEquals(Set.of("self-loop-processor"), serviceFacade.findSourceComponentIds(group));
    }

    @Test
    public void testFindSourceComponentIdsExcludesProcessorWithIncomingConnectionFromOtherComponent() {
        final ProcessorNode upstream = sourceProcessor("upstream");
        final ProcessorNode downstream = sourceProcessor("downstream");
        final Connection incomingConnection = connectionFrom(upstream);
        when(downstream.getIncomingConnections()).thenReturn(List.of(incomingConnection));
        final ProcessGroup group = sourceProcessGroup(List.of(upstream, downstream), List.of(), List.of());

        assertEquals(Set.of("upstream"), serviceFacade.findSourceComponentIds(group));
    }

    @Test
    public void testFindSourceComponentIdsIncludesNestedProcessGroupProcessors() {
        final ProcessorNode parentSource = sourceProcessor("parent-source");
        final ProcessorNode nestedSource = sourceProcessor("nested-source");
        final ProcessGroup group = sourceProcessGroup(List.of(parentSource, nestedSource), List.of(), List.of());

        assertEquals(Set.of("parent-source", "nested-source"), serviceFacade.findSourceComponentIds(group));
    }

    @Test
    public void testFindSourceComponentIdsExcludesSourcesInStatelessProcessGroups() {
        final ProcessorNode statelessProcessor = sourceProcessor("stateless-processor");
        final RemoteGroupPort statelessRemoteOutput = remotePort("stateless-remote-output");
        final RemoteProcessGroup statelessRemoteProcessGroup = mock(RemoteProcessGroup.class);
        when(statelessRemoteProcessGroup.getOutputPorts()).thenReturn(Set.of(statelessRemoteOutput));
        final PublicPort statelessPublicInput = sourcePublicPort("stateless-public-input");
        final ProcessGroup group = sourceProcessGroup(
                List.of(statelessProcessor),
                List.of(statelessRemoteProcessGroup),
                List.of(statelessPublicInput)
        );
        final ProcessGroup statelessGroup = mock(ProcessGroup.class);
        when(statelessGroup.resolveExecutionEngine()).thenReturn(ExecutionEngine.STATELESS);
        when(statelessProcessor.getProcessGroup()).thenReturn(statelessGroup);
        when(statelessRemoteProcessGroup.getProcessGroup()).thenReturn(statelessGroup);
        when(statelessPublicInput.getProcessGroup()).thenReturn(statelessGroup);

        assertTrue(serviceFacade.findSourceComponentIds(group).isEmpty());
    }

    @Test
    public void testVerifyStopSourcesRejectsStatelessProcessGroup() {
        final ProcessGroup group = mock(ProcessGroup.class);
        when(group.resolveExecutionEngine()).thenReturn(ExecutionEngine.STATELESS);
        when(processGroupDAO.getProcessGroup("stateless-group")).thenReturn(group);

        assertThrows(IllegalStateException.class, () -> serviceFacade.verifyStopSources("stateless-group"));
    }

    @Test
    public void testVerifyStopSourcesAllowsStandardProcessGroup() {
        final ProcessGroup group = mock(ProcessGroup.class);
        when(group.resolveExecutionEngine()).thenReturn(ExecutionEngine.STANDARD);
        when(processGroupDAO.getProcessGroup("standard-group")).thenReturn(group);

        serviceFacade.verifyStopSources("standard-group");
    }

    @Test
    public void testVerifyStopSourcesAllowsMatchingSourceComponents() {
        final ProcessorNode sourceProcessor = sourceProcessor("source-processor");
        final ProcessGroup group = sourceProcessGroup(List.of(sourceProcessor), List.of(), List.of());
        when(processGroupDAO.getProcessGroup("standard-group")).thenReturn(group);

        serviceFacade.verifyStopSources("standard-group", Set.of("source-processor"));
    }

    @Test
    public void testVerifyStopSourcesRejectsMissingSourceComponent() {
        final ProcessorNode sourceProcessor = sourceProcessor("source-processor");
        final ProcessGroup group = sourceProcessGroup(List.of(sourceProcessor), List.of(), List.of());
        when(processGroupDAO.getProcessGroup("standard-group")).thenReturn(group);

        assertThrows(IllegalStateException.class, () -> serviceFacade.verifyStopSources("standard-group", Set.of()));
    }

    @Test
    public void testVerifyStopSourcesRejectsNonSourceComponent() {
        final ProcessorNode sourceProcessor = sourceProcessor("source-processor");
        final ProcessorNode downstreamProcessor = sourceProcessor("downstream-processor");
        final Connection incomingConnection = connectionFrom(sourceProcessor);
        when(downstreamProcessor.getIncomingConnections()).thenReturn(List.of(incomingConnection));
        final ProcessGroup group = sourceProcessGroup(List.of(sourceProcessor, downstreamProcessor), List.of(), List.of());
        when(processGroupDAO.getProcessGroup("standard-group")).thenReturn(group);

        assertThrows(IllegalStateException.class,
                () -> serviceFacade.verifyStopSources("standard-group", Set.of("source-processor", "downstream-processor")));
    }

    @Test
    public void testVerifyStopSourcesRejectsComponentInStatelessDescendant() {
        final ProcessorNode statelessProcessor = sourceProcessor("stateless-processor");
        final ProcessGroup group = sourceProcessGroup(List.of(statelessProcessor), List.of(), List.of());
        final ProcessGroup statelessGroup = mock(ProcessGroup.class);
        when(statelessGroup.resolveExecutionEngine()).thenReturn(ExecutionEngine.STATELESS);
        when(statelessProcessor.getProcessGroup()).thenReturn(statelessGroup);
        when(processGroupDAO.getProcessGroup("standard-group")).thenReturn(group);

        assertThrows(IllegalStateException.class,
                () -> serviceFacade.verifyStopSources("standard-group", Set.of("stateless-processor")));
    }

    @Test
    public void testFindSourceComponentIdsExcludesNonRunningSourceProcessor() {
        final ProcessorNode nonRunningSource = sourceProcessor("non-running-source", false);
        final ProcessGroup group = sourceProcessGroup(List.of(nonRunningSource), List.of(), List.of());

        assertTrue(serviceFacade.findSourceComponentIds(group).isEmpty());
    }

    @Test
    public void testFindSourceComponentIdsExcludesNonTransmittingRemoteOutputPort() {
        final RemoteGroupPort remoteOutput = remotePort("remote-output", ScheduledState.STOPPED);
        final RemoteProcessGroup remoteProcessGroup = mock(RemoteProcessGroup.class);
        when(remoteProcessGroup.getOutputPorts()).thenReturn(Set.of(remoteOutput));
        when(remoteProcessGroup.getInputPorts()).thenReturn(Set.of());
        final ProcessGroup group = sourceProcessGroup(List.of(), List.of(remoteProcessGroup), List.of());

        assertTrue(serviceFacade.findSourceComponentIds(group).isEmpty());
    }

    @Test
    public void testFindSourceComponentIdsExcludesStoppedPublicInputPort() {
        final PublicPort publicInput = sourcePublicPort("public-input", ScheduledState.STOPPED);
        final ProcessGroup group = sourceProcessGroup(List.of(), List.of(), List.of(publicInput));

        assertTrue(serviceFacade.findSourceComponentIds(group).isEmpty());
    }

    @Test
    public void testFindSourceComponentIdsIncludesRemoteOutputPortAndExcludesRemoteInputPort() {
        final RemoteGroupPort remoteOutput = remotePort("remote-output");
        final RemoteGroupPort remoteInput = remotePort("remote-input");
        final RemoteProcessGroup remoteProcessGroup = mock(RemoteProcessGroup.class);
        when(remoteProcessGroup.getIdentifier()).thenReturn("rpg");
        when(remoteProcessGroup.getOutputPorts()).thenReturn(Set.of(remoteOutput));
        when(remoteProcessGroup.getInputPorts()).thenReturn(Set.of(remoteInput));
        final ProcessGroup group = sourceProcessGroup(List.of(), List.of(remoteProcessGroup), List.of());

        final Set<String> sourceIds = serviceFacade.findSourceComponentIds(group);
        assertEquals(Set.of("remote-output"), sourceIds);
        assertFalse(sourceIds.contains("rpg"));
        assertFalse(sourceIds.contains("remote-input"));
    }

    @Test
    public void testFindSourceComponentIdsExcludesLocalPorts() {
        final Port localInput = sourcePort("local-input");
        final Port localOutput = sourcePort("local-output");
        final ProcessGroup group = sourceProcessGroup(List.of(), List.of(), List.of(localInput));
        when(group.findAllOutputPorts()).thenReturn(List.of(localOutput));

        assertTrue(serviceFacade.findSourceComponentIds(group).isEmpty());
    }

    @Test
    public void testFindSourceComponentIdsIncludesPublicInputPortWithNoIncomingConnections() {
        final PublicPort publicInput = sourcePublicPort("public-input");
        final ProcessGroup group = sourceProcessGroup(List.of(), List.of(), List.of(publicInput));

        assertEquals(Set.of("public-input"), serviceFacade.findSourceComponentIds(group));
    }

    @Test
    public void testFindSourceComponentIdsExcludesPublicInputPortWithIncomingConnectionFromParent() {
        final Connectable parentOutput = sourceProcessor("parent-output");
        final PublicPort publicInput = sourcePublicPort("nested-public-input");
        final Connection incomingConnection = connectionFrom(parentOutput);
        when(publicInput.getIncomingConnections()).thenReturn(List.of(incomingConnection));
        final ProcessGroup group = sourceProcessGroup(List.of(), List.of(), List.of(publicInput));

        assertTrue(serviceFacade.findSourceComponentIds(group).isEmpty());
    }

    @Test
    public void testFindSourceComponentIdsExcludesPublicOutputPort() {
        final PublicPort publicOutput = sourcePublicPort("public-output");
        final ProcessGroup group = sourceProcessGroup(List.of(), List.of(), List.of());
        when(group.findAllOutputPorts()).thenReturn(List.of(publicOutput));

        assertTrue(serviceFacade.findSourceComponentIds(group).isEmpty());
    }

    @Test
    public void testFindSourceComponentIdsMixOfSourcesAndNonSources() {
        final ProcessorNode sourceProcessor = sourceProcessor("source-processor");
        final ProcessorNode downstream = sourceProcessor("downstream");
        final Connection incomingConnection = connectionFrom(sourceProcessor);
        when(downstream.getIncomingConnections()).thenReturn(List.of(incomingConnection));

        final RemoteGroupPort remoteOutput = remotePort("remote-output");
        final RemoteGroupPort remoteInput = remotePort("remote-input");
        final RemoteProcessGroup remoteProcessGroup = mock(RemoteProcessGroup.class);
        when(remoteProcessGroup.getIdentifier()).thenReturn("rpg");
        when(remoteProcessGroup.getOutputPorts()).thenReturn(Set.of(remoteOutput));
        when(remoteProcessGroup.getInputPorts()).thenReturn(Set.of(remoteInput));

        final PublicPort publicInput = sourcePublicPort("public-input");
        final Port localInput = sourcePort("local-input");

        final ProcessGroup group = sourceProcessGroup(List.of(sourceProcessor, downstream), List.of(remoteProcessGroup), List.of(publicInput, localInput));

        assertEquals(Set.of("source-processor", "remote-output", "public-input"), serviceFacade.findSourceComponentIds(group));
    }

    private static ProcessGroup sourceProcessGroup(final List<ProcessorNode> processors, final List<RemoteProcessGroup> remoteProcessGroups, final List<Port> inputPorts) {
        final ProcessGroup group = mock(ProcessGroup.class);
        when(group.resolveExecutionEngine()).thenReturn(ExecutionEngine.STANDARD);
        when(group.findAllProcessors()).thenReturn(processors);
        when(group.findAllRemoteProcessGroups()).thenReturn(remoteProcessGroups);
        when(group.findAllInputPorts()).thenReturn(inputPorts);
        when(group.findAllOutputPorts()).thenReturn(Collections.emptyList());
        processors.forEach(processor -> when(processor.getProcessGroup()).thenReturn(group));
        remoteProcessGroups.forEach(remoteProcessGroup -> when(remoteProcessGroup.getProcessGroup()).thenReturn(group));
        inputPorts.forEach(inputPort -> when(inputPort.getProcessGroup()).thenReturn(group));
        return group;
    }

    private static ProcessorNode sourceProcessor(final String identifier) {
        return sourceProcessor(identifier, true);
    }

    private static ProcessorNode sourceProcessor(final String identifier, final boolean running) {
        final ProcessorNode processor = mock(ProcessorNode.class);
        when(processor.getIdentifier()).thenReturn(identifier);
        when(processor.getIncomingConnections()).thenReturn(Collections.emptyList());
        when(processor.isRunning()).thenReturn(running);
        return processor;
    }

    private static Port sourcePort(final String identifier) {
        final Port port = mock(Port.class);
        when(port.getIdentifier()).thenReturn(identifier);
        when(port.getIncomingConnections()).thenReturn(Collections.emptyList());
        return port;
    }

    private static PublicPort sourcePublicPort(final String identifier) {
        return sourcePublicPort(identifier, ScheduledState.RUNNING);
    }

    private static PublicPort sourcePublicPort(final String identifier, final ScheduledState scheduledState) {
        final PublicPort port = mock(PublicPort.class);
        when(port.getIdentifier()).thenReturn(identifier);
        when(port.getIncomingConnections()).thenReturn(Collections.emptyList());
        when(port.getScheduledState()).thenReturn(scheduledState);
        return port;
    }

    private static RemoteGroupPort remotePort(final String identifier) {
        return remotePort(identifier, ScheduledState.RUNNING);
    }

    private static RemoteGroupPort remotePort(final String identifier, final ScheduledState scheduledState) {
        final RemoteGroupPort port = mock(RemoteGroupPort.class);
        when(port.getIdentifier()).thenReturn(identifier);
        when(port.getScheduledState()).thenReturn(scheduledState);
        return port;
    }

    private static Connection connectionFrom(final Connectable source) {
        final Connection connection = mock(Connection.class);
        when(connection.getSource()).thenReturn(source);
        return connection;
    }

    private Asset createAsset(final String assetId, final String ownerId) {
        final Asset asset = mock(Asset.class);
        when(asset.getIdentifier()).thenReturn(assetId);
        when(asset.getOwnerIdentifier()).thenReturn(ownerId);
        when(asset.getName()).thenReturn(ASSET_NAME);
        when(asset.getFile()).thenReturn(new File(ASSET_NAME));
        return asset;
    }

    private AssetManager configureAssets(final Asset asset, final ParameterContext parameterContext) {
        final AssetManager assetManager = mock(AssetManager.class);
        if (asset != null) {
            when(assetManager.getAsset(asset.getIdentifier())).thenReturn(Optional.of(asset));
            when(assetManager.deleteAsset(asset.getIdentifier())).thenReturn(Optional.of(asset));
        }

        final ParameterContextDAO parameterContextDAO = mock(ParameterContextDAO.class);
        when(parameterContextDAO.getParameterContext(anyString())).thenReturn(parameterContext);

        serviceFacade.setAssetManager(assetManager);
        serviceFacade.setParameterContextDAO(parameterContextDAO);
        return assetManager;
    }

    private ConnectorNode configureConnectorForBundleUpdate(final String connectorId, final String type,
                                                            final BundleCoordinate existingCoordinate, final BundleCoordinate incomingCoordinate) {
        final ConnectorDAO connectorDAO = mock(ConnectorDAO.class);
        serviceFacade.setConnectorDAO(connectorDAO);

        final ConnectorNode connectorNode = mock(ConnectorNode.class);
        when(connectorDAO.getConnector(connectorId, ConnectorSyncMode.LOCAL_ONLY)).thenReturn(connectorNode);
        when(connectorNode.getCurrentState()).thenReturn(ConnectorState.STOPPED);
        when(connectorNode.getCanonicalClassName()).thenReturn(type);
        when(connectorNode.getBundleCoordinate()).thenReturn(existingCoordinate);

        final ExtensionManager extensionManager = mock(ExtensionManager.class);
        when(flowController.getExtensionManager()).thenReturn(extensionManager);
        final Bundle incomingBundle = createBundle(incomingCoordinate);
        when(extensionManager.getBundle(incomingCoordinate)).thenReturn(incomingBundle);
        when(extensionManager.getBundles(type)).thenReturn(List.of(incomingBundle));

        return connectorNode;
    }

    private Bundle createBundle(final BundleCoordinate coordinate) {
        final BundleDetails details = new BundleDetails.Builder()
                .workingDir(new File("."))
                .coordinate(coordinate)
                .build();
        return new Bundle(details, getClass().getClassLoader());
    }
}
