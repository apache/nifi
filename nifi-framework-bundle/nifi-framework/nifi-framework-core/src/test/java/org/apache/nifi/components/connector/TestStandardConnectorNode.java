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

package org.apache.nifi.components.connector;

import org.apache.nifi.asset.Asset;
import org.apache.nifi.asset.AssetManager;
import org.apache.nifi.bundle.BundleCoordinate;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.ValidationResult;
import org.apache.nifi.components.connector.components.FlowContext;
import org.apache.nifi.components.connector.components.FlowContextType;
import org.apache.nifi.components.connector.components.ParameterContextFacade;
import org.apache.nifi.components.connector.components.ParameterValue;
import org.apache.nifi.components.connector.components.ProcessGroupFacade;
import org.apache.nifi.components.connector.components.ProcessGroupLifecycle;
import org.apache.nifi.components.connector.secrets.SecretsManager;
import org.apache.nifi.components.state.Scope;
import org.apache.nifi.components.state.StateManager;
import org.apache.nifi.components.state.StateManagerProvider;
import org.apache.nifi.components.state.StateMap;
import org.apache.nifi.components.validation.ValidationState;
import org.apache.nifi.components.validation.ValidationStatus;
import org.apache.nifi.connectable.Position;
import org.apache.nifi.controller.MockStateManagerProvider;
import org.apache.nifi.controller.ProcessorNode;
import org.apache.nifi.controller.flow.FlowManager;
import org.apache.nifi.controller.metrics.ComponentMetricReporter;
import org.apache.nifi.controller.queue.QueueSize;
import org.apache.nifi.controller.repository.CounterRepository;
import org.apache.nifi.controller.repository.StandardCounterRepository;
import org.apache.nifi.controller.service.ControllerServiceProvider;
import org.apache.nifi.controller.state.StandardStateMap;
import org.apache.nifi.engine.FlowEngine;
import org.apache.nifi.flow.Bundle;
import org.apache.nifi.flow.ExecutionEngine;
import org.apache.nifi.flow.VersionedConfigurationStep;
import org.apache.nifi.flow.VersionedConnector;
import org.apache.nifi.flow.VersionedConnectorValueReference;
import org.apache.nifi.flow.VersionedExternalFlow;
import org.apache.nifi.flow.VersionedParameter;
import org.apache.nifi.flow.VersionedParameterContext;
import org.apache.nifi.flow.VersionedProcessGroup;
import org.apache.nifi.groups.FlowFileConcurrency;
import org.apache.nifi.groups.FlowFileOutboundPolicy;
import org.apache.nifi.groups.ProcessGroup;
import org.apache.nifi.groups.ResumeComponentState;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.migration.ConnectorPropertyConfiguration;
import org.apache.nifi.nar.ExtensionManager;
import org.apache.nifi.nar.InstanceClassLoader;
import org.apache.nifi.parameter.Parameter;
import org.apache.nifi.parameter.StandardParameterValueMapper;
import org.apache.nifi.security.encryption.InternalPassThroughPropertyEncryptionProvider;
import org.apache.nifi.util.MockComponentLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RunnableScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TestStandardConnectorNode {

    private static final long STOP_NOT_EXPECTED_MILLIS = 250L;
    private static final String REQUIRED_STEP = "requiredStep";
    private static final String REQUIRED_SECRET = "RequiredSecret";
    private static final String FIRST_SECRET_VALUE = "first";
    private static final String SECOND_SECRET_VALUE = "second";
    private static final String ASSET_STEP = "assetStep";
    private static final String ASSET_PROPERTY = "Files";
    private static final String ASSET_SOURCE_PROPERTY = "Source";

    private FlowEngine scheduler;
    private ExecutorService flowEvolutionExecutor;

    @Mock
    private ExtensionManager extensionManager;
    @Mock
    private ProcessGroup managedProcessGroup;
    @Mock
    private AssetManager assetManager;
    @Mock
    private SecretsManager secretsManager;
    @Mock
    private ParameterContextFacade parameterContextFacade;

    private FlowContextFactory flowContextFactory;
    private StateManagerProvider stateManagerProvider;
    private StartBlockingConnector startBlockingConnector;
    private CounterRepository counterRepository;
    // The component log given to each Connector Node created after this is set, or null to give each a new MockComponentLog
    private ComponentLog connectorLog;

    @BeforeEach
    public void setUp() {
        MockitoAnnotations.openMocks(this);
        // Multiple Threads configured to support concurrent lifecycle operations
        scheduler = new FlowEngine(2, "flow-engine");
        flowEvolutionExecutor = Executors.newVirtualThreadPerTaskExecutor();
        stateManagerProvider = new MockStateManagerProvider();
        counterRepository = new StandardCounterRepository();

        when(managedProcessGroup.purge()).thenReturn(CompletableFuture.completedFuture(null));
        when(managedProcessGroup.getQueueSize()).thenReturn(new QueueSize(0, 0L));
        when(managedProcessGroup.getIdentifier()).thenReturn("managed-group");
        when(managedProcessGroup.getProcessGroupIdentifier()).thenReturn("managed-group");
        when(managedProcessGroup.getVersionedComponentId()).thenReturn(Optional.of("managed-group-versioned"));
        when(managedProcessGroup.getName()).thenReturn("Managed Group");
        when(managedProcessGroup.getPosition()).thenReturn(new Position(0, 0));
        when(managedProcessGroup.getFlowFileConcurrency()).thenReturn(FlowFileConcurrency.UNBOUNDED);
        when(managedProcessGroup.getFlowFileOutboundPolicy()).thenReturn(FlowFileOutboundPolicy.STREAM_WHEN_AVAILABLE);
        when(managedProcessGroup.getExecutionEngine()).thenReturn(ExecutionEngine.INHERITED);
        when(managedProcessGroup.findAllProcessors()).thenReturn(List.of());
        when(managedProcessGroup.findAllControllerServices()).thenReturn(Set.of());
        when(managedProcessGroup.getProcessors()).thenReturn(Set.of());
        when(managedProcessGroup.getProcessGroups()).thenReturn(Set.of());
        when(managedProcessGroup.getInputPorts()).thenReturn(Set.of());
        when(managedProcessGroup.getOutputPorts()).thenReturn(Set.of());
        when(managedProcessGroup.getRemoteProcessGroups()).thenReturn(Set.of());
        when(managedProcessGroup.getControllerServices(false)).thenReturn(Set.of());
        when(managedProcessGroup.getConnections()).thenReturn(Set.of());

        flowContextFactory = new FlowContextFactory() {
            @Override
            public FrameworkFlowContext createActiveFlowContext(final String connectorId, final ComponentLog connectorLogger, final Bundle bundle) {
                final MutableConnectorConfigurationContext activeConfigurationContext = new StandardConnectorConfigurationContext(assetManager, secretsManager);
                final ProcessGroupFacadeFactory processGroupFacadeFactory = mock(ProcessGroupFacadeFactory.class);
                final ParameterContextFacadeFactory parameterContextFacadeFactory = mock(ParameterContextFacadeFactory.class);
                when(parameterContextFacadeFactory.create(managedProcessGroup)).thenReturn(parameterContextFacade);
                final ProcessGroupLifecycle lifecycle = mock(ProcessGroupLifecycle.class);
                when(lifecycle.stop()).thenReturn(CompletableFuture.completedFuture(null));
                final ProcessGroupFacade rootGroup = mock(ProcessGroupFacade.class);
                when(rootGroup.getLifecycle()).thenReturn(lifecycle);
                when(processGroupFacadeFactory.create(managedProcessGroup, connectorLogger)).thenReturn(rootGroup);
                return new StandardFlowContext(managedProcessGroup, activeConfigurationContext, processGroupFacadeFactory,
                    parameterContextFacadeFactory, connectorLogger, FlowContextType.ACTIVE, bundle);
            }

            @Override
            public FrameworkFlowContext createWorkingFlowContext(final String connectorId, final ComponentLog connectorLogger,
                    final MutableConnectorConfigurationContext currentConfiguration, final Bundle bundle) {

                final ProcessGroupFacadeFactory processGroupFacadeFactory = mock(ProcessGroupFacadeFactory.class);
                final ParameterContextFacadeFactory parameterContextFacadeFactory = mock(ParameterContextFacadeFactory.class);

                return new StandardFlowContext(managedProcessGroup, currentConfiguration, processGroupFacadeFactory,
                    parameterContextFacadeFactory, connectorLogger, FlowContextType.WORKING, bundle);
            }
        };
    }

    @AfterEach
    public void teardown() throws Exception {
        if (startBlockingConnector != null) {
            startBlockingConnector.releaseStart();
        }

        if (scheduler != null) {
            scheduler.close();
        }
        if (flowEvolutionExecutor != null) {
            flowEvolutionExecutor.close();
        }
    }

    @Test
    public void testStartFromStoppedState() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode();
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());

        final Future<Void> startFuture = connectorNode.start(scheduler);

        startFuture.get(5, TimeUnit.SECONDS);

        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());
        assertEquals(ConnectorState.RUNNING, connectorNode.getDesiredState());
        assertTrue(startFuture.isDone());
        assertFalse(startFuture.isCancelled());
    }

    @Test
    public void testStopFromRunningState() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode();
        final Future<Void> startFuture = connectorNode.start(scheduler);
        startFuture.get(5, TimeUnit.SECONDS);
        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());

        final Future<Void> stopFuture = connectorNode.stop(scheduler);
        stopFuture.get(5, TimeUnit.SECONDS);

        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertEquals(ConnectorState.STOPPED, connectorNode.getDesiredState());
        assertTrue(stopFuture.isDone());
        assertFalse(stopFuture.isCancelled());
    }

    @Test
    public void testStopDuringUpdateFailsWhenUpdateAbortsFirst() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode();
        connectorNode.transitionStateForUpdating();
        final FlowEngine deferringScheduler = mock(FlowEngine.class);

        final Future<Void> stopFuture = connectorNode.stop(deferringScheduler);
        final ArgumentCaptor<Runnable> stopTask = ArgumentCaptor.forClass(Runnable.class);
        verify(deferringScheduler).schedule(stopTask.capture(), eq(0L), eq(TimeUnit.SECONDS));

        // The update fails after the stop moved the Connector to STOPPING but before the scheduled stop runs
        connectorNode.abortUpdate(new FlowUpdateException("Update failed"));
        stopTask.getValue().run();

        final ExecutionException failure = assertThrows(ExecutionException.class, () -> stopFuture.get(5, TimeUnit.SECONDS));
        assertTrue(failure.getCause().getMessage().contains("UPDATE_FAILED"), failure.getCause().getMessage());
        assertEquals(ConnectorState.UPDATE_FAILED, connectorNode.getCurrentState());
    }

    @Test
    public void testRestartRefreshesSecretBeforeStartingConnector() throws Exception {
        final SecretReference secretReference = new SecretReference("provider-id", "Provider", "password", "Provider.group.password");
        final Secret firstSecret = mock(Secret.class);
        when(firstSecret.getValue()).thenReturn(FIRST_SECRET_VALUE);
        final Secret secondSecret = mock(Secret.class);
        when(secondSecret.getValue()).thenReturn(SECOND_SECRET_VALUE);
        final AtomicReference<Secret> currentSecret = new AtomicReference<>(firstSecret);

        when(secretsManager.getSecrets(anySet())).thenAnswer(invocation -> Map.of(secretReference, currentSecret.get()));

        final StartRecordingSecretConnector connector = new StartRecordingSecretConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector, secretsManager);
        seedActiveConfiguration(connectorNode, REQUIRED_STEP, Map.of(REQUIRED_SECRET, secretReference));

        connectorNode.start(scheduler).get(5, TimeUnit.SECONDS);
        connectorNode.stop(scheduler).get(5, TimeUnit.SECONDS);
        currentSecret.set(secondSecret);
        connectorNode.start(scheduler).get(5, TimeUnit.SECONDS);
        connectorNode.start(scheduler).get(5, TimeUnit.SECONDS);

        assertEquals(List.of(FIRST_SECRET_VALUE, SECOND_SECRET_VALUE), connector.getStartedSecrets());
        verify(secretsManager, times(2)).invalidateCache();
    }

    @Test
    public void testStartResolvesPropertyBeforeValidation() throws Exception {
        final SecretReference secretReference = new SecretReference("provider-id", "Provider", "password", "Provider.group.password");
        final AtomicReference<Secret> currentSecret = new AtomicReference<>();
        when(secretsManager.getSecrets(anySet())).thenAnswer(invocation -> {
            final Secret secret = currentSecret.get();
            return secret == null ? Map.of() : Map.of(secretReference, secret);
        });

        final Secret secret = mock(Secret.class);
        when(secret.getValue()).thenReturn(FIRST_SECRET_VALUE);

        final StandardConnectorNode connectorNode = createConnectorNode(new StartRecordingSecretConnector(), secretsManager);
        seedActiveConfiguration(connectorNode, REQUIRED_STEP, Map.of(REQUIRED_SECRET, secretReference));
        currentSecret.set(secret);

        connectorNode.start(scheduler).get(5, TimeUnit.SECONDS);

        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());
    }

    @Test
    public void testStartFutureCompletedOnlyWhenRunning() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode();
        final Future<Void> startFuture = connectorNode.start(scheduler);

        startFuture.get(5, TimeUnit.SECONDS);
        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());
        assertTrue(startFuture.isDone());
    }

    @Test
    public void testStopFutureCompletedOnlyWhenStopped() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode();
        connectorNode.start(scheduler).get(5, TimeUnit.SECONDS);
        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());

        final Future<Void> stopFuture = connectorNode.stop(scheduler);
        stopFuture.get(5, TimeUnit.SECONDS);

        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertTrue(stopFuture.isDone());
    }

    @Test
    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    public void testMultipleStartCallsReturnCompletedFutures() throws Exception {
        final CountDownLatch startLatch = new CountDownLatch(1);
        final BlockingConnector blockingConnector = new BlockingConnector(startLatch, new CountDownLatch(0), new CountDownLatch(0));
        final StandardConnectorNode connectorNode = createConnectorNode(blockingConnector);

        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());

        final Future<Void> startFuture1 = connectorNode.start(scheduler);
        assertEquals(ConnectorState.STARTING, connectorNode.getCurrentState());
        assertEquals(ConnectorState.RUNNING, connectorNode.getDesiredState());

        final Future<Void> startFuture2 = connectorNode.start(scheduler);
        assertEquals(ConnectorState.STARTING, connectorNode.getCurrentState());
        assertEquals(ConnectorState.RUNNING, connectorNode.getDesiredState());

        // Allow the connector to start
        startLatch.countDown();
        startFuture1.get(5, TimeUnit.SECONDS);
        startFuture2.get(5, TimeUnit.SECONDS);

        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());
        assertEquals(ConnectorState.RUNNING, connectorNode.getDesiredState());

        assertTrue(startFuture1.isDone());
        assertTrue(startFuture2.isDone());
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testConcurrentStartRequestsInvokeConnectorStartOnce() throws Exception {
        final ConcurrentStartConnector connector = new ConcurrentStartConnector();
        final CoordinatedConnectorStateTransition stateTransition = new CoordinatedConnectorStateTransition();
        final StandardConnectorNode connectorNode = createConnectorNode(connector, stateTransition);
        connector.blockValidation();

        try (final ExecutorService executor = Executors.newFixedThreadPool(2)) {
            final CompletableFuture<Future<Void>> firstRequest = CompletableFuture.supplyAsync(() -> connectorNode.start(scheduler), executor);
            final CompletableFuture<Future<Void>> secondRequest = CompletableFuture.supplyAsync(() -> connectorNode.start(scheduler), executor);

            assertTrue(connector.awaitValidationRequests(5, TimeUnit.SECONDS));
            stateTransition.coordinateNextStateReads(2);
            connector.releaseValidation();

            final Future<Void> firstStart = firstRequest.get(5, TimeUnit.SECONDS);
            final Future<Void> secondStart = secondRequest.get(5, TimeUnit.SECONDS);
            firstStart.get(5, TimeUnit.SECONDS);
            secondStart.get(5, TimeUnit.SECONDS);
        }

        assertEquals(1, connector.getStartInvocations());
        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());
    }

    @Test
    public void testVerifyCanDeleteWhenStopped() throws FlowUpdateException {
        final StandardConnectorNode connectorNode = createConnectorNode();
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        connectorNode.verifyCanDelete();
    }

    @Test
    public void testCannotDeleteWhenRunning() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode();
        connectorNode.start(scheduler).get(5, TimeUnit.SECONDS);
        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());

        assertThrows(IllegalStateException.class, connectorNode::verifyCanDelete);
    }

    @Test
    public void testVerifyCanStartWhenStopped() throws FlowUpdateException {
        final StandardConnectorNode connectorNode = createConnectorNode();
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        connectorNode.verifyCanStart();
    }

    @Test
    public void testChangeVersionAllowedWhenReloadWouldSucceed() throws FlowUpdateException {
        final StandardConnectorStateTransition stateTransition = new StandardConnectorStateTransition("TestConnectorNode");
        final StandardConnectorNode connectorNode = createConnectorNode(new SleepingConnector(Duration.ofMillis(1)), stateTransition);

        ConnectorAction changeVersionAction = findChangeVersionAction(connectorNode);
        connectorNode.verifyCanReload();
        assertTrue(changeVersionAction.isAllowed());
        assertNull(changeVersionAction.getReasonNotAllowed());

        stateTransition.setCurrentState(ConnectorState.RUNNING);
        changeVersionAction = findChangeVersionAction(connectorNode);
        assertFalse(changeVersionAction.isAllowed());
        assertEquals("Connector must be stopped", changeVersionAction.getReasonNotAllowed());
        assertThrows(IllegalStateException.class, connectorNode::verifyCanReload);

        when(managedProcessGroup.getProcessors()).thenReturn(List.<ProcessorNode>of());
        when(managedProcessGroup.getProcessGroups()).thenReturn(Set.<ProcessGroup>of());
        stateTransition.setCurrentState(ConnectorState.UPDATED);
        changeVersionAction = findChangeVersionAction(connectorNode);
        connectorNode.verifyCanReload();
        assertTrue(changeVersionAction.isAllowed());
        assertNull(changeVersionAction.getReasonNotAllowed());

        final ProcessorNode activeProcessor = mock(ProcessorNode.class);
        when(activeProcessor.getActiveThreadCount()).thenReturn(1);
        when(managedProcessGroup.getProcessors()).thenReturn(List.of(activeProcessor));
        changeVersionAction = findChangeVersionAction(connectorNode);
        assertFalse(changeVersionAction.isAllowed());
        assertEquals("Connector must be stopped", changeVersionAction.getReasonNotAllowed());
        assertThrows(IllegalStateException.class, connectorNode::verifyCanReload);
    }

    @Test
    public void testStartAlreadyRunningReturnsImmediately() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode();
        connectorNode.start(scheduler).get(5, TimeUnit.SECONDS);
        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());

        final Future<Void> startFuture = connectorNode.start(scheduler);
        assertTrue(startFuture.isDone());

        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());
    }

    @Test
    public void testStopAlreadyStoppedReturnsImmediately() throws FlowUpdateException {
        final StandardConnectorNode connectorNode = createConnectorNode();
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());

        final Future<Void> stopFuture = connectorNode.stop(scheduler);
        assertTrue(stopFuture.isDone());

        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
    }

    @Test
    public void testStartWhileStoppingQueuesStartFuture() throws Exception {
        final CountDownLatch stopLatch = new CountDownLatch(1);
        final BlockingConnector blockingConnector = new BlockingConnector(new CountDownLatch(0), stopLatch, new CountDownLatch(0));
        final StandardConnectorNode connectorNode = createConnectorNode(blockingConnector);

        connectorNode.start(scheduler).get(5, TimeUnit.SECONDS);
        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());
        assertEquals(ConnectorState.RUNNING, connectorNode.getDesiredState());

        final Future<Void> stopFuture = connectorNode.stop(scheduler);
        assertEquals(ConnectorState.STOPPING, connectorNode.getCurrentState());
        assertEquals(ConnectorState.STOPPED, connectorNode.getDesiredState());

        final Future<Void> startFuture = connectorNode.start(scheduler);
        assertEquals(ConnectorState.STOPPING, connectorNode.getCurrentState());
        assertEquals(ConnectorState.RUNNING, connectorNode.getDesiredState());

        stopLatch.countDown();

        stopFuture.get(5, TimeUnit.SECONDS);
        startFuture.get(5, TimeUnit.SECONDS);

        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());
        assertTrue(stopFuture.isDone());
        assertTrue(startFuture.isDone());
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testStopWhileStartingStopsConnectorOnceStartCompletes() throws Exception {
        final StartBlockingConnector connector = createStartBlockingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        final Future<Void> startFuture = connectorNode.start(scheduler);
        assertTrue(connector.awaitStartEntered(5, TimeUnit.SECONDS));
        assertEquals(ConnectorState.STARTING, connectorNode.getCurrentState());

        final Future<Void> stopFuture = connectorNode.stop(scheduler);
        assertEquals(ConnectorState.STOPPING, connectorNode.getCurrentState());
        assertEquals(ConnectorState.STOPPED, connectorNode.getDesiredState());

        // The Connector must not be stopped while its start is still in progress. The stop is carried out by the
        // thread performing the start, once that start has finished, so the Connector remains blocked in start and
        // in the STOPPING state for as long as the start is held.
        assertFalse(connector.awaitStopEntered(STOP_NOT_EXPECTED_MILLIS, TimeUnit.MILLISECONDS));
        assertEquals(ConnectorState.STOPPING, connectorNode.getCurrentState());

        connector.releaseStart();

        stopFuture.get(5, TimeUnit.SECONDS);
        startFuture.get(5, TimeUnit.SECONDS);

        // A start that finishes after a stop has been requested must not leave the Connector reporting RUNNING.
        assertFalse(connector.wasStoppedWhileStarting());
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertEquals(ConnectorState.STOPPED, connectorNode.getDesiredState());
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testStartWhileStopIsPendingForInFlightStartLeavesConnectorRunning() throws Exception {
        final StartBlockingConnector connector = createStartBlockingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        connectorNode.start(scheduler);
        assertTrue(connector.awaitStartEntered(5, TimeUnit.SECONDS));

        final Future<Void> stopFuture = connectorNode.stop(scheduler);
        assertEquals(ConnectorState.STOPPING, connectorNode.getCurrentState());

        // The desired state returns to RUNNING before the deferred stop has been carried out, so the Connector must be
        // stopped and then started again rather than being left in STOPPING.
        final Future<Void> restartFuture = connectorNode.start(scheduler);
        assertEquals(ConnectorState.RUNNING, connectorNode.getDesiredState());

        connector.releaseStart();

        stopFuture.get(5, TimeUnit.SECONDS);
        restartFuture.get(5, TimeUnit.SECONDS);

        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());
        assertEquals(ConnectorState.RUNNING, connectorNode.getDesiredState());
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testFailedStartSupersededByStopCompletesStartFutureExceptionally() throws Exception {
        final StartBlockingConnector connector = createStartBlockingConnector();
        connector.failStart();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        final Future<Void> startFuture = connectorNode.start(scheduler);
        assertTrue(connector.awaitStartEntered(5, TimeUnit.SECONDS));
        final Future<Void> stopFuture = connectorNode.stop(scheduler);
        connector.releaseStart();

        stopFuture.get(5, TimeUnit.SECONDS);
        final ExecutionException exception = assertThrows(ExecutionException.class, () -> startFuture.get(5, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, exception.getCause());
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testStaleStartRetryDoesNotStartConnectorAgain() throws Exception {
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        connector.remainingStartFailures = 1;
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        final Future<Void> failedStart = connectorNode.start(scheduler);
        final RunnableScheduledFuture<?> retry = awaitDelayedTask();
        connectorNode.stop(scheduler).get(5, TimeUnit.SECONDS);
        connectorNode.start(scheduler).get(5, TimeUnit.SECONDS);
        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());

        // Run the retry of the failed start now instead of waiting for its delay to elapse
        assertTrue(scheduler.remove(retry));
        retry.run();

        failedStart.get(5, TimeUnit.SECONDS);
        assertEquals(2, connector.startCalls.get());
        assertEquals(ConnectorState.RUNNING, connectorNode.getCurrentState());
    }

    private RunnableScheduledFuture<?> awaitDelayedTask() throws InterruptedException {
        while (true) {
            for (final Runnable task : scheduler.getQueue()) {
                if (task instanceof final RunnableScheduledFuture<?> scheduledTask && scheduledTask.getDelay(TimeUnit.SECONDS) > 1) {
                    return scheduledTask;
                }
            }

            Thread.sleep(10L);
        }
    }

    @Test
    public void testCannotDeleteWhenStarting() throws Exception {
        // Use a slow-starting connector to test deletion during STARTING state
        final CountDownLatch startLatch = new CountDownLatch(1);
        final BlockingConnector blockingConnector = new BlockingConnector(startLatch, new CountDownLatch(0), new CountDownLatch(0));
        final StandardConnectorNode slowNode = createConnectorNode(blockingConnector);

        // Start the connector - this will take time
        final Future<Void> startFuture = slowNode.start(scheduler);

        // While starting, verify we cannot delete
        assertEquals(ConnectorState.STARTING, slowNode.getCurrentState());

        assertThrows(IllegalStateException.class, slowNode::verifyCanDelete);

        // Wait for start to complete
        startLatch.countDown();
        startFuture.get(5, TimeUnit.SECONDS);
        assertEquals(ConnectorState.RUNNING, slowNode.getCurrentState());
    }

    @Test
    public void testSetConfigurationWhenStopped() throws FlowUpdateException {
        final StandardConnectorNode connectorNode = createConnectorNode();
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertEquals(ConnectorState.STOPPED, connectorNode.getDesiredState());

        final ConnectorConfiguration newConfiguration = createTestConfiguration();

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("testGroup", createStepConfiguration());
        connectorNode.applyUpdate();

        assertEquals(newConfiguration, connectorNode.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration());
    }

    @Test
    public void testSetConfigurationWithPropertyChanges() throws FlowUpdateException, ExecutionException, InterruptedException, TimeoutException {
        final StandardConnectorNode connectorNode = createConnectorNode();
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("step1", createStepConfiguration(Map.of("prop1", "value1")));
        connectorNode.applyUpdate();

        final ConnectorConfiguration newConfiguration = createTestConfiguration("step1", "prop1", "value2");

        connectorNode.stop(scheduler).get(5, TimeUnit.SECONDS);
        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("step1", createStepConfiguration(Map.of("prop1", "value2")));
        connectorNode.applyUpdate();
        assertEquals(newConfiguration, connectorNode.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration());
    }

    @Test
    public void testSetConfigurationWithNewConfigurationStep() throws FlowUpdateException, ExecutionException, InterruptedException, TimeoutException {
        final StandardConnectorNode connectorNode = createConnectorNode();
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("configurationStep1", createStepConfiguration(Map.of("prop1", "value1")));
        connectorNode.applyUpdate();

        final ConnectorConfiguration newConfiguration = createTestConfigurationWithMultipleGroups();

        // Wait for Connector to fully stop
        connectorNode.stop(scheduler).get(5, TimeUnit.SECONDS);
        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("configurationStep1", createStepConfiguration(Map.of("prop1", "value1")));
        connectorNode.setConfiguration("configurationStep2", createStepConfiguration(Map.of("prop2", "value2")));
        connectorNode.applyUpdate();

        assertEquals(newConfiguration, connectorNode.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration());
    }

    @Test
    public void testSetConfigurationWithRemovedConfigurationStep() throws FlowUpdateException, ExecutionException, InterruptedException, TimeoutException {
        final StandardConnectorNode connectorNode = createConnectorNode();
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("configurationStep1", createStepConfiguration(Map.of("prop1", "value1")));
        connectorNode.setConfiguration("configurationStep2", createStepConfiguration(Map.of("prop2", "value2")));
        connectorNode.applyUpdate();

        connectorNode.stop(scheduler).get(5, TimeUnit.SECONDS);
        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("configurationStep1", createStepConfiguration(Map.of("prop1", "value1")));
        connectorNode.applyUpdate();

        final Set<NamedStepConfiguration> expectedSteps = Set.of(
            new NamedStepConfiguration("configurationStep1", new StepConfiguration(Map.of("prop1", new StringLiteralValue("value1")))),
            new NamedStepConfiguration("configurationStep2", new StepConfiguration(Map.of("prop2", new StringLiteralValue("value2"))))
        );
        final ConnectorConfiguration expectedConfiguration = new ConnectorConfiguration(expectedSteps);
        assertEquals(expectedConfiguration, connectorNode.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration());
    }

    @Test
    public void testSetConfigurationCallsOnStepConfiguredWhenChanged() throws FlowUpdateException {
        final TrackingConnector trackingConnector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("configurationStep1", createStepConfiguration(Map.of("prop1", "value1")));
        connectorNode.applyUpdate();
        trackingConnector.reset();

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("configurationStep1", createStepConfiguration(Map.of("prop1", "value2")));

        assertTrue(trackingConnector.wasOnConfigurationStepConfiguredCalled("configurationStep1"));
    }

    @Test
    public void testApplyUpdateCallsOnStepConfiguredForAllConfiguredSteps() throws FlowUpdateException {
        final TrackingConnector trackingConnector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("step1", createStepConfiguration(Map.of("prop1", "value1")));
        connectorNode.setConfiguration("step2", createStepConfiguration(Map.of("prop2", "value2")));
        connectorNode.applyUpdate();

        trackingConnector.reset();

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("step1", createStepConfiguration(Map.of("prop1", "value2")));
        connectorNode.applyUpdate();

        assertTrue(trackingConnector.wasOnConfigurationStepConfiguredCalled("step1"));
        assertTrue(trackingConnector.wasOnConfigurationStepConfiguredCalled("step2"));
    }

    @Test
    public void testDiscardWorkingConfigurationCallsOnStepConfiguredForEveryStep() throws FlowUpdateException {
        final TrackingConnector trackingConnector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("step1", createStepConfiguration(Map.of("prop1", "value1")));
        connectorNode.setConfiguration("step2", createStepConfiguration(Map.of("prop2", "value2")));
        connectorNode.applyUpdate();

        trackingConnector.reset();

        connectorNode.discardWorkingConfiguration();

        assertTrue(trackingConnector.wasOnConfigurationStepConfiguredCalled("step1"));
        assertTrue(trackingConnector.wasOnConfigurationStepConfiguredCalled("step2"));
    }

    @Test
    public void testApplyUpdateWithNoChangesCallsOnStepConfigured() throws FlowUpdateException {
        final TrackingConnector trackingConnector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("step1", createStepConfiguration(Map.of("prop1", "value1")));
        connectorNode.applyUpdate();

        trackingConnector.reset();

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.applyUpdate();

        assertTrue(trackingConnector.wasOnConfigurationStepConfiguredCalled("step1"));
    }

    @Test
    public void testReplaceWorkingConfigurationReplacesPropertiesAndFiresWhenChanged() throws FlowUpdateException {
        final TrackingConnector trackingConnector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("step1", createStepConfiguration(Map.of("propA", "valueA", "propB", "valueB")));
        connectorNode.applyUpdate();

        trackingConnector.reset();

        connectorNode.replaceWorkingConfiguration(List.of(
            createVersionedConfigurationStep("step1", Map.of("propA", "newA"))));

        assertTrue(trackingConnector.wasOnConfigurationStepConfiguredCalled("step1"));
        final ConnectorConfiguration workingConfig = connectorNode.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration();
        final NamedStepConfiguration namedStep = workingConfig.getNamedStepConfigurations().iterator().next();
        assertEquals("step1", namedStep.stepName());
        assertEquals(Map.of("propA", new StringLiteralValue("newA")), namedStep.configuration().getPropertyValues());
    }

    @Test
    public void testReplaceWorkingConfigurationDoesNotFireWhenUnchanged() throws FlowUpdateException {
        final TrackingConnector trackingConnector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("step1", createStepConfiguration(Map.of("propA", "valueA")));
        connectorNode.applyUpdate();

        trackingConnector.reset();

        connectorNode.replaceWorkingConfiguration(List.of(
            createVersionedConfigurationStep("step1", Map.of("propA", "valueA"))));

        assertFalse(trackingConnector.wasOnConfigurationStepConfiguredCalled("step1"));
    }

    @Test
    public void testReplaceCompleteWorkingConfigurationNotifiesRemainingStepAfterRemoval() throws FlowUpdateException {
        final TrackingConnector trackingConnector = new DeclaredTrackingConnector(List.of(
            createConfigurationStep("retained", "propB")));
        final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);
        connectorNode.setConfiguration("removed", createStepConfiguration(Map.of("propA", "old-value")));
        connectorNode.setConfiguration("retained", createStepConfiguration(Map.of("propB", "retained-value")));
        trackingConnector.reset();

        connectorNode.replaceWorkingConfiguration(List.of(createVersionedConfigurationStep("retained", Map.of("propB", "retained-value"))));

        final MutableConnectorConfigurationContext configurationContext = connectorNode.getWorkingFlowContext().getConfigurationContext();
        assertTrue(configurationContext.getPropertyNames("removed").isEmpty());
        assertTrue(trackingConnector.wasOnConfigurationStepConfiguredCalled("retained"));
    }

    @Test
    public void testReplaceCompleteWorkingConfigurationNotifiesDeclaredStepWhenMigrationRemovesAllPersistedSteps() throws FlowUpdateException {
        final TrackingConnector trackingConnector = new DeclaredTrackingConnector(List.of(
            createConfigurationStep("current", "currentProperty")));
        final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);
        connectorNode.setConfiguration("obsolete", createStepConfiguration(Map.of("obsoleteProperty", "obsolete-value")));
        trackingConnector.reset();

        connectorNode.replaceWorkingConfiguration(List.of(
            createVersionedConfigurationStep("obsolete", Map.of("obsoleteProperty", "obsolete-value"))));

        final MutableConnectorConfigurationContext configurationContext = connectorNode.getWorkingFlowContext().getConfigurationContext();
        assertTrue(configurationContext.getPropertyNames("obsolete").isEmpty());
        assertTrue(trackingConnector.wasOnConfigurationStepConfiguredCalled("current"));
    }

    @Test
    public void testReplaceCompleteWorkingConfigurationNotifiesRemovedStepWhenNoStepsAreDeclared() throws FlowUpdateException {
        final TrackingConnector trackingConnector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);
        connectorNode.setConfiguration("removed", createStepConfiguration(Map.of("property", "value")));
        trackingConnector.reset();

        connectorNode.replaceWorkingConfiguration(List.of());

        final MutableConnectorConfigurationContext configurationContext = connectorNode.getWorkingFlowContext().getConfigurationContext();
        assertTrue(configurationContext.getPropertyNames("removed").isEmpty());
        assertTrue(trackingConnector.wasOnConfigurationStepConfiguredCalled("removed"));
    }

    @Test
    public void testReplaceCompleteWorkingConfigurationNotifiesAllStepsAfterCallbackFailure() throws FlowUpdateException {
        final FailingStepConnector connector = new FailingStepConnector("step1");
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        connector.setFailOnStep(true);

        final List<VersionedConfigurationStep> configuration = List.of(
            createVersionedConfigurationStep("step1", Map.of("propA", "valueA")),
            createVersionedConfigurationStep("step2", Map.of("propB", "valueB")));

        assertThrows(FlowUpdateException.class, () -> connectorNode.replaceWorkingConfiguration(configuration));
        assertTrue(connector.wasOnConfigurationStepConfiguredCalled("step1"));
        assertTrue(connector.wasOnConfigurationStepConfiguredCalled("step2"));
    }

    @Test
    public void testReplaceCompleteWorkingConfigurationPreservesOriginalConfigurationWhenResolutionFails() throws FlowUpdateException {
        final TrackingConnector connector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        connectorNode.setConfiguration("original", createStepConfiguration(Map.of("property", "original-value")));

        final VersionedConnectorValueReference firstAssetReference = new VersionedConnectorValueReference();
        firstAssetReference.setValueType(ConnectorValueType.ASSET_REFERENCE.name());
        firstAssetReference.setAssetIds(Set.of("asset-1"));
        final VersionedConfigurationStep firstStep = new VersionedConfigurationStep();
        firstStep.setName("step1");
        firstStep.setProperties(Map.of("asset", firstAssetReference));

        final VersionedConnectorValueReference secondAssetReference = new VersionedConnectorValueReference();
        secondAssetReference.setValueType(ConnectorValueType.ASSET_REFERENCE.name());
        secondAssetReference.setAssetIds(Set.of("asset-2"));
        final VersionedConfigurationStep secondStep = new VersionedConfigurationStep();
        secondStep.setName("step2");
        secondStep.setProperties(Map.of("asset", secondAssetReference));
        when(assetManager.getAsset("asset-1")).thenReturn(Optional.empty());
        when(assetManager.getAsset("asset-2")).thenThrow(new IllegalStateException("Asset resolution failed"));

        assertThrows(IllegalStateException.class, () -> connectorNode.replaceWorkingConfiguration(List.of(firstStep, secondStep)));

        final MutableConnectorConfigurationContext configurationContext = connectorNode.getWorkingFlowContext().getConfigurationContext();
        assertEquals(Set.of("property"), configurationContext.getPropertyNames("original"));
        assertEquals("original-value", configurationContext.getProperty("original", "property").getValue());
        assertTrue(configurationContext.getPropertyNames("step1").isEmpty());
        assertTrue(configurationContext.getPropertyNames("step2").isEmpty());
        assertFalse(connector.wasOnConfigurationStepConfiguredCalled("step1"));
        assertFalse(connector.wasOnConfigurationStepConfiguredCalled("step2"));
    }

    @Test
    @Timeout(10)
    public void testReplaceWorkingConfigurationWaitsForWorkingContextRecreation() throws Exception {
        final BlockingWorkingFlowContextFactory blockingFlowContextFactory = new BlockingWorkingFlowContextFactory(flowContextFactory);
        flowContextFactory = blockingFlowContextFactory;

        final StandardConnectorNode connectorNode = createConnectorNode(new TrackingConnector());
        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("step1", createStepConfiguration(Map.of("propA", "oldA")));
        connectorNode.applyUpdate();
        blockingFlowContextFactory.blockNextWorkingContextCreation();

        final ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            final Future<?> recreationFuture = executor.submit(connectorNode::recreateWorkingFlowContext);
            assertTrue(blockingFlowContextFactory.awaitWorkingContextCreation(5, TimeUnit.SECONDS));

            final CountDownLatch replaceStarted = new CountDownLatch(1);
            final Future<?> replacementFuture = executor.submit(() -> {
                replaceStarted.countDown();
                connectorNode.replaceWorkingConfiguration(List.of(
                    createVersionedConfigurationStep("step1", Map.of("propA", "newA"))));
                return null;
            });
            assertTrue(replaceStarted.await(5, TimeUnit.SECONDS));

            try {
                assertThrows(TimeoutException.class, () -> replacementFuture.get(STOP_NOT_EXPECTED_MILLIS, TimeUnit.MILLISECONDS));
            } finally {
                blockingFlowContextFactory.releaseWorkingContextCreation();
            }

            recreationFuture.get(5, TimeUnit.SECONDS);
            replacementFuture.get(5, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }

        final ConnectorConfiguration workingConfiguration = connectorNode.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration();
        final NamedStepConfiguration namedStep = workingConfiguration.getNamedStepConfigurations().iterator().next();
        assertEquals(Map.of("propA", new StringLiteralValue("newA")), namedStep.configuration().getPropertyValues());
    }

    @Test
    public void testReplaceConnectorMigratesConfigurationUsingReplacement() throws FlowUpdateException, IOException {
        final StandardConnectorNode connectorNode = createConnectorNode(new TrackingConnector());
        connectorNode.setName("Orders Connector");
        connectorNode.setConfiguration("legacy", createStepConfiguration());

        // "Obsolete Property" is a value stored by the previous version that the replacement does not declare, and it
        // holds an Asset reference. Reverting to a version that no longer declares a property must discard the stored
        // value, because the replacement would otherwise report the Connector invalid for a property it does not know.
        connectorNode.setConfiguration("settings", new StepConfiguration(Map.of(
            "Greeting", new StringLiteralValue("Welcome"),
            "Obsolete Property", new AssetReference(Set.of("asset-1")))));

        final FrameworkFlowContext workingFlowContext = connectorNode.getWorkingFlowContext();
        final LegacyStepRemovingConnector replacement = new LegacyStepRemovingConnector();
        final BundleCoordinate replacementCoordinate = new BundleCoordinate("org.apache.nifi", "test-standard-connector-node", "2.0.0");

        // While the replacement is migrating, the Connector identifier is still registered to the previous version's
        // ClassLoader. Migration must run with the replacement's own ClassLoader instead.
        try (final InstanceClassLoader previousVersionClassLoader = new InstanceClassLoader(connectorNode.getIdentifier(), TrackingConnector.class.getName(), Set.of(), Set.of(), null)) {
            when(extensionManager.getInstanceClassLoader(connectorNode.getIdentifier())).thenReturn(previousVersionClassLoader);
            connectorNode.replaceConnector(replacement, replacementCoordinate, new MockComponentLog("ReplacementConnector", replacement));
        }

        assertEquals(Set.of(LegacyStepRemovingConnector.class.getClassLoader()), replacement.getMigrationClassLoaders());
        assertSame(replacement, connectorNode.getConnector());
        assertSame(workingFlowContext, connectorNode.getWorkingFlowContext());

        final MutableConnectorConfigurationContext configurationContext = connectorNode.getWorkingFlowContext().getConfigurationContext();
        assertTrue(configurationContext.getPropertyNames("legacy").isEmpty());
        assertEquals("Welcome", configurationContext.getProperty("settings", "Greeting").getValue());
        assertFalse(configurationContext.getPropertyNames("settings").contains("Obsolete Property"));

        // Discarding the stored value does not reclaim the Asset it referenced. Assets are reclaimed only when the user
        // applies a configuration, so an Asset remains available until then.
        verify(assetManager, never()).deleteAsset(anyString());

        // The replacement records Counters under the Connector's current name and the replacement's type
        replacement.getInitializationContext().adjustCounter("Rows Copied", 3, Map.of());
        assertEquals(3L, counterRepository.getCounter("Orders Connector (test-connector-id)", "Rows Copied").getValue());
        assertEquals(3L, counterRepository.getCounter("All LegacyStepRemovingConnector's", "Rows Copied").getValue());
    }

    @Test
    public void testReplaceConnectorWithGhostMarksExtensionMissing() throws FlowUpdateException {
        final StandardConnectorNode connectorNode = createConnectorNode(new TrackingConnector());
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("outgoing"), null, Map.of(), new Bundle("org.apache.nifi", "test-standard-connector-node", "1.0.0"));
        final GhostConnector ghostConnector = new GhostConnector(connectorNode.getIdentifier(), connectorNode.getCanonicalClassName(), new Exception("Instantiation failed"));
        replaceConnector(connectorNode, ghostConnector, "2.0.0");

        assertSame(ghostConnector, connectorNode.getConnector());
        assertTrue(connectorNode.isExtensionMissing());
        assertFalse(connectorNode.isPendingFlowEvolution());
        assertEquals(FlowEvolutionStatus.INACTIVE, connectorNode.getReportedFlowEvolutionStatus());
        assertEquals("(Missing) TrackingConnector", connectorNode.getComponentType());

        final ConnectorAction startWhileGhosted = findAction(connectorNode, "START");
        assertFalse(startWhileGhosted.isAllowed());
        assertTrue(startWhileGhosted.getReasonNotAllowed().contains("extension is missing"), startWhileGhosted.getReasonNotAllowed());
        final IllegalStateException ghostStartFailure = assertThrows(IllegalStateException.class, connectorNode::verifyCanStart);
        assertTrue(ghostStartFailure.getMessage().contains("extension is missing"), ghostStartFailure.getMessage());

        connectorNode.markManagedFlowRestoreFailed();
        replaceConnector(connectorNode, new TrackingConnector(), "2.0.0");
        connectorNode.performValidation();

        assertFalse(connectorNode.isExtensionMissing());
        assertTrue(connectorNode.isPendingFlowEvolution());
        assertTrue(connectorNode.isManagedFlowRestoreFailed());
        final ConnectorAction start = findAction(connectorNode, "START");
        assertFalse(start.isAllowed());
        assertTrue(start.getReasonNotAllowed().contains("restart NiFi"), start.getReasonNotAllowed());
        final IllegalStateException failure = assertThrows(IllegalStateException.class, connectorNode::verifyCanStart);
        assertTrue(failure.getMessage().contains("restart NiFi"), failure.getMessage());
    }

    @Test
    public void testReplaceConnectorRestoresConfigurationWhenCallbackFails() throws FlowUpdateException {
        final TrackingConnector original = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(original);
        seedActiveConfiguration(connectorNode, "active-step", Map.of("active-property", new StringLiteralValue("active-value")));
        connectorNode.setConfiguration("step", createStepConfiguration());
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("outgoing"), null, Map.of(), new Bundle("org.apache.nifi", "test-standard-connector-node", "1.0.0"));
        final ConnectorFlowSnapshot originalSnapshot = connectorNode.getAuthoritativeFlowSnapshot();
        final FrameworkFlowContext originalWorkingFlowContext = connectorNode.getWorkingFlowContext();
        final FailingStepConnector replacement = new FailingStepConnector("step") {
            @Override
            public void migrateProperties(final ConnectorPropertyConfiguration configuration) {
                configuration.removeStep("active-step");
            }
        };
        replacement.setFailOnStep(true);
        final BundleCoordinate replacementCoordinate = new BundleCoordinate("org.apache.nifi", "test-standard-connector-node", "2.0.0");

        assertThrows(FlowUpdateException.class,
            () -> connectorNode.replaceConnector(replacement, replacementCoordinate, new MockComponentLog("ReplacementConnector", replacement)));

        assertSame(original, connectorNode.getConnector());
        assertNotSame(originalWorkingFlowContext, connectorNode.getWorkingFlowContext());
        assertEquals("active-value", connectorNode.getActiveFlowContext().getConfigurationContext().getProperty("active-step", "active-property").getValue());
        assertEquals("testValue", connectorNode.getWorkingFlowContext().getConfigurationContext().getProperty("step", "testProperty").getValue());
        assertEquals("1.0.0", connectorNode.getWorkingFlowContext().getBundle().getVersion());
        assertSame(originalSnapshot, connectorNode.getAuthoritativeFlowSnapshot());
        assertFalse(connectorNode.isPendingFlowEvolution());
        assertEquals("1.0.0", connectorNode.getBundleCoordinate().getVersion());
    }

    @Test
    public void testReplaceConnectorRetainsOriginalConfigurationWhenResolutionFails() throws FlowUpdateException {
        final SecretReference originalFirstReference = new SecretReference("provider", "Provider", "first", "Provider.first");
        final SecretReference originalSecondReference = new SecretReference("provider", "Provider", "second", "Provider.second");
        final SecretReference replacementFirstReference = new SecretReference("provider", "Provider", "replacement-first", "Provider.replacement-first");
        final SecretReference replacementSecondReference = new SecretReference("provider", "Provider", "replacement-second", "Provider.replacement-second");
        final Secret resolvedSecret = mock(Secret.class);
        final AtomicBoolean failResolution = new AtomicBoolean();
        final AtomicInteger replacementFirstResolutionCount = new AtomicInteger();
        when(secretsManager.getSecrets(anySet())).thenAnswer(invocation -> {
            final Map<SecretReference, Secret> resolvedSecrets = new HashMap<>();
            final Set<SecretReference> references = invocation.getArgument(0);
            for (final SecretReference reference : references) {
                if (failResolution.get() && replacementFirstReference.equals(reference) && replacementFirstResolutionCount.incrementAndGet() == 2) {
                    throw new IllegalStateException("Secret resolution failed");
                }
                resolvedSecrets.put(reference, resolvedSecret);
            }
            return resolvedSecrets;
        });

        final TrackingConnector original = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(original, secretsManager);
        seedActiveConfiguration(connectorNode, "first", Map.of("secret", originalFirstReference));
        seedActiveConfiguration(connectorNode, "second", Map.of("secret", originalSecondReference));
        final TrackingConnector replacement = new TrackingConnector() {
            @Override
            public void migrateProperties(final ConnectorPropertyConfiguration configuration) {
                configuration.forStep("first").setValueReference("secret", replacementFirstReference);
                configuration.forStep("second").setValueReference("secret", replacementSecondReference);
            }
        };
        failResolution.set(true);
        final BundleCoordinate replacementCoordinate = new BundleCoordinate("org.apache.nifi", "test-standard-connector-node", "2.0.0");

        assertThrows(IllegalStateException.class,
            () -> connectorNode.replaceConnector(replacement, replacementCoordinate, new MockComponentLog("ReplacementConnector", replacement)));

        final ConnectorConfiguration activeConfiguration = connectorNode.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration();
        final ConnectorConfiguration workingConfiguration = connectorNode.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration();
        assertSame(original, connectorNode.getConnector());
        assertEquals("1.0.0", connectorNode.getBundleCoordinate().getVersion());
        assertEquals("1.0.0", connectorNode.getActiveFlowContext().getBundle().getVersion());
        assertEquals("1.0.0", connectorNode.getWorkingFlowContext().getBundle().getVersion());
        assertEquals(originalFirstReference, activeConfiguration.getNamedStepConfiguration("first").configuration().getPropertyValues().get("secret"));
        assertEquals(originalSecondReference, activeConfiguration.getNamedStepConfiguration("second").configuration().getPropertyValues().get("secret"));
        assertEquals(originalFirstReference, workingConfiguration.getNamedStepConfiguration("first").configuration().getPropertyValues().get("secret"));
        assertEquals(originalSecondReference, workingConfiguration.getNamedStepConfiguration("second").configuration().getPropertyValues().get("secret"));
    }

    @Test
    public void testReplaceConnectorRetainsOriginalStateWhenWorkingContextReloadFails() throws FlowUpdateException {
        final ReloadFailingFlowContextFactory reloadFailingFlowContextFactory = new ReloadFailingFlowContextFactory(flowContextFactory);
        flowContextFactory = reloadFailingFlowContextFactory;
        final TrackingConnector original = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(original);
        seedActiveConfiguration(connectorNode, "active-step", Map.of("property", new StringLiteralValue("active-value")));
        connectorNode.setConfiguration("working-step", createStepConfiguration(Map.of("property", "working-value")));
        final TrackingConnector replacement = new TrackingConnector() {
            @Override
            public void migrateProperties(final ConnectorPropertyConfiguration configuration) {
                configuration.removeStep("active-step");
                configuration.removeStep("working-step");
            }
        };
        reloadFailingFlowContextFactory.failWorkingContextReload();
        final BundleCoordinate replacementCoordinate = new BundleCoordinate("org.apache.nifi", "test-standard-connector-node", "2.0.0");

        assertThrows(IllegalStateException.class,
            () -> connectorNode.replaceConnector(replacement, replacementCoordinate, new MockComponentLog("ReplacementConnector", replacement)));

        assertSame(original, connectorNode.getConnector());
        assertEquals("1.0.0", connectorNode.getBundleCoordinate().getVersion());
        assertEquals("1.0.0", connectorNode.getActiveFlowContext().getBundle().getVersion());
        assertEquals("1.0.0", connectorNode.getWorkingFlowContext().getBundle().getVersion());
        assertEquals("active-value", connectorNode.getActiveFlowContext().getConfigurationContext().getProperty("active-step", "property").getValue());
        assertEquals("working-value", connectorNode.getWorkingFlowContext().getConfigurationContext().getProperty("working-step", "property").getValue());
    }

    @Test
    public void testReplaceConnectorRetainsOriginalStateWhenActiveContextReloadFails() throws FlowUpdateException {
        final ReloadFailingFlowContextFactory reloadFailingFlowContextFactory = new ReloadFailingFlowContextFactory(flowContextFactory);
        flowContextFactory = reloadFailingFlowContextFactory;
        final TrackingConnector original = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(original);
        seedActiveConfiguration(connectorNode, "active-step", Map.of("property", new StringLiteralValue("active-value")));
        connectorNode.setConfiguration("working-step", createStepConfiguration(Map.of("property", "working-value")));
        final TrackingConnector replacement = new TrackingConnector() {
            @Override
            public void migrateProperties(final ConnectorPropertyConfiguration configuration) {
                configuration.removeStep("active-step");
                configuration.removeStep("working-step");
            }
        };
        reloadFailingFlowContextFactory.failActiveContextReload();
        final BundleCoordinate replacementCoordinate = new BundleCoordinate("org.apache.nifi", "test-standard-connector-node", "2.0.0");

        assertThrows(IllegalStateException.class,
            () -> connectorNode.replaceConnector(replacement, replacementCoordinate, new MockComponentLog("ReplacementConnector", replacement)));

        assertSame(original, connectorNode.getConnector());
        assertEquals("1.0.0", connectorNode.getBundleCoordinate().getVersion());
        assertEquals("1.0.0", connectorNode.getActiveFlowContext().getBundle().getVersion());
        assertEquals("1.0.0", connectorNode.getWorkingFlowContext().getBundle().getVersion());
        assertEquals("active-value", connectorNode.getActiveFlowContext().getConfigurationContext().getProperty("active-step", "property").getValue());
        assertEquals("working-value", connectorNode.getWorkingFlowContext().getConfigurationContext().getProperty("working-step", "property").getValue());
    }


    private void replaceConnector(final StandardConnectorNode connectorNode, final Connector replacement, final String version) throws FlowUpdateException {
        final BundleCoordinate replacementCoordinate = new BundleCoordinate("org.apache.nifi", "test-standard-connector-node", version);
        connectorNode.replaceConnector(replacement, replacementCoordinate, new MockComponentLog("ReplacementConnector", replacement));
    }

    private static ConnectorAction findAction(final StandardConnectorNode connectorNode, final String actionName) {
        return connectorNode.getAvailableActions().stream()
            .filter(action -> actionName.equals(action.getName()))
            .findFirst()
            .orElseThrow();
    }

    @Test
    @Timeout(10)
    public void testRecreationRefreshDoesNotOverwriteConcurrentReplace() throws Exception {
        final CountDownLatch refreshStarted = new CountDownLatch(1);
        final CountDownLatch permitRefresh = new CountDownLatch(1);
        final AtomicBoolean blockNextRefresh = new AtomicBoolean();
        final AtomicReference<String> refreshingStepName = new AtomicReference<>();
        final TrackingConnector trackingConnector = new TrackingConnector() {
            @Override
            protected void onStepConfigured(final String stepName, final FlowContext workingContext) throws FlowUpdateException {
                if (!blockNextRefresh.compareAndSet(true, false)) {
                    return;
                }

                refreshingStepName.set(stepName);
                refreshStarted.countDown();
                try {
                    permitRefresh.await();
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new FlowUpdateException("Interrupted while waiting to refresh the working flow context", e);
                }
            }
        };

        final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);
        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("step1", createStepConfiguration(Map.of("propA", "oldA")));
        connectorNode.setConfiguration("step2", createStepConfiguration(Map.of("propA", "oldB")));
        connectorNode.applyUpdate();
        blockNextRefresh.set(true);

        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            final Future<?> recreationFuture = executor.submit(connectorNode::recreateWorkingFlowContext);
            final String replacedStepName;
            try {
                assertTrue(refreshStarted.await(5, TimeUnit.SECONDS));
                replacedStepName = "step1".equals(refreshingStepName.get()) ? "step2" : "step1";
                connectorNode.replaceWorkingConfiguration(List.of(
                    createVersionedConfigurationStep("step1",
                        Map.of("propA", "step1".equals(replacedStepName) ? "newA" : "oldA")),
                    createVersionedConfigurationStep("step2",
                        Map.of("propA", "step2".equals(replacedStepName) ? "newA" : "oldB"))));
            } finally {
                permitRefresh.countDown();
            }

            recreationFuture.get(5, TimeUnit.SECONDS);

            final ConnectorConfiguration workingConfiguration = connectorNode.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration();
            final NamedStepConfiguration namedStep = workingConfiguration.getNamedStepConfiguration(replacedStepName);
            assertEquals(Map.of("propA", new StringLiteralValue("newA")), namedStep.configuration().getPropertyValues());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(10)
    public void testOnConfigurationStepConfiguredCanWaitForWorkingContextRecreation() throws Exception {
        final AtomicReference<StandardConnectorNode> nodeReference = new AtomicReference<>();
        final AtomicBoolean waitForWorkingContextRecreation = new AtomicBoolean();
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            final TrackingConnector trackingConnector = new TrackingConnector() {
                @Override
                protected void onStepConfigured(final String stepName, final FlowContext workingContext) throws FlowUpdateException {
                    if (!waitForWorkingContextRecreation.compareAndSet(true, false)) {
                        return;
                    }

                    final StandardConnectorNode connectorNode = nodeReference.get();
                    try {
                        executor.submit(connectorNode::recreateWorkingFlowContext).get(5, TimeUnit.SECONDS);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new FlowUpdateException("Interrupted while waiting to recreate the working flow context", e);
                    } catch (final ExecutionException | TimeoutException e) {
                        throw new FlowUpdateException("Failed to recreate the working flow context from onConfigurationStepConfigured", e);
                    }
                }
            };

            final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);
            nodeReference.set(connectorNode);
            connectorNode.transitionStateForUpdating();
            connectorNode.prepareForUpdate();
            waitForWorkingContextRecreation.set(true);
            connectorNode.setConfiguration("step1", createStepConfiguration(Map.of("propA", "valueA")));
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testApplyMigratedConfigurationReturnsMergedConfigurationWithoutMutatingActive() throws FlowUpdateException {
        final TrackingConnector trackingConnector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);

        // Populate the active configuration with pre-migration values.
        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("stepA", createStepConfiguration(Map.of("propA", "before-migration")));
        connectorNode.setConfiguration("stepB", createStepConfiguration(Map.of("propB", "before-migration")));
        connectorNode.applyUpdate();

        // Build the merged working configuration the way the migration context does: clone the active configuration,
        // merge new values onto stepA, and replace stepB wholesale.
        final MutableConnectorConfigurationContext working = connectorNode.getActiveFlowContext().getConfigurationContext().clone();
        working.setProperties("stepA", createStepConfiguration(Map.of("propA", "after-migration", "propC", "added-by-merge")));
        working.replaceProperties("stepB", createStepConfiguration(Map.of("propB-renamed", "after-migration")));

        final ConnectorConfiguration merged = connectorNode.applyMigratedConfiguration(working);

        // The returned merged configuration must reflect the applied changes...
        final NamedStepConfiguration mergedStepA = merged.getNamedStepConfiguration("stepA");
        assertEquals(new StringLiteralValue("after-migration"), mergedStepA.configuration().getPropertyValues().get("propA"));
        assertEquals(new StringLiteralValue("added-by-merge"), mergedStepA.configuration().getPropertyValues().get("propC"));
        final NamedStepConfiguration mergedStepB = merged.getNamedStepConfiguration("stepB");
        assertEquals(Map.of("propB-renamed", new StringLiteralValue("after-migration")), mergedStepB.configuration().getPropertyValues());

        // ...but the active configuration must still hold the pre-migration values. This is the durability boundary:
        // the migration outcome is only persisted onto active when commitMigratedConfiguration runs after the state
        // phase succeeds.
        assertEquals(Map.of("propA", new StringLiteralValue("before-migration")), activeStepProperties(connectorNode, "stepA"));
        assertEquals(Map.of("propB", new StringLiteralValue("before-migration")), activeStepProperties(connectorNode, "stepB"));
    }

    @Test
    public void testCommitMigratedConfigurationWritesMergedConfigurationOntoActive() throws FlowUpdateException {
        final TrackingConnector trackingConnector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(trackingConnector);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("stepA", createStepConfiguration(Map.of("propA", "before-migration")));
        connectorNode.setConfiguration("stepB", createStepConfiguration(Map.of("propB", "before-migration")));
        connectorNode.applyUpdate();

        final MutableConnectorConfigurationContext working = connectorNode.getActiveFlowContext().getConfigurationContext().clone();
        working.setProperties("stepA", createStepConfiguration(Map.of("propA", "after-migration")));
        working.replaceProperties("stepB", createStepConfiguration(Map.of("propB-renamed", "after-migration")));

        final ConnectorConfiguration merged = connectorNode.applyMigratedConfiguration(working);
        connectorNode.commitMigratedConfiguration(merged);

        assertEquals(Map.of("propA", new StringLiteralValue("after-migration")), activeStepProperties(connectorNode, "stepA"));
        // replaceProperties removed propB and introduced propB-renamed.
        assertEquals(Map.of("propB-renamed", new StringLiteralValue("after-migration")), activeStepProperties(connectorNode, "stepB"));

        // Flow saves write the active configuration from the authoritative snapshot, so it must hold the migrated configuration.
        final ConnectorConfiguration snapshotConfiguration = connectorNode.getAuthoritativeFlowSnapshot().activeConfiguration();
        assertEquals(Map.of("propA", new StringLiteralValue("after-migration")), snapshotConfiguration.getNamedStepConfiguration("stepA").configuration().getPropertyValues());
    }

    @Test
    public void testCommitMigratedConfigurationRejectsNullMergedConfiguration() throws FlowUpdateException {
        final StandardConnectorNode connectorNode = createConnectorNode();
        assertThrows(NullPointerException.class, () -> connectorNode.commitMigratedConfiguration(null));
    }

    private static Map<String, ConnectorValueReference> activeStepProperties(final StandardConnectorNode connectorNode, final String stepName) {
        final ConnectorConfiguration activeConfig = connectorNode.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration();
        final NamedStepConfiguration namedStep = activeConfig.getNamedStepConfiguration(stepName);
        return namedStep == null ? Map.of() : namedStep.configuration().getPropertyValues();
    }

    @Test
    public void testDiscardWorkingConfigurationContinuesOnStepFailure() throws FlowUpdateException {
        final FailingStepConnector failingStepConnector = new FailingStepConnector("failingStep");
        final StandardConnectorNode connectorNode = createConnectorNode(failingStepConnector);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("failingStep", createStepConfiguration(Map.of("prop1", "value1")));
        connectorNode.setConfiguration("successStep", createStepConfiguration(Map.of("prop2", "value2")));
        connectorNode.applyUpdate();

        failingStepConnector.reset();
        failingStepConnector.setFailOnStep(true);

        connectorNode.discardWorkingConfiguration();

        assertTrue(failingStepConnector.wasOnConfigurationStepConfiguredCalled("successStep"));
    }

    @Test
    public void testVerifyConfigurationStepSurfacesInvalidValidationResults() throws FlowUpdateException {
        final ValidationFailingConnector validationFailingConnector = new ValidationFailingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(validationFailingConnector);
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep("testStep", new StepConfiguration(Map.of("testProperty", new StringLiteralValue("invalidValue"))));

        assertFalse(results.isEmpty());
        final List<ConfigVerificationResult> failedResults = results.stream()
            .filter(result -> result.getOutcome() == ConfigVerificationResult.Outcome.FAILED)
            .toList();
        assertFalse(failedResults.isEmpty());

        final ConfigVerificationResult failedResult = failedResults.getFirst();
        assertEquals("Property Validation - Test Property", failedResult.getVerificationStepName());
        assertEquals("Test Property", failedResult.getSubject());
        assertEquals("The property value is invalid", failedResult.getExplanation());
    }

    @Test
    public void testVerifyConfigurationStepIncludesApplicableDefaultsAndExplicitOverrides() throws FlowUpdateException {
        final DefaultValueVerifyingConnector connector = new DefaultValueVerifyingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("settings", new StepConfiguration(Map.of("Greeting", new StringLiteralValue("Hello"))));
        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep(
            "settings", new StepConfiguration(Map.of("Greeting", new StringLiteralValue("Welcome"))));

        assertEquals(ConfigVerificationResult.Outcome.SUCCESSFUL, results.getFirst().getOutcome());
        assertEquals("Welcome", connector.getVerifiedGreeting());
        assertEquals("1", connector.getVerifiedRepeatCount());

        connectorNode.setConfiguration("settings", new StepConfiguration(Map.of("Repeat Count", new StringLiteralValue("2"))));
        connectorNode.verifyConfigurationStep("settings", new StepConfiguration(Map.of("Greeting", new StringLiteralValue("Hello again"))));

        assertEquals("Hello again", connector.getVerifiedGreeting());
        assertEquals("2", connector.getVerifiedRepeatCount());
    }

    @Test
    public void testVerifyConfigurationStepSkipsSecretReferenceWhenPropertyDependenciesNotMet() throws FlowUpdateException {
        // Use a SecretsManager that fails the test if it is consulted. This isolates the dependency-skip path: a regression
        // that stopped short-circuiting on unsatisfied dependencies would surface the lookup attempt as a hard failure here
        // instead of silently being masked by the empty-stub filter or by a null-returning mock.
        final SecretsManager strictSecretsManager = mock(SecretsManager.class);
        when(strictSecretsManager.getSecrets(anySet(), anyBoolean()))
            .thenThrow(new AssertionError("SecretsManager.getSecrets must not be called when property dependencies are not satisfied"));

        final DependentSecretVerifyConnector connector = new DependentSecretVerifyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector, strictSecretsManager);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();

        // SecretReference is fully populated so isEmptySecretReference cannot carry this test; only the dependency-aware
        // filter should prevent the SecretsManager lookup.
        final Map<String, ConnectorValueReference> propertyValues = new HashMap<>();
        propertyValues.put("Mode", new StringLiteralValue("OFF"));
        propertyValues.put("SecretKey", new SecretReference("pid", "My Provider", "my-secret", "My Provider.my-secret"));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep("authStep", new StepConfiguration(propertyValues));

        assertTrue(results.stream().noneMatch(result -> result.getOutcome() == ConfigVerificationResult.Outcome.FAILED), results::toString);
        assertTrue(connector.verifyInvoked);
    }

    @Test
    public void testVerifyConfigurationStepSurfacesRequiredErrorForEmptySecretReference() throws FlowUpdateException {
        final RequiredSecretConnector connector = new RequiredSecretConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();

        // Structurally-empty SECRET_REFERENCE (only providerName populated) for a required, non-dependent secret property.
        // Without the empty-stub filter this would surface as "[null] could not be found"; with it, the connector's
        // required-property validation should produce "<name> is required" instead.
        final Map<String, ConnectorValueReference> propertyValues = new HashMap<>();
        propertyValues.put(REQUIRED_SECRET, new SecretReference(null, "My Provider", null, null));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep(REQUIRED_STEP, new StepConfiguration(propertyValues));

        final List<ConfigVerificationResult> failures = results.stream()
            .filter(result -> result.getOutcome() == ConfigVerificationResult.Outcome.FAILED)
            .toList();
        assertFalse(failures.isEmpty(), () -> "Expected a required-property failure, got: " + results);
        assertTrue(failures.stream().noneMatch(result -> {
            final String explanation = result.getExplanation();
            return explanation != null && explanation.contains("could not be found");
        }), () -> "Empty SECRET_REFERENCE should not surface as a missing secret, got: " + failures);
        assertTrue(failures.stream().anyMatch(result -> {
            final String explanation = result.getExplanation();
            return explanation != null && explanation.contains("RequiredSecret is required");
        }), () -> "Expected required-property failure, got: " + failures);
    }

    @Test
    public void testPerformValidationSurfacesRequiredErrorForEmptySecretReferenceInActiveContext() throws FlowUpdateException {
        final RequiredSecretConnector connector = new RequiredSecretConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        // Place a structurally-empty SECRET_REFERENCE into the working context, then applyUpdate so it lives in the
        // active context. performValidation runs against the active context and exercises the steady-state validation
        // code path (validatePropertyReferences -> resolvePropertyReferences for each step).
        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        final Map<String, ConnectorValueReference> propertyValues = new HashMap<>();
        propertyValues.put(REQUIRED_SECRET, new SecretReference(null, "My Provider", null, null));
        connectorNode.setConfiguration(REQUIRED_STEP, new StepConfiguration(propertyValues));
        connectorNode.applyUpdate();

        final ValidationState state = connectorNode.performValidation();

        assertEquals(ValidationStatus.INVALID, state.getStatus(), () -> "Expected INVALID validation state, got: " + state);
        final Collection<ValidationResult> errors = state.getValidationErrors();
        assertTrue(errors.stream().noneMatch(result -> {
            final String explanation = result.getExplanation();
            return explanation != null && explanation.contains("could not be found");
        }), () -> "Empty SECRET_REFERENCE should not surface as a missing secret in active validation, got: " + errors);
        assertTrue(errors.stream().anyMatch(result -> {
            final String explanation = result.getExplanation();
            return explanation != null && explanation.contains("RequiredSecret is required");
        }), () -> "Expected required-property failure in active validation, got: " + errors);
    }

    @Test
    public void testVerifyConfigurationStepResolvesSecretsBypassingCache() throws FlowUpdateException {
        final SecretsManager recordingSecretsManager = mock(SecretsManager.class);
        when(recordingSecretsManager.getSecrets(anySet(), anyBoolean())).thenReturn(Collections.emptyMap());

        final DependentSecretVerifyConnector connector = new DependentSecretVerifyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector, recordingSecretsManager);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();

        final Map<String, ConnectorValueReference> propertyValues = new HashMap<>();
        propertyValues.put("Mode", new StringLiteralValue("WITH_SECRET"));
        propertyValues.put("SecretKey", new SecretReference("pid", "My Provider", "my-secret", "My Provider.my-secret"));

        connectorNode.verifyConfigurationStep("authStep", new StepConfiguration(propertyValues));

        verify(recordingSecretsManager).getSecrets(anySet(), eq(false));
    }

    @Test
    public void testPerformValidationResolvesSecretsUsingCache() throws FlowUpdateException {
        final SecretsManager recordingSecretsManager = mock(SecretsManager.class);
        when(recordingSecretsManager.getAllSecrets()).thenReturn(List.of());
        when(recordingSecretsManager.getSecrets(anySet(), anyBoolean())).thenReturn(Collections.emptyMap());

        final DependentSecretVerifyConnector connector = new DependentSecretVerifyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector, recordingSecretsManager);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        final Map<String, ConnectorValueReference> propertyValues = new HashMap<>();
        propertyValues.put("Mode", new StringLiteralValue("WITH_SECRET"));
        propertyValues.put("SecretKey", new SecretReference("pid", "My Provider", "my-secret", "My Provider.my-secret"));
        connectorNode.setConfiguration("authStep", new StepConfiguration(propertyValues));
        connectorNode.applyUpdate();

        connectorNode.performValidation();

        verify(recordingSecretsManager, atLeastOnce()).getSecrets(anySet(), eq(true));
    }

    @Test
    public void testVerifyConfigurationStepWithoutOverridesReportsUnknownWorkingAsset() throws FlowUpdateException {
        final AssetVerifyConnector connector = new AssetVerifyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        when(assetManager.getAsset("unknown-asset")).thenReturn(Optional.empty());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(ASSET_STEP, new StepConfiguration(Map.of(ASSET_PROPERTY, new AssetReference(Set.of("unknown-asset")))));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep(ASSET_STEP, new StepConfiguration(Map.of()));

        assertEquals(List.of("The referenced asset [unknown-asset] could not be found"), getFailureExplanations(results));
        final List<String> subjects = results.stream()
            .filter(result -> result.getOutcome() == ConfigVerificationResult.Outcome.FAILED)
            .map(ConfigVerificationResult::getSubject)
            .toList();
        assertEquals(List.of(ASSET_STEP + " / " + ASSET_PROPERTY), subjects);
        assertFalse(connector.isVerifyInvoked());
    }

    @Test
    public void testVerifyConfigurationStepWithoutOverridesReportsWorkingAssetWithMissingFile(@TempDir final Path tempDir) throws FlowUpdateException {
        final AssetVerifyConnector connector = new AssetVerifyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        mockAsset("missing-file-asset", tempDir.resolve("missing.txt").toFile());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(ASSET_STEP, new StepConfiguration(Map.of(ASSET_PROPERTY, new AssetReference(Set.of("missing-file-asset")))));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep(ASSET_STEP, new StepConfiguration(Map.of()));

        assertEquals(List.of("The referenced asset [missing-file-asset] could not be found"), getFailureExplanations(results));
        assertFalse(connector.isVerifyInvoked());
    }

    @Test
    public void testVerifyConfigurationStepWithoutOverridesReportsOnlyMissingAssetsOfReference(@TempDir final Path tempDir) throws FlowUpdateException, IOException {
        final AssetVerifyConnector connector = new AssetVerifyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        mockAsset("present-asset", Files.createFile(tempDir.resolve("present.txt")).toFile());
        mockAsset("missing-file-asset", tempDir.resolve("missing.txt").toFile());
        when(assetManager.getAsset("unknown-asset")).thenReturn(Optional.empty());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(ASSET_STEP, new StepConfiguration(Map.of(ASSET_PROPERTY,
            new AssetReference(Set.of("present-asset", "missing-file-asset", "unknown-asset")))));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep(ASSET_STEP, new StepConfiguration(Map.of()));

        final List<String> explanations = getFailureExplanations(results);
        assertEquals(2, explanations.size(), explanations::toString);
        assertTrue(explanations.contains("The referenced asset [missing-file-asset] could not be found"), explanations::toString);
        assertTrue(explanations.contains("The referenced asset [unknown-asset] could not be found"), explanations::toString);
        assertFalse(connector.isVerifyInvoked());
    }

    @Test
    public void testVerifyConfigurationStepWithoutOverridesSucceedsWhenWorkingAssetExists(@TempDir final Path tempDir) throws FlowUpdateException, IOException {
        final AssetVerifyConnector connector = new AssetVerifyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        mockAsset("present-asset", Files.createFile(tempDir.resolve("present.txt")).toFile());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(ASSET_STEP, new StepConfiguration(Map.of(ASSET_PROPERTY, new AssetReference(Set.of("present-asset")))));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep(ASSET_STEP, new StepConfiguration(Map.of()));

        assertTrue(getFailureExplanations(results).isEmpty(), results::toString);
        assertTrue(connector.isVerifyInvoked());
    }

    @Test
    public void testVerifyConfigurationStepOverrideReplacesMissingWorkingAsset(@TempDir final Path tempDir) throws FlowUpdateException, IOException {
        final AssetVerifyConnector connector = new AssetVerifyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        mockAsset("present-asset", Files.createFile(tempDir.resolve("present.txt")).toFile());
        when(assetManager.getAsset("unknown-asset")).thenReturn(Optional.empty());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(ASSET_STEP, new StepConfiguration(Map.of(ASSET_PROPERTY, new AssetReference(Set.of("unknown-asset")))));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep(ASSET_STEP,
            new StepConfiguration(Map.of(ASSET_PROPERTY, new AssetReference(Set.of("present-asset")))));

        assertTrue(getFailureExplanations(results).isEmpty(), results::toString);
        assertTrue(connector.isVerifyInvoked());
    }

    @Test
    public void testVerifyConfigurationStepWithoutOverridesReportsMissingWorkingSecret() throws FlowUpdateException {
        final SecretReference secretReference = new SecretReference("pid", "My Provider", "my-secret", "My Provider.my-secret");
        final Map<SecretReference, Secret> missingSecrets = new HashMap<>();
        missingSecrets.put(secretReference, null);
        final SecretsManager missingSecretsManager = mock(SecretsManager.class);
        when(missingSecretsManager.getSecrets(anySet())).thenReturn(missingSecrets);
        when(missingSecretsManager.getSecrets(anySet(), anyBoolean())).thenReturn(missingSecrets);

        final DependentSecretVerifyConnector connector = new DependentSecretVerifyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector, missingSecretsManager);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        final Map<String, ConnectorValueReference> propertyValues = new HashMap<>();
        propertyValues.put("Mode", new StringLiteralValue("WITH_SECRET"));
        propertyValues.put("SecretKey", secretReference);
        connectorNode.setConfiguration("authStep", new StepConfiguration(propertyValues));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep("authStep", new StepConfiguration(Map.of()));

        assertEquals(List.of("The referenced secret [My Provider.my-secret] could not be found"), getFailureExplanations(results));
        final List<String> subjects = results.stream()
            .filter(result -> result.getOutcome() == ConfigVerificationResult.Outcome.FAILED)
            .map(ConfigVerificationResult::getSubject)
            .toList();
        assertEquals(List.of("authStep / SecretKey"), subjects);
        assertFalse(connector.verifyInvoked);
        verify(missingSecretsManager).getSecrets(Set.of(secretReference), false);
    }

    @Test
    public void testVerifyConfigurationStepWithoutOverridesReportsWorkingExplicitValueForSecretProperty() throws FlowUpdateException {
        final RequiredSecretConnector connector = new RequiredSecretConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(REQUIRED_STEP, new StepConfiguration(Map.of(REQUIRED_SECRET, new StringLiteralValue("plain-text"))));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep(REQUIRED_STEP, new StepConfiguration(Map.of()));

        assertEquals(List.of("This property must be configured with a Secret reference"), getFailureExplanations(results));
    }

    @Test
    public void testVerifyConfigurationStepWithoutOverridesReportsWorkingSecretReferenceForExplicitProperty() throws FlowUpdateException {
        final DependentSecretVerifyConnector connector = new DependentSecretVerifyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("authStep", new StepConfiguration(Map.of("Mode", new SecretReference("pid", "My Provider", "my-secret", "My Provider.my-secret"))));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep("authStep", new StepConfiguration(Map.of()));

        assertEquals(List.of("This property must be configured with an Explicit value"), getFailureExplanations(results));
        assertFalse(connector.verifyInvoked);
    }

    @Test
    public void testVerifyConfigurationStepWithoutOverridesUsesCurrentValueOfWorkingSecret() throws FlowUpdateException {
        final SecretReference secretReference = new SecretReference("pid", "My Provider", "my-secret", "My Provider.my-secret");
        final Secret cachedSecret = mock(Secret.class);
        when(cachedSecret.getValue()).thenReturn(FIRST_SECRET_VALUE);
        final Secret currentSecret = mock(Secret.class);
        when(currentSecret.getValue()).thenReturn(SECOND_SECRET_VALUE);
        when(secretsManager.getSecrets(anySet())).thenReturn(Map.of(secretReference, cachedSecret));
        when(secretsManager.getSecrets(anySet(), eq(true))).thenReturn(Map.of(secretReference, cachedSecret));
        when(secretsManager.getSecrets(anySet(), eq(false))).thenReturn(Map.of(secretReference, currentSecret));

        final SecretRecordingVerifyConnector connector = new SecretRecordingVerifyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector, secretsManager);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(REQUIRED_STEP, new StepConfiguration(Map.of(REQUIRED_SECRET, secretReference)));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep(REQUIRED_STEP, new StepConfiguration(Map.of()));

        assertTrue(getFailureExplanations(results).isEmpty(), results::toString);
        assertEquals(SECOND_SECRET_VALUE, connector.getValidatedSecret());
        assertEquals(SECOND_SECRET_VALUE, connector.getVerifiedSecret());
    }

    @Test
    public void testPerformValidationReportsActiveAssetWithMissingFile(@TempDir final Path tempDir) throws FlowUpdateException {
        final StandardConnectorNode connectorNode = createConnectorNode(new AssetVerifyConnector());
        mockAsset("missing-file-asset", tempDir.resolve("missing.txt").toFile());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(ASSET_STEP, new StepConfiguration(Map.of(ASSET_PROPERTY, new AssetReference(Set.of("missing-file-asset")))));
        connectorNode.applyUpdate();

        final ValidationState state = connectorNode.performValidation();

        assertEquals(ValidationStatus.INVALID, state.getStatus(), state::toString);
        final List<String> explanations = state.getValidationErrors().stream()
            .map(ValidationResult::getExplanation)
            .toList();
        assertEquals(List.of("The referenced asset [missing-file-asset] could not be found"), explanations);
        final List<String> subjects = state.getValidationErrors().stream()
            .map(ValidationResult::getSubject)
            .toList();
        assertEquals(List.of(ASSET_STEP + " / " + ASSET_PROPERTY), subjects);
    }

    @Test
    public void testPerformValidationReportsMissingActiveSecret() throws FlowUpdateException {
        final SecretReference missingSecretReference = new SecretReference("pid", "My Provider", "missing-secret", "My Provider.missing-secret");
        final StandardConnectorNode connectorNode = createConnectorNode(new DependentSecretVerifyConnector(), createSecretsManager(Map.of()));

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("authStep", createSecretStepConfiguration("WITH_SECRET", missingSecretReference));
        connectorNode.applyUpdate();

        final ValidationState state = connectorNode.performValidation();

        assertEquals(ValidationStatus.INVALID, state.getStatus(), state::toString);
        final List<String> explanations = state.getValidationErrors().stream()
            .map(ValidationResult::getExplanation)
            .toList();
        assertEquals(List.of("The referenced secret [My Provider.missing-secret] could not be found"), explanations);
        final List<String> subjects = state.getValidationErrors().stream()
            .map(ValidationResult::getSubject)
            .toList();
        assertEquals(List.of("authStep / SecretKey"), subjects);
    }

    @Test
    public void testPerformValidationIgnoresMissingAssetsOnlyInWorkingConfiguration(@TempDir final Path tempDir) throws FlowUpdateException, IOException {
        flowContextFactory = new CopyingWorkingFlowContextFactory(flowContextFactory);
        final StandardConnectorNode connectorNode = createConnectorNode(new AssetVerifyConnector());
        mockAsset("present-asset", Files.createFile(tempDir.resolve("present.txt")).toFile());
        mockAsset("missing-file-asset", tempDir.resolve("missing.txt").toFile());
        when(assetManager.getAsset("unknown-asset")).thenReturn(Optional.empty());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(ASSET_STEP, new StepConfiguration(Map.of(ASSET_PROPERTY, new AssetReference(Set.of("present-asset")))));
        connectorNode.applyUpdate();

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(ASSET_STEP, new StepConfiguration(Map.of(ASSET_PROPERTY, new AssetReference(Set.of("unknown-asset", "missing-file-asset")))));
        clearInvocations(assetManager);

        final ValidationState state = connectorNode.performValidation();

        assertEquals(ValidationStatus.VALID, state.getStatus(), () -> state.getValidationErrors().toString());
        verify(assetManager, never()).getAsset("unknown-asset");
        verify(assetManager, never()).getAsset("missing-file-asset");

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep(ASSET_STEP, new StepConfiguration(Map.of()));
        assertEquals(2, getFailureExplanations(results).size(), results::toString);
    }

    @Test
    public void testPerformValidationIgnoresMissingSecretOnlyInWorkingConfiguration() throws FlowUpdateException {
        final SecretReference presentSecretReference = new SecretReference("pid", "My Provider", "present-secret", "My Provider.present-secret");
        final SecretReference missingSecretReference = new SecretReference("pid", "My Provider", "missing-secret", "My Provider.missing-secret");
        final SecretsManager presentSecretsManager = createSecretsManager(Map.of(presentSecretReference, mock(Secret.class)));
        flowContextFactory = new CopyingWorkingFlowContextFactory(flowContextFactory);
        final StandardConnectorNode connectorNode = createConnectorNode(new DependentSecretVerifyConnector(), presentSecretsManager);

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("authStep", createSecretStepConfiguration("WITH_SECRET", presentSecretReference));
        connectorNode.applyUpdate();

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("authStep", createSecretStepConfiguration("WITH_SECRET", missingSecretReference));
        clearInvocations(presentSecretsManager);

        final ValidationState state = connectorNode.performValidation();

        assertEquals(ValidationStatus.VALID, state.getStatus(), () -> state.getValidationErrors().toString());
        verify(presentSecretsManager, never()).getSecrets(eq(Set.of(missingSecretReference)), anyBoolean());

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep("authStep", new StepConfiguration(Map.of()));
        assertEquals(List.of("The referenced secret [My Provider.missing-secret] could not be found"), getFailureExplanations(results));
    }

    @Test
    public void testPerformValidationIgnoresMissingAssetsWhenPropertyDependenciesNotMet(@TempDir final Path tempDir) throws FlowUpdateException {
        final StandardConnectorNode connectorNode = createConnectorNode(new DependentAssetConnector());
        mockAsset("missing-file-asset", tempDir.resolve("missing.txt").toFile());
        when(assetManager.getAsset("unknown-asset")).thenReturn(Optional.empty());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(ASSET_STEP, createAssetStepConfiguration("LOCAL", Set.of("unknown-asset", "missing-file-asset")));
        connectorNode.applyUpdate();

        final ValidationState state = connectorNode.performValidation();

        assertEquals(ValidationStatus.VALID, state.getStatus(), () -> state.getValidationErrors().toString());
    }

    @Test
    public void testPerformValidationIgnoresMissingSecretWhenPropertyDependenciesNotMet() throws FlowUpdateException {
        final SecretReference missingSecretReference = new SecretReference("pid", "My Provider", "missing-secret", "My Provider.missing-secret");
        final StandardConnectorNode connectorNode = createConnectorNode(new DependentSecretVerifyConnector(), createSecretsManager(Map.of()));

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("authStep", createSecretStepConfiguration("OFF", missingSecretReference));
        connectorNode.applyUpdate();

        final ValidationState state = connectorNode.performValidation();

        assertEquals(ValidationStatus.VALID, state.getStatus(), () -> state.getValidationErrors().toString());
    }

    @Test
    public void testVerifyConfigurationStepWithoutOverridesIgnoresMissingWorkingAssetsWhenPropertyDependenciesNotMet(@TempDir final Path tempDir)
            throws FlowUpdateException {
        final DependentAssetConnector connector = new DependentAssetConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        mockAsset("missing-file-asset", tempDir.resolve("missing.txt").toFile());
        when(assetManager.getAsset("unknown-asset")).thenReturn(Optional.empty());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration(ASSET_STEP, createAssetStepConfiguration("LOCAL", Set.of("unknown-asset", "missing-file-asset")));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep(ASSET_STEP, new StepConfiguration(Map.of()));

        assertTrue(getFailureExplanations(results).isEmpty(), results::toString);
        assertTrue(connector.isVerifyInvoked());
    }

    @Test
    public void testVerifyConfigurationStepWithoutOverridesIgnoresMissingWorkingSecretWhenPropertyDependenciesNotMet() throws FlowUpdateException {
        final SecretReference missingSecretReference = new SecretReference("pid", "My Provider", "missing-secret", "My Provider.missing-secret");
        final DependentSecretVerifyConnector connector = new DependentSecretVerifyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector, createSecretsManager(Map.of()));

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.setConfiguration("authStep", createSecretStepConfiguration("OFF", missingSecretReference));

        final List<ConfigVerificationResult> results = connectorNode.verifyConfigurationStep("authStep", new StepConfiguration(Map.of()));

        assertTrue(getFailureExplanations(results).isEmpty(), results::toString);
        assertTrue(connector.verifyInvoked);
    }

    private static StepConfiguration createSecretStepConfiguration(final String mode, final SecretReference secretReference) {
        final Map<String, ConnectorValueReference> propertyValues = new HashMap<>();
        propertyValues.put("Mode", new StringLiteralValue(mode));
        propertyValues.put("SecretKey", secretReference);
        return new StepConfiguration(propertyValues);
    }

    private static StepConfiguration createAssetStepConfiguration(final String source, final Set<String> assetIds) {
        final Map<String, ConnectorValueReference> propertyValues = new HashMap<>();
        propertyValues.put(ASSET_SOURCE_PROPERTY, new StringLiteralValue(source));
        propertyValues.put(ASSET_PROPERTY, new AssetReference(assetIds));
        return new StepConfiguration(propertyValues);
    }

    /**
     * Creates a SecretsManager that resolves each requested reference to the matching Secret, or to {@code null} when the
     * reference is not one of the given Secrets.
     */
    private static SecretsManager createSecretsManager(final Map<SecretReference, Secret> knownSecrets) {
        final SecretsManager manager = mock(SecretsManager.class);
        when(manager.getSecrets(anySet())).thenAnswer(invocation -> findSecrets(invocation.getArgument(0), knownSecrets));
        when(manager.getSecrets(anySet(), anyBoolean())).thenAnswer(invocation -> findSecrets(invocation.getArgument(0), knownSecrets));
        return manager;
    }

    private static Map<SecretReference, Secret> findSecrets(final Set<SecretReference> secretReferences, final Map<SecretReference, Secret> knownSecrets) {
        final Map<SecretReference, Secret> secrets = new HashMap<>();
        secretReferences.forEach(secretReference -> secrets.put(secretReference, knownSecrets.get(secretReference)));
        return secrets;
    }

    private void mockAsset(final String assetId, final File assetFile) {
        final Asset asset = mock(Asset.class);
        when(asset.getIdentifier()).thenReturn(assetId);
        when(asset.getFile()).thenReturn(assetFile);
        when(assetManager.getAsset(assetId)).thenReturn(Optional.of(asset));
    }

    private static List<String> getFailureExplanations(final List<ConfigVerificationResult> results) {
        return results.stream()
            .filter(result -> result.getOutcome() == ConfigVerificationResult.Outcome.FAILED)
            .map(ConfigVerificationResult::getExplanation)
            .toList();
    }

    @Test
    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    public void testDrainFlowFilesTransitionsStateToDraining() throws FlowUpdateException {
        final CompletableFuture<Void> drainCompletionFuture = new CompletableFuture<>();
        final DrainBlockingConnector drainBlockingConnector = new DrainBlockingConnector(drainCompletionFuture);
        final StandardConnectorNode connectorNode = createConnectorNode(drainBlockingConnector);

        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());

        final Future<Void> drainFuture = connectorNode.drainFlowFiles();

        assertEquals(ConnectorState.DRAINING, connectorNode.getCurrentState());
        assertFalse(drainFuture.isDone());

        drainCompletionFuture.complete(null);

        try {
            drainFuture.get(2, TimeUnit.SECONDS);
        } catch (final Exception e) {
            throw new RuntimeException("Drain future failed to complete", e);
        }

        assertTrue(drainFuture.isDone());
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
    }

    @Test
    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    public void testDrainFlowFilesFutureDoesNotCompleteUntilDrainFinishes() throws FlowUpdateException, InterruptedException {
        final CompletableFuture<Void> drainCompletionFuture = new CompletableFuture<>();
        final DrainBlockingConnector drainBlockingConnector = new DrainBlockingConnector(drainCompletionFuture);
        final StandardConnectorNode connectorNode = createConnectorNode(drainBlockingConnector);

        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());

        final Future<Void> drainFuture = connectorNode.drainFlowFiles();
        assertEquals(ConnectorState.DRAINING, connectorNode.getCurrentState());

        Thread.sleep(200);
        assertFalse(drainFuture.isDone());
        assertEquals(ConnectorState.DRAINING, connectorNode.getCurrentState());

        drainCompletionFuture.complete(null);

        try {
            drainFuture.get(2, TimeUnit.SECONDS);
        } catch (final Exception e) {
            throw new RuntimeException("Drain future failed to complete", e);
        }

        assertTrue(drainFuture.isDone());
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
    }

    @Test
    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    public void testDrainFlowFilesStateTransitionsBackToStoppedOnCompletion() throws FlowUpdateException {
        final CompletableFuture<Void> drainCompletionFuture = new CompletableFuture<>();
        final DrainBlockingConnector drainBlockingConnector = new DrainBlockingConnector(drainCompletionFuture);
        final StandardConnectorNode connectorNode = createConnectorNode(drainBlockingConnector);

        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertEquals(ConnectorState.STOPPED, connectorNode.getDesiredState());

        final Future<Void> drainFuture = connectorNode.drainFlowFiles();
        assertEquals(ConnectorState.DRAINING, connectorNode.getCurrentState());

        drainCompletionFuture.complete(null);

        try {
            drainFuture.get(2, TimeUnit.SECONDS);
        } catch (final Exception e) {
            throw new RuntimeException("Drain future failed to complete", e);
        }

        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertEquals(ConnectorState.STOPPED, connectorNode.getDesiredState());
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testCancelDrainFlowFilesInterruptsConnector() throws Exception {
        final BusyLoopDrainConnector busyLoopConnector = new BusyLoopDrainConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(busyLoopConnector);

        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());

        connectorNode.drainFlowFiles();

        assertTrue(busyLoopConnector.awaitDrainStarted(2, TimeUnit.SECONDS));
        assertEquals(ConnectorState.DRAINING, connectorNode.getCurrentState());

        Thread.sleep(1000);

        assertEquals(ConnectorState.DRAINING, connectorNode.getCurrentState());
        assertFalse(busyLoopConnector.wasInterrupted());
        assertFalse(busyLoopConnector.wasStopCalled());

        connectorNode.cancelDrainFlowFiles();

        assertTrue(busyLoopConnector.awaitDrainCompleted(2, TimeUnit.SECONDS));
        assertTrue(busyLoopConnector.wasInterrupted());
        assertTrue(busyLoopConnector.wasStopCalled());
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
    }

    @Test
    public void testLoggingAttributesIncludeFrameworkKeys() throws Exception {
        final SleepingConnector connector = new SleepingConnector(Duration.ofMillis(1));
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        final Map<String, String> attributes = connectorNode.getLoggingAttributes();
        assertEquals("test-connector-id", attributes.get("connectorId"));
        assertEquals(connector.getClass().getCanonicalName(), attributes.get("connectorComponent"));
        assertEquals("org.apache.nifi", attributes.get("connectorBundleGroup"));
        assertEquals("test-standard-connector-node", attributes.get("connectorBundleArtifact"));
        assertEquals("1.0.0", attributes.get("connectorBundleVersion"));
        assertEquals(connector.getClass().getSimpleName(), attributes.get("connectorName"));
    }

    @Test
    public void testSetNameRefreshesConnectorNameLoggingAttribute() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode();
        connectorNode.setName("Renamed Connector");

        assertEquals("Renamed Connector", connectorNode.getLoggingAttributes().get("connectorName"));
    }

    @Test
    public void testSetCustomLoggingAttributesMergesWithFrameworkKeys() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode();
        connectorNode.setCustomLoggingAttributes(Map.of(
            "customA", "valueA",
            "customB", "valueB"
        ));

        final Map<String, String> attributes = connectorNode.getLoggingAttributes();
        assertEquals("valueA", attributes.get("customA"));
        assertEquals("valueB", attributes.get("customB"));
        assertEquals("test-connector-id", attributes.get("connectorId"));
    }

    @Test
    public void testSetCustomLoggingAttributesFiltersReservedKeys() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode();
        connectorNode.setCustomLoggingAttributes(Map.of(
            "connectorId", "attempted-override",
            "connectorBundleVersion", "9.9.9",
            "customA", "valueA"
        ));

        final Map<String, String> attributes = connectorNode.getLoggingAttributes();
        // Reserved keys are owned by the framework: connectorId stays as the framework value.
        assertEquals("test-connector-id", attributes.get("connectorId"));
        assertEquals("1.0.0", attributes.get("connectorBundleVersion"));
        // Non-reserved custom keys are preserved.
        assertEquals("valueA", attributes.get("customA"));
    }

    @Test
    public void testSetCustomLoggingAttributesNullClears() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode();
        connectorNode.setCustomLoggingAttributes(Map.of("customA", "valueA"));
        assertTrue(connectorNode.getLoggingAttributes().containsKey("customA"));

        connectorNode.setCustomLoggingAttributes(null);
        assertFalse(connectorNode.getLoggingAttributes().containsKey("customA"));
        // Framework keys remain.
        assertEquals("test-connector-id", connectorNode.getLoggingAttributes().get("connectorId"));
    }

    @Test
    public void testReservedKeysExposeFrameworkAttributeNames() {
        final Set<String> reserved = ConnectorLoggingAttribute.getReservedKeys();
        assertTrue(reserved.contains("connectorId"));
        assertTrue(reserved.contains("connectorName"));
        assertTrue(reserved.contains("connectorComponent"));
        assertTrue(reserved.contains("connectorBundleGroup"));
        assertTrue(reserved.contains("connectorBundleArtifact"));
        assertTrue(reserved.contains("connectorBundleVersion"));
    }

    @Test
    public void testGetProcessGroupReturnsManagedFlowRoot() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode();
        assertEquals(managedProcessGroup, connectorNode.getProcessGroup());
    }

    @Test
    public void testIsModifiedReportsFalseForFreshlyCreatedConnector() throws FlowUpdateException {
        final DefaultValueConnector connector = new DefaultValueConnector();
        final StandardConnectorNode node = createConnectorNode(connector);

        // A freshly created Connector has not been configured away from its defaults and has no component state, so it
        // is not modified.
        assertFalse(node.isModified());
    }

    @Test
    public void testIsModifiedReportsFalseWhenConfigurationEqualsDefaults() throws FlowUpdateException {
        final DefaultValueConnector connector = new DefaultValueConnector();
        final StandardConnectorNode node = createConnectorNode(connector);

        // Explicitly setting properties to the same values the connector declares as defaults leaves the Connector
        // unmodified.
        seedActiveConfiguration(node, "settings", Map.of(
            "Greeting", new StringLiteralValue("Hello"),
            "Repeat Count", new StringLiteralValue("1")));

        assertFalse(node.isModified());
    }

    @Test
    public void testIsModifiedReportsTrueWhenAStringPropertyDiffersFromDefault() throws FlowUpdateException {
        final DefaultValueConnector connector = new DefaultValueConnector();
        final StandardConnectorNode node = createConnectorNode(connector);

        // Changing a single property value away from its default is enough to make the Connector modified, even though
        // the managed flow structure is unchanged. This is the scenario that a flow-structure comparison misses.
        seedActiveConfiguration(node, "settings", Map.of(
            "Greeting", new StringLiteralValue("Goodbye"),
            "Repeat Count", new StringLiteralValue("1")));

        assertTrue(node.isModified());
    }

    @Test
    public void testIsModifiedReportsTrueWhenPropertyConfiguredWithSecretReference() throws FlowUpdateException {
        final DefaultValueConnector connector = new DefaultValueConnector();
        final StandardConnectorNode node = createConnectorNode(connector);

        // A Secret reference can never be a default value, so its presence means the Connector has been configured.
        seedActiveConfiguration(node, "settings", Map.of(
            "Greeting", new SecretReference("pid", "My Provider", "greeting-secret", "My Provider.greeting-secret"),
            "Repeat Count", new StringLiteralValue("1")));

        assertTrue(node.isModified());
    }

    @Test
    public void testIsModifiedReportsFalseWhenPropertyConfiguredWithStructurallyEmptyTypedReference() throws FlowUpdateException {
        final DefaultValueConnector connector = new DefaultValueConnector();
        final StandardConnectorNode node = createConnectorNode(connector);

        // A structurally-empty SecretReference or AssetReference (no provider/secret name, no asset identifiers) is a
        // placeholder for an unset property, not a configured value, so it must not be treated as a modification.
        seedActiveConfiguration(node, "settings", Map.of(
            "Greeting", new SecretReference(null, "My Provider", null, null),
            "Repeat Count", new StringLiteralValue("1")));

        assertFalse(node.isModified());

        seedActiveConfiguration(node, "settings", Map.of(
            "Greeting", new AssetReference(Set.of()),
            "Repeat Count", new StringLiteralValue("1")));

        assertFalse(node.isModified());
    }

    @Test
    public void testIsModifiedReportsTrueWhenPropertyConfiguredWithPopulatedAssetReference() throws FlowUpdateException {
        final DefaultValueConnector connector = new DefaultValueConnector();
        final StandardConnectorNode node = createConnectorNode(connector);

        // An Asset reference that actually points at an asset can never be a default value, so its presence means the
        // Connector has been configured.
        seedActiveConfiguration(node, "settings", Map.of(
            "Greeting", new AssetReference(Set.of("asset-1")),
            "Repeat Count", new StringLiteralValue("1")));

        assertTrue(node.isModified());
    }

    @Test
    public void testIsModifiedReportsTrueWhenWorkingConfigurationDiffersFromDefault() throws FlowUpdateException {
        final DefaultValueConnector connector = new DefaultValueConnector();
        final StandardConnectorNode node = createConnectorNode(connector);

        // A pending (working) configuration change that has not yet been applied to the active configuration is still a
        // modification that must block migration.
        node.getWorkingFlowContext().getConfigurationContext().setProperties("settings",
            new StepConfiguration(Map.of("Greeting", new StringLiteralValue("Goodbye"))));

        assertTrue(node.isModified());
    }

    @Test
    public void testIsModifiedReportsTrueWhenAManagedComponentHasStoredState() throws FlowUpdateException {
        stateManagerProvider = stateManagerProviderWithStoredState();

        final ProcessorNode statefulProcessor = mock(ProcessorNode.class);
        when(statefulProcessor.getIdentifier()).thenReturn("stateful-processor");
        when(managedProcessGroup.findAllProcessors()).thenReturn(List.of(statefulProcessor));

        final DefaultValueConnector connector = new DefaultValueConnector();
        final StandardConnectorNode node = createConnectorNode(connector);

        // Even with the configuration entirely at its defaults, a managed component that has accumulated state means the
        // flow has been run and migration must not overwrite that state.
        assertTrue(node.isModified());
    }

    @Test
    public void testVerifyCanStartAfterInheritingConfigurationMissingRequiredPropertyWithDefault() throws FlowUpdateException {
        final DefaultValueConnector connector = new DefaultValueConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        final VersionedConnectorValueReference greetingReference = new VersionedConnectorValueReference();
        greetingReference.setValueType("STRING_LITERAL");
        greetingReference.setValue("Welcome");

        final VersionedConnectorValueReference extraProperty = new VersionedConnectorValueReference();
        extraProperty.setValueType("STRING_LITERAL");
        extraProperty.setValue("version-two-default");

        final VersionedConfigurationStep persistedStep = new VersionedConfigurationStep();
        persistedStep.setName("settings");
        persistedStep.setProperties(Map.of(
            "Greeting", greetingReference,
            "New Property", extraProperty));

        final VersionedConfigurationStep extraStep = new VersionedConfigurationStep();
        extraStep.setName("Advanced");
        extraStep.setProperties(Map.of("New Property", extraProperty));

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.inheritConfiguration(List.of(persistedStep, extraStep), List.of(persistedStep, extraStep), createConnectorBundle());

        connectorNode.verifyCanStart();
        assertEquals("Welcome", connectorNode.getActiveFlowContext().getConfigurationContext().getProperty("settings", "Greeting").getValue());
        assertEquals("1", connectorNode.getActiveFlowContext().getConfigurationContext().getProperty("settings", "Repeat Count").getValue());
        assertFalse(connectorNode.getActiveFlowContext().getConfigurationContext().getPropertyNames("settings").contains("New Property"));
        assertTrue(connectorNode.getActiveFlowContext().getConfigurationContext().getPropertyNames("Advanced").isEmpty());
    }

    @Test
    public void testMigrateProviderConfigurationExcludesRequiredDefaultsFromPersistedConfiguration() throws FlowUpdateException {
        final DefaultValueConnector connector = new DefaultValueConnector() {
            @Override
            public void migrateProperties(final ConnectorPropertyConfiguration configuration) {
                configuration.forStep("settings").renameProperty("Legacy Greeting", "Greeting");
            }
        };
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        final VersionedConnectorValueReference greetingReference = new VersionedConnectorValueReference();
        greetingReference.setValueType("STRING_LITERAL");
        greetingReference.setValue("Welcome");
        final VersionedConnectorValueReference obsoleteReference = new VersionedConnectorValueReference();
        obsoleteReference.setValueType("STRING_LITERAL");
        obsoleteReference.setValue("obsolete");

        final VersionedConfigurationStep persistedStep = new VersionedConfigurationStep();
        persistedStep.setName("settings");
        persistedStep.setProperties(Map.of(
            "Legacy Greeting", greetingReference,
            "Obsolete Property", obsoleteReference));

        final List<VersionedConfigurationStep> migrated = connectorNode.migrateConfiguration(List.of(persistedStep));

        assertEquals(1, migrated.size());
        assertEquals(Set.of("Greeting"), migrated.getFirst().getProperties().keySet());
        assertEquals("Welcome", migrated.getFirst().getProperties().get("Greeting").getValue());

        connectorNode.replaceWorkingConfiguration(List.of(persistedStep));

        final MutableConnectorConfigurationContext configurationContext = connectorNode.getWorkingFlowContext().getConfigurationContext();
        assertEquals("Welcome", configurationContext.getProperty("settings", "Greeting").getValue());
        assertEquals("1", configurationContext.getProperty("settings", "Repeat Count").getValue());
        assertFalse(configurationContext.getPropertyNames("settings").contains("Legacy Greeting"));
        assertFalse(configurationContext.getPropertyNames("settings").contains("Obsolete Property"));
    }

    @Test
    public void testProviderReplacementBackfillsImmutableRequiredDefaultAndAppliesMatchingValue() throws FlowUpdateException {
        final ImmutableDefaultConnector connector = new ImmutableDefaultConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        final VersionedConfigurationStep activeStep = createVersionedConfigurationStep("settings",
            Map.of("Legacy Format Support", "STANDARD"));
        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.inheritConfiguration(List.of(activeStep), List.of(activeStep), createConnectorBundle());

        final VersionedConfigurationStep providerStep = new VersionedConfigurationStep();
        providerStep.setName("settings");
        providerStep.setProperties(Map.of());

        connectorNode.replaceWorkingConfiguration(List.of(providerStep));
        connectorNode.replaceWorkingConfiguration(List.of(providerStep));

        final MutableConnectorConfigurationContext workingConfiguration =
            connectorNode.getWorkingFlowContext().getConfigurationContext();
        assertEquals("STANDARD", workingConfiguration.getProperty("settings", "Legacy Format Support").getValue());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.applyUpdate();

        assertEquals("STANDARD", connectorNode.getActiveFlowContext().getConfigurationContext()
            .getProperty("settings", "Legacy Format Support").getValue());
    }

    @Test
    public void testProviderReplacementDoesNotBypassImmutableRequiredDefaultChange() throws FlowUpdateException {
        final ImmutableDefaultConnector connector = new ImmutableDefaultConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        final VersionedConfigurationStep activeStep = createVersionedConfigurationStep("settings",
            Map.of("Legacy Format Support", "LEGACY"));
        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.inheritConfiguration(List.of(activeStep), List.of(activeStep), createConnectorBundle());
        assertEquals("LEGACY", connectorNode.getActiveFlowContext().getConfigurationContext()
            .getProperty("settings", "Legacy Format Support").getValue());

        final VersionedConfigurationStep providerStep = new VersionedConfigurationStep();
        providerStep.setName("settings");
        providerStep.setProperties(Map.of());
        connectorNode.replaceWorkingConfiguration(List.of(providerStep));

        assertEquals("STANDARD", connectorNode.getWorkingFlowContext().getConfigurationContext()
            .getProperty("settings", "Legacy Format Support").getValue());
        assertEquals("LEGACY", connectorNode.getActiveFlowContext().getConfigurationContext()
            .getProperty("settings", "Legacy Format Support").getValue());

        connectorNode.transitionStateForUpdating();
        final FlowUpdateException exception = assertThrows(FlowUpdateException.class, connectorNode::prepareForUpdate);
        assertTrue(exception.getMessage().contains("cannot be changed"));
    }

    @Test
    public void testProviderReplacementCreatesNewlyDeclaredStepWithRequiredDefaults() throws FlowUpdateException {
        final DeclaredStepRecordingConnector connector = new DeclaredStepRecordingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        final VersionedConnectorValueReference greetingReference = new VersionedConnectorValueReference();
        greetingReference.setValueType("STRING_LITERAL");
        greetingReference.setValue("Welcome");
        final VersionedConfigurationStep settingsStep = new VersionedConfigurationStep();
        settingsStep.setName("settings");
        settingsStep.setProperties(Map.of("Greeting", greetingReference));

        connectorNode.replaceWorkingConfiguration(List.of(settingsStep));

        assertTrue(connector.getConfiguredStepNames().contains("extra"));
        assertEquals("default", connectorNode.getWorkingFlowContext().getConfigurationContext()
            .getProperty("extra", "Extra Property").getValue());
    }

    @Test
    public void testProviderReplacementDoesNotApplyOptionalPropertyDefault() throws FlowUpdateException {
        final DependentDefaultValueConnector connector = new DependentDefaultValueConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        final VersionedConfigurationStep providerStep = new VersionedConfigurationStep();
        providerStep.setName("settings");
        providerStep.setProperties(Map.of());

        connectorNode.replaceWorkingConfiguration(List.of(providerStep));

        assertFalse(connectorNode.getWorkingFlowContext().getConfigurationContext()
            .getPropertyNames("settings").contains("SSL Mode"));
        connectorNode.verifyCanStart();
    }

    @Test
    public void testMigrateConfigurationTreatsMissingConfigurationAsEmpty() throws FlowUpdateException {
        final DefaultValueConnector connector = new DefaultValueConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        assertEquals(List.of(), connectorNode.migrateConfiguration(null));
    }

    @Test
    public void testMigrateProviderConfigurationPreservesPropertiesForGhostConnector() throws FlowUpdateException {
        final GhostConnector connector = new GhostConnector("test-connector-id", "org.example.MissingConnector", new Exception("Missing extension"));
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        final VersionedConnectorValueReference valueReference = new VersionedConnectorValueReference();
        valueReference.setValueType("STRING_LITERAL");
        valueReference.setValue("configured-value");
        final VersionedConfigurationStep persistedStep = new VersionedConfigurationStep();
        persistedStep.setName("settings");
        persistedStep.setProperties(Map.of("Unknown Property", valueReference));

        final List<VersionedConfigurationStep> migrated = connectorNode.migrateConfiguration(List.of(persistedStep));

        assertEquals(1, migrated.size());
        assertEquals(Set.of("Unknown Property"), migrated.getFirst().getProperties().keySet());
        assertEquals("configured-value", migrated.getFirst().getProperties().get("Unknown Property").getValue());
    }

    @Test
    public void testInheritingConfigurationDoesNotApplyOptionalPropertyDefault() throws FlowUpdateException {
        final DependentDefaultValueConnector connector = new DependentDefaultValueConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        final VersionedConfigurationStep persistedStep = new VersionedConfigurationStep();
        persistedStep.setName("settings");
        persistedStep.setProperties(Map.of());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.inheritConfiguration(List.of(persistedStep), List.of(persistedStep), createConnectorBundle());

        // "SSL Mode" is optional, so its default must not be inserted. If it were, the "REQUIRED" default would
        // satisfy the dependency of "Truststore Filename" and make that required property report as missing.
        assertFalse(connectorNode.getActiveFlowContext().getConfigurationContext().getPropertyNames("settings").contains("SSL Mode"));
        connectorNode.verifyCanStart();
    }

    @Test
    public void testInheritingConfigurationCreatesNewlyDeclaredStepWithRequiredDefaults() throws FlowUpdateException {
        final DeclaredStepRecordingConnector connector = new DeclaredStepRecordingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        final VersionedConnectorValueReference greetingReference = new VersionedConnectorValueReference();
        greetingReference.setValueType("STRING_LITERAL");
        greetingReference.setValue("Welcome");

        final VersionedConfigurationStep persistedStep = new VersionedConfigurationStep();
        persistedStep.setName("settings");
        persistedStep.setProperties(Map.of("Greeting", greetingReference));

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.inheritConfiguration(List.of(persistedStep), List.of(persistedStep), createConnectorBundle());

        // The "extra" step is newly declared by this version of the Connector and was never persisted, so it is
        // created with its required default and its configuration callback fires under its new name.
        assertTrue(connector.getConfiguredStepNames().contains("extra"));
        assertEquals("default", connectorNode.getActiveFlowContext().getConfigurationContext().getProperty("extra", "Extra Property").getValue());
        connectorNode.verifyCanStart();
    }

    @Test
    public void testInheritingConfigurationDoesNotRecreateStepRemovedDuringMigration() throws FlowUpdateException {
        final LegacyStepRemovingConnector connector = new LegacyStepRemovingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        final VersionedConnectorValueReference greetingReference = new VersionedConnectorValueReference();
        greetingReference.setValueType("STRING_LITERAL");
        greetingReference.setValue("Welcome");

        final VersionedConnectorValueReference legacyReference = new VersionedConnectorValueReference();
        legacyReference.setValueType("STRING_LITERAL");
        legacyReference.setValue("retained");

        final VersionedConfigurationStep settingsStep = new VersionedConfigurationStep();
        settingsStep.setName("settings");
        settingsStep.setProperties(Map.of("Greeting", greetingReference));

        final VersionedConfigurationStep legacyStep = new VersionedConfigurationStep();
        legacyStep.setName("legacy");
        legacyStep.setProperties(Map.of("Legacy Property", legacyReference));

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.inheritConfiguration(List.of(settingsStep, legacyStep), List.of(settingsStep, legacyStep), createConnectorBundle());

        // The Connector removed the persisted "legacy" step during migration. Even though it still declares the step
        // and the step's required property has a default, the step must not be re-created and its callback must not fire.
        assertFalse(connector.getConfiguredStepNames().contains("legacy"));
        assertTrue(connectorNode.getActiveFlowContext().getConfigurationContext().getPropertyNames("legacy").isEmpty());
    }

    @Test
    public void testInheritingConfigurationRemovesActiveStepDroppedDuringMigration() throws FlowUpdateException {
        final LegacyStepRemovingConnector connector = new LegacyStepRemovingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        seedActiveConfiguration(connectorNode, "legacy", Map.of("Legacy Property", new StringLiteralValue("retained")));

        final VersionedConnectorValueReference greetingReference = new VersionedConnectorValueReference();
        greetingReference.setValueType("STRING_LITERAL");
        greetingReference.setValue("Welcome");
        final VersionedConnectorValueReference legacyReference = new VersionedConnectorValueReference();
        legacyReference.setValueType("STRING_LITERAL");
        legacyReference.setValue("retained");
        final VersionedConfigurationStep settingsStep = new VersionedConfigurationStep();
        settingsStep.setName("settings");
        settingsStep.setProperties(Map.of("Greeting", greetingReference));
        final VersionedConfigurationStep legacyStep = new VersionedConfigurationStep();
        legacyStep.setName("legacy");
        legacyStep.setProperties(Map.of("Legacy Property", legacyReference));

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.inheritConfiguration(List.of(settingsStep, legacyStep), List.of(settingsStep, legacyStep), createConnectorBundle());

        assertTrue(connectorNode.getActiveFlowContext().getConfigurationContext().getPropertyNames("legacy").isEmpty());
        assertEquals("Welcome", connectorNode.getActiveFlowContext().getConfigurationContext().getProperty("settings", "Greeting").getValue());
    }

    @Test
    public void testInheritingConfigurationPreservesActiveConfigurationWhenResolutionFails() throws FlowUpdateException {
        final TrackingConnector connector = new TrackingConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        seedActiveConfiguration(connectorNode, "original", Map.of("Property", new StringLiteralValue("original-value")));

        final VersionedConnectorValueReference greetingReference = new VersionedConnectorValueReference();
        greetingReference.setValueType(ConnectorValueType.STRING_LITERAL.name());
        greetingReference.setValue("Welcome");
        final VersionedConfigurationStep settingsStep = new VersionedConfigurationStep();
        settingsStep.setName("settings");
        settingsStep.setProperties(Map.of("Greeting", greetingReference));

        final VersionedConnectorValueReference secretReference = new VersionedConnectorValueReference();
        secretReference.setValueType(ConnectorValueType.SECRET_REFERENCE.name());
        secretReference.setProviderId("provider-id");
        secretReference.setProviderName("Provider");
        secretReference.setSecretName("password");
        secretReference.setFullyQualifiedSecretName("Provider.password");
        final VersionedConfigurationStep secretStep = new VersionedConfigurationStep();
        secretStep.setName("secret");
        secretStep.setProperties(Map.of("Password", secretReference));

        when(secretsManager.getSecrets(anySet())).thenThrow(new IllegalStateException("Secret resolution failed"));

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        assertThrows(FlowUpdateException.class, () -> connectorNode.inheritConfiguration(
            List.of(settingsStep, secretStep), List.of(settingsStep, secretStep), createConnectorBundle()));

        final MutableConnectorConfigurationContext activeConfiguration = connectorNode.getActiveFlowContext().getConfigurationContext();
        assertEquals(Set.of("Property"), activeConfiguration.getPropertyNames("original"));
        assertEquals("original-value", activeConfiguration.getProperty("original", "Property").getValue());
        assertTrue(activeConfiguration.getPropertyNames("settings").isEmpty());
        assertTrue(activeConfiguration.getPropertyNames("secret").isEmpty());
    }

    @Test
    public void testInheritingConfigurationKeepsTransitivelyGatedRequiredPropertyIrrelevant() throws FlowUpdateException {
        final TransitiveDependencyConnector connector = new TransitiveDependencyConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        final VersionedConfigurationStep persistedStep = new VersionedConfigurationStep();
        persistedStep.setName("settings");
        persistedStep.setProperties(Map.of());

        connectorNode.transitionStateForUpdating();
        connectorNode.prepareForUpdate();
        connectorNode.inheritConfiguration(List.of(persistedStep), List.of(persistedStep), createConnectorBundle());

        // "Username" is required with a default, so the back-fill materializes it even though it is gated off by the
        // unset "Authentication". "Password" is required with no default and depends on "Username". If dependency
        // evaluation is transitive, "Password" stays gated off because "Authentication" is unset, so materializing
        // "Username" does not make "Password" required and the Connector remains startable.
        assertEquals("admin", connectorNode.getActiveFlowContext().getConfigurationContext().getProperty("settings", "Username").getValue());
        connectorNode.verifyCanStart();
    }


    @Test
    public void testFlowEvolutionLifecycle() throws Exception {
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        assertFalse(connectorNode.isPendingFlowEvolution());
        assertEquals(FlowEvolutionStatus.INACTIVE, connectorNode.getReportedFlowEvolutionStatus());
        assertThrows(IllegalStateException.class, () -> connectorNode.prepareFlowEvolution(scheduler));

        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());
        assertTrue(connectorNode.isPendingFlowEvolution());
        assertEquals(FlowEvolutionStatus.EVOLVE_DRAIN_PENDING, connectorNode.getReportedFlowEvolutionStatus());
        assertThrows(FlowUpdateException.class, connectorNode::beginEvolvedFlowUpdate);

        connector.leaveFutureIncomplete = true;
        connectorNode.prepareFlowEvolution(scheduler);
        assertEquals(ConnectorState.DRAINING, connectorNode.getCurrentState());
        assertEquals(ConnectorState.RUNNING, connectorNode.getDesiredState());
        assertThrows(FlowUpdateException.class, connectorNode::beginEvolvedFlowUpdate);
        assertEquals(ConnectorState.DRAINING, connectorNode.getCurrentState());

        final Future<Void> failedEvolution = connectorNode.evolveFlow(flowEvolutionExecutor);
        assertTrue(connector.evolutionFuturePublished.await(5, TimeUnit.SECONDS));
        assertSame(failedEvolution, connectorNode.evolveFlow(flowEvolutionExecutor));
        assertEquals(FlowEvolutionStatus.EVOLVE_DRAIN_PENDING, connectorNode.getReportedFlowEvolutionStatus());

        connector.evolutionFuture.completeExceptionally(new IllegalStateException("queue still holds data"));
        final ExecutionException hookFailure = assertThrows(ExecutionException.class, () -> failedEvolution.get(5, TimeUnit.SECONDS));
        assertInstanceOf(FlowUpdateException.class, hookFailure.getCause());
        assertEquals(FlowEvolutionStatus.FAILED, connectorNode.getReportedFlowEvolutionStatus());
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertEquals(ConnectorState.STOPPED, connectorNode.getDesiredState());
        assertTrue(connectorNode.isPendingFlowEvolution());
        assertTrue(connectorNode.getValidationErrors().stream()
                .anyMatch(result -> StandardConnectorNode.FLOW_EVOLUTION_VALIDATION_SUBJECT.equals(result.getSubject()) && "queue still holds data".equals(result.getExplanation())));

        connector.leaveFutureIncomplete = false;
        connectorNode.prepareFlowEvolution(scheduler);
        assertEquals(FlowEvolutionStatus.EVOLVE_DRAIN_PENDING, connectorNode.getReportedFlowEvolutionStatus());
        connectorNode.evolveFlow(flowEvolutionExecutor).get(5, TimeUnit.SECONDS);
        assertEquals(2, connector.hookCalls);
        assertEquals(FlowEvolutionStatus.EVOLVE_DRAIN_COMPLETE, connectorNode.getReportedFlowEvolutionStatus());
        assertTrue(connectorNode.isPendingFlowEvolution());

        connectorNode.beginEvolvedFlowUpdate();
        assertEquals(ConnectorState.PREPARING_FOR_UPDATE, connectorNode.getCurrentState());
        connectorNode.prepareForUpdate();
        connectorNode.applyUpdate();

        assertEquals(ConnectorState.UPDATED, connectorNode.getCurrentState());
        assertEquals(ConnectorState.RUNNING, connectorNode.getDesiredState());
        assertFalse(connectorNode.isPendingFlowEvolution());
        assertEquals(FlowEvolutionStatus.INACTIVE, connectorNode.getReportedFlowEvolutionStatus());
        assertEquals("1.0.0", connectorNode.getAuthoritativeFlowSnapshot().bundle().getVersion());
        assertEquals(1, connector.applyCalls);
    }

    @Test
    public void testFlowEvolutionAfterFailedApplyResumesAfterHook() throws Exception {
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        connector.remainingApplyFailures = 1;
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());
        connectorNode.prepareFlowEvolution(scheduler);
        connectorNode.evolveFlow(flowEvolutionExecutor).get(5, TimeUnit.SECONDS);
        connectorNode.beginEvolvedFlowUpdate();
        connectorNode.prepareForUpdate();
        assertThrows(FlowUpdateException.class, connectorNode::applyUpdate);
        assertEquals(ConnectorState.UPDATE_FAILED, connectorNode.getCurrentState());
        assertTrue(connectorNode.isPendingFlowEvolution());

        connectorNode.prepareFlowEvolution(scheduler);
        assertEquals(ConnectorState.DRAINING, connectorNode.getCurrentState());
        assertEquals(FlowEvolutionStatus.EVOLVE_DRAIN_COMPLETE, connectorNode.getReportedFlowEvolutionStatus());
        connectorNode.evolveFlow(flowEvolutionExecutor).get(5, TimeUnit.SECONDS);

        // An attempt that resumed after the hook keeps the drain progress when it fails, because the upgraded flow may have been partly applied
        connectorNode.failFlowEvolution("upgraded flow could not be applied", null);
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        connectorNode.prepareFlowEvolution(scheduler);
        assertEquals(FlowEvolutionStatus.EVOLVE_DRAIN_COMPLETE, connectorNode.getReportedFlowEvolutionStatus());

        connectorNode.evolveFlow(flowEvolutionExecutor).get(5, TimeUnit.SECONDS);
        connectorNode.beginEvolvedFlowUpdate();
        connectorNode.prepareForUpdate();
        connectorNode.applyUpdate();
        assertFalse(connectorNode.isPendingFlowEvolution());
        assertEquals(1, connector.hookCalls);
        assertEquals(2, connector.applyCalls);
    }

    @Test
    public void testStopCancelsFlowEvolutionInProgress() throws Exception {
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        connector.leaveFutureIncomplete = true;
        connector.hookReturnAllowed = new CountDownLatch(1);

        // The thread that stops the Connector pauses when it logs the failure, lets the hook return, and waits for the evolve-drain
        // task to end. The task sees the failure and ends on its own, so the evolution must already be cancelled by then.
        final AtomicReference<Future<Void>> evolutionReference = new AtomicReference<>();
        connectorLog = new MockComponentLog("TestConnector", connector) {
            @Override
            public void error(final String msg, final Object... os) {
                if (msg.startsWith("Flow evolution failed")) {
                    connector.hookReturnAllowed.countDown();
                    try {
                        evolutionReference.get().get(5, TimeUnit.SECONDS);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (final ExecutionException | CancellationException | TimeoutException ignored) {
                        // The outcome of the evolution is verified once the stop returns
                    }
                }

                super.error(msg, os);
            }
        };

        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());
        connectorNode.prepareFlowEvolution(scheduler);
        final Future<Void> evolution = connectorNode.evolveFlow(flowEvolutionExecutor);
        evolutionReference.set(evolution);
        assertTrue(connector.evolutionFuturePublished.await(5, TimeUnit.SECONDS));

        final Future<Void> stopFuture = connectorNode.stop(scheduler);
        assertEquals(ConnectorState.STOPPED, connectorNode.getDesiredState());
        assertEquals(FlowEvolutionStatus.FAILED, connectorNode.getReportedFlowEvolutionStatus());
        assertThrows(CancellationException.class, () -> evolution.get(5, TimeUnit.SECONDS));
        assertThrows(CancellationException.class, () -> connector.evolutionFuture.get(5, TimeUnit.SECONDS));
        assertFalse(stopFuture.isDone());

        // The Connector Repository fails the cancelled evolution, which stops the pre-upgrade flow and completes the stop
        connectorNode.abortUpdate(new FlowUpdateException("Flow evolution was cancelled"));
        stopFuture.get(5, TimeUnit.SECONDS);
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertTrue(connectorNode.isPendingFlowEvolution());
        assertEvolutionContextClosed(connector.context);
    }

    @Test
    public void testEnsureAuthoritativeFlowSnapshot() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode(new FlowEvolutionHookConnector());
        assertNull(connectorNode.getAuthoritativeFlowSnapshot());

        connectorNode.ensureAuthoritativeFlowSnapshot();
        final ConnectorFlowSnapshot captured = connectorNode.getAuthoritativeFlowSnapshot();
        assertEquals("1.0.0", captured.bundle().getVersion());
        assertFalse(connectorNode.isPendingFlowEvolution());
        connectorNode.ensureAuthoritativeFlowSnapshot();
        assertSame(captured, connectorNode.getAuthoritativeFlowSnapshot());

        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());
        final ConnectorFlowSnapshot outgoing = connectorNode.getAuthoritativeFlowSnapshot();
        connectorNode.ensureAuthoritativeFlowSnapshot();
        assertSame(outgoing, connectorNode.getAuthoritativeFlowSnapshot());
        assertThrows(IllegalStateException.class, connectorNode::captureAuthoritativeSnapshot);
        assertTrue(connectorNode.isPendingFlowEvolution());
    }

    @Test
    public void testAbortUpdateInterruptsBlockedFlowEvolutionHook() throws Exception {
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        connector.leaveFutureIncomplete = true;
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());

        connectorNode.prepareFlowEvolution(scheduler);
        final Future<Void> evolution = connectorNode.evolveFlow(flowEvolutionExecutor);
        assertTrue(connector.hookEntered.await(5, TimeUnit.SECONDS));
        assertTrue(connector.evolutionFuturePublished.await(5, TimeUnit.SECONDS));

        connectorNode.abortUpdate(new FlowUpdateException("cancel"));
        assertEquals(ConnectorState.STOPPED, connectorNode.getDesiredState());
        assertThrows(CancellationException.class, () -> evolution.get(2, TimeUnit.SECONDS));
        // When the abort lands before the evolve-drain task records the hook future, the task cancels it after abortUpdate returns
        assertThrows(CancellationException.class, () -> connector.evolutionFuture.get(5, TimeUnit.SECONDS));
        assertEquals(FlowEvolutionStatus.FAILED, connectorNode.getReportedFlowEvolutionStatus());
        assertTrue(connectorNode.isPendingFlowEvolution());
        assertEvolutionContextClosed(connector.context);
    }

    @Test
    public void testBeginEvolvedFlowUpdateWithQueuedFlowFilesInRemovedConnection() throws Exception {
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());
        connectorNode.prepareFlowEvolution(scheduler);
        connectorNode.evolveFlow(flowEvolutionExecutor).get(5, TimeUnit.SECONDS);
        assertEquals(outgoingSnapshotBundle().getVersion(), connector.preUpgradeBundle.getVersion());

        doThrow(new IllegalStateException("Connection queue-1 has queued FlowFiles"))
                .when(managedProcessGroup).verifyCanUpdate(any(VersionedExternalFlow.class), eq(true), eq(false));

        final FlowUpdateException failure = assertThrows(FlowUpdateException.class, connectorNode::beginEvolvedFlowUpdate);
        assertTrue(failure.getMessage().contains("queue-1"), failure.getMessage());
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertEquals(FlowEvolutionStatus.FAILED, connectorNode.getReportedFlowEvolutionStatus());
        assertTrue(connectorNode.isPendingFlowEvolution());
        assertEquals(outgoingSnapshotBundle().getVersion(), connectorNode.getAuthoritativeFlowSnapshot().bundle().getVersion());
        assertEquals(0, connector.applyCalls);
    }

    @Test
    public void testStaleEvolutionTaskReleasedDuringNextEvolution() throws Exception {
        final GatedActiveFlowConnector connector = new GatedActiveFlowConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());
        connectorNode.prepareFlowEvolution(scheduler);
        final Future<Void> evolution = connectorNode.evolveFlow(flowEvolutionExecutor);
        assertTrue(connector.reachedActiveFlow.await(5, TimeUnit.SECONDS));

        connectorNode.abortUpdate(new FlowUpdateException("cancel"));
        connectorNode.prepareFlowEvolution(scheduler);
        connector.releaseActiveFlow.countDown();

        assertThrows(CancellationException.class, () -> evolution.get(5, TimeUnit.SECONDS));
        assertEquals(FlowEvolutionStatus.EVOLVE_DRAIN_PENDING, connectorNode.getReportedFlowEvolutionStatus());
        assertEquals(ConnectorState.DRAINING, connectorNode.getCurrentState());
        assertTrue(connectorNode.getValidationErrors().stream().noneMatch(result -> StandardConnectorNode.FLOW_EVOLUTION_VALIDATION_SUBJECT.equals(result.getSubject())));
    }

    @Test
    public void testRevalidationAndRetryAfterFlowEvolutionFailure() throws Exception {
        final ConnectorValidationTrigger validationTrigger = mock(ConnectorValidationTrigger.class);
        final StandardConnectorNode connectorNode = createConnectorNode(new FlowEvolutionHookConnector(), validationTrigger);
        connectorNode.markInvalid("Existing Failure", "existing failure");

        connectorNode.failFlowEvolution("first evolution failure", null);
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertEquals(FlowEvolutionStatus.FAILED, connectorNode.getReportedFlowEvolutionStatus());
        assertEquals(2, connectorNode.getValidationErrors().size());
        assertEquals(1, connectorNode.getValidationErrors().stream()
                .filter(result -> StandardConnectorNode.FLOW_EVOLUTION_VALIDATION_SUBJECT.equals(result.getSubject()))
                .count());

        connectorNode.performValidation();
        assertEquals(1, connectorNode.getValidationErrors().stream()
                .filter(result -> StandardConnectorNode.FLOW_EVOLUTION_VALIDATION_SUBJECT.equals(result.getSubject()))
                .count());
        connectorNode.resetValidationState();
        assertEquals(1, connectorNode.getValidationErrors().stream()
                .filter(result -> StandardConnectorNode.FLOW_EVOLUTION_VALIDATION_SUBJECT.equals(result.getSubject()))
                .count());

        connectorNode.markInvalid("Replacement Failure", "replacement failure");
        connectorNode.failFlowEvolution("duplicate evolution failure", null);
        assertEquals(2, connectorNode.getValidationErrors().size());
        final ValidationResult evolutionFailure = connectorNode.getValidationErrors().stream()
                .filter(result -> StandardConnectorNode.FLOW_EVOLUTION_VALIDATION_SUBJECT.equals(result.getSubject()))
                .findFirst()
                .orElseThrow();
        assertEquals("first evolution failure", evolutionFailure.getExplanation());
        assertEquals(1, ((MockComponentLog) connectorNode.getComponentLog()).getErrorMessages().stream()
                .filter(message -> message.getMsg().contains("Flow evolution failed"))
                .count());

        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());
        connectorNode.prepareFlowEvolution(scheduler);

        assertEquals(FlowEvolutionStatus.EVOLVE_DRAIN_PENDING, connectorNode.getReportedFlowEvolutionStatus());
        assertTrue(connectorNode.getValidationErrors().stream()
                .noneMatch(result -> StandardConnectorNode.FLOW_EVOLUTION_VALIDATION_SUBJECT.equals(result.getSubject())));
        assertTrue(connectorNode.getValidationErrors().stream()
                .anyMatch(result -> "Replacement Failure".equals(result.getSubject())));
    }

    @Test
    public void testPreUpgradeStopRetryCompletesStopWithoutStarting() throws Exception {
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());
        final ProcessGroupLifecycle lifecycle = connectorNode.getActiveFlowContext().getRootGroup().getLifecycle();
        when(lifecycle.stop())
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException("still running")))
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException("still running")))
                .thenReturn(CompletableFuture.completedFuture(null));
        final FlowEngine deferringScheduler = mock(FlowEngine.class);
        connectorNode.prepareFlowEvolution(deferringScheduler);

        // The evolve-drain task and the Connector Repository's abort can each finish the same failure
        connectorNode.failFlowEvolution("hook started processors that would not stop", null);
        connectorNode.failFlowEvolution("hook started processors that would not stop", null);
        assertEquals(ConnectorState.STOPPING, connectorNode.getCurrentState());
        assertEquals(ConnectorState.STOPPED, connectorNode.getDesiredState());
        assertEquals(FlowEvolutionStatus.FAILED, connectorNode.getReportedFlowEvolutionStatus());

        final Future<Void> stopFuture = connectorNode.stop(scheduler);
        final Future<Void> startFuture = connectorNode.start(scheduler);
        assertThrows(ExecutionException.class, () -> startFuture.get(5, TimeUnit.SECONDS));

        final ArgumentCaptor<Runnable> retryTask = ArgumentCaptor.forClass(Runnable.class);
        verify(deferringScheduler).schedule(retryTask.capture(), eq(0L), eq(TimeUnit.SECONDS));
        retryTask.getValue().run();
        stopFuture.get(5, TimeUnit.SECONDS);

        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertTrue(connectorNode.isPendingFlowEvolution());
        assertEquals(0, connector.startCalls.get());
    }

    @Test
    public void testEvolveFlowRejectsMissingManagedComponents() throws Exception {
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        final ProcessorNode missingProcessor = mock(ProcessorNode.class);
        when(missingProcessor.isExtensionMissing()).thenReturn(true);
        when(missingProcessor.getCanonicalClassName()).thenReturn("org.example.MissingProcessor");
        when(missingProcessor.getBundleCoordinate()).thenReturn(new BundleCoordinate("org.example", "missing-processor", "1.0.0"));
        when(managedProcessGroup.findAllProcessors()).thenReturn(List.of(missingProcessor));
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());

        connectorNode.prepareFlowEvolution(scheduler);
        final ExecutionException processorFailure = assertThrows(ExecutionException.class,
                () -> connectorNode.evolveFlow(flowEvolutionExecutor).get(5, TimeUnit.SECONDS));
        assertTrue(processorFailure.getCause().getMessage().contains("MissingProcessor"), processorFailure.getCause().getMessage());
        assertEquals(FlowEvolutionStatus.FAILED, connectorNode.getReportedFlowEvolutionStatus());
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertEquals(0, connector.hookCalls);
    }

    @Test
    public void testFlowEvolutionWithMissingSecretThenRestoredSecret() throws Exception {
        final SecretReference secretReference = new SecretReference("provider-id", "Provider", "password", "Provider.group.password");
        final AtomicReference<Secret> currentSecret = new AtomicReference<>();
        final AtomicBoolean providerUnavailable = new AtomicBoolean(true);
        when(secretsManager.getSecrets(anySet(), eq(false))).thenAnswer(invocation -> {
            if (providerUnavailable.get()) {
                throw new IllegalStateException("Secrets Provider unavailable");
            }

            final Secret secret = currentSecret.get();
            return secret == null ? Map.of() : Map.of(secretReference, secret);
        });

        final StandardConnectorNode connectorNode = createConnectorNode(new FlowEvolutionHookConnector(), secretsManager);
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"),
            persistedParameterContext("Source Database Password"), Map.of("Source Database Password", secretReference),
            outgoingSnapshotBundle());

        connectorNode.prepareFlowEvolution(scheduler);
        final ExecutionException providerFailure = assertThrows(ExecutionException.class,
                () -> connectorNode.evolveFlow(flowEvolutionExecutor).get(5, TimeUnit.SECONDS));
        assertTrue(providerFailure.getCause().getMessage().contains("secrets provider could not be reached: Secrets Provider unavailable"),
                providerFailure.getCause().getMessage());
        assertEquals(FlowEvolutionStatus.FAILED, connectorNode.getReportedFlowEvolutionStatus());

        providerUnavailable.set(false);
        connectorNode.prepareFlowEvolution(scheduler);
        final ExecutionException failure = assertThrows(ExecutionException.class,
                () -> connectorNode.evolveFlow(flowEvolutionExecutor).get(5, TimeUnit.SECONDS));
        assertTrue(failure.getCause().getMessage().contains("Provider.group.password"), failure.getCause().getMessage());
        assertTrue(failure.getCause().getMessage().contains("Source Database Password"), failure.getCause().getMessage());
        assertEquals(FlowEvolutionStatus.FAILED, connectorNode.getReportedFlowEvolutionStatus());
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());

        final Secret restoredSecret = mock(Secret.class);
        when(restoredSecret.getValue()).thenReturn("current-password");
        currentSecret.set(restoredSecret);
        connectorNode.prepareFlowEvolution(scheduler);
        assertEquals(FlowEvolutionStatus.EVOLVE_DRAIN_PENDING, connectorNode.getReportedFlowEvolutionStatus());
        assertTrue(connectorNode.getValidationErrors().stream()
            .noneMatch(result -> StandardConnectorNode.FLOW_EVOLUTION_VALIDATION_SUBJECT.equals(result.getSubject())));
        connectorNode.evolveFlow(flowEvolutionExecutor).get(5, TimeUnit.SECONDS);

        final ArgumentCaptor<Collection<ParameterValue>> valuesCaptor = ArgumentCaptor.forClass(Collection.class);
        verify(parameterContextFacade).updateParameters(valuesCaptor.capture());
        assertEquals("current-password", valuesCaptor.getValue().iterator().next().getValue());
        assertEquals(FlowEvolutionStatus.EVOLVE_DRAIN_COMPLETE, connectorNode.getReportedFlowEvolutionStatus());
    }

    @Test
    public void testRestorePersistedFlowKeepsComponentsStoppedWhenSecretUnavailable() throws Exception {
        final SecretReference secretReference = new SecretReference("provider-id", "Provider", "password", "Provider.group.password");
        when(secretsManager.getSecrets(anySet(), eq(false))).thenReturn(Map.of());
        final StandardConnectorNode connectorNode = createConnectorNode(new FlowEvolutionHookConnector(), secretsManager);
        clearInvocations(managedProcessGroup);

        connectorNode.restorePersistedFlow(flowGroup("pre-upgrade"),
            persistedParameterContext("Source Database Password"), Map.of("Source Database Password", secretReference), ResumeComponentState.RESUME_AS_PERSISTED);
        verify(managedProcessGroup).restoreFlowPreservingIdentifiers(any(VersionedExternalFlow.class), eq(ResumeComponentState.LEAVE_STOPPED));

        // A Secrets Provider that cannot be reached is treated the same as a missing secret
        when(secretsManager.getSecrets(anySet(), eq(false))).thenThrow(new IllegalStateException("Secrets Provider unavailable"));
        clearInvocations(managedProcessGroup);
        final VersionedConnector persisted = new VersionedConnector();
        persisted.setManagedProcessGroup(flowGroup("pre-upgrade"));
        persisted.setManagedParameterContext(persistedParameterContext("Source Database Password"));
        persisted.setManagedParameterSecretReferences(Map.of("Source Database Password", versionedSecretReference(secretReference)));
        persisted.setManagedFlowBundle(outgoingSnapshotBundle());

        assertTrue(connectorNode.restorePendingFlowEvolution(persisted, List.of(), List.of()));
        verify(managedProcessGroup).restoreFlowPreservingIdentifiers(any(VersionedExternalFlow.class), eq(ResumeComponentState.LEAVE_STOPPED));
        assertFalse(connectorNode.isManagedFlowRestoreFailed());
        assertTrue(connectorNode.isPendingFlowEvolution());
    }

    @Test
    public void testVerifyCanStartRequiresStoppedConnectorWhenUpgradePending() throws Exception {
        final StandardConnectorStateTransition stateTransition = new StandardConnectorStateTransition("TestConnectorNode");
        final StandardConnectorNode connectorNode = createConnectorNode(new FlowEvolutionHookConnector(), stateTransition);
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());
        assertTrue(connectorNode.isPendingFlowEvolution());
        connectorNode.verifyCanStart();

        for (final ConnectorState state : List.of(ConnectorState.STOPPING, ConnectorState.PURGING, ConnectorState.DRAINING)) {
            stateTransition.setCurrentState(state);
            final IllegalStateException failure = assertThrows(IllegalStateException.class, connectorNode::verifyCanStart);
            assertTrue(failure.getMessage().contains("upgrade is pending"), failure.getMessage());
        }

        // A start that joins an evolution already draining is allowed
        stateTransition.setCurrentState(ConnectorState.STOPPED);
        connectorNode.prepareFlowEvolution(scheduler);
        assertEquals(ConnectorState.DRAINING, connectorNode.getCurrentState());
        connectorNode.verifyCanStart();
    }

    @Test
    public void testStartRefusedWhileUpgradePending() throws Exception {
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("pre-upgrade"), null, Map.of(), outgoingSnapshotBundle());

        final Future<Void> startFuture = connectorNode.start(scheduler);

        final ExecutionException failure = assertThrows(ExecutionException.class, () -> startFuture.get(5, TimeUnit.SECONDS));
        assertTrue(failure.getCause().getMessage().contains("upgrade is pending"), failure.getCause().getMessage());
        assertEquals(ConnectorState.STOPPED, connectorNode.getDesiredState());
        assertEquals(ConnectorState.STOPPED, connectorNode.getCurrentState());
        assertEquals(0, connector.startCalls.get());
    }

    @Test
    public void testRestorePendingFlowEvolutionAdoptsSnapshotWhenRestoreOrConfigurationFails() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode(new FlowEvolutionHookConnector());
        doThrow(new IllegalStateException("Restore failed")).when(managedProcessGroup)
            .restoreFlowPreservingIdentifiers(any(VersionedExternalFlow.class), eq(ResumeComponentState.RESUME_AS_PERSISTED));
        final VersionedProcessGroup persistedGroup = flowGroup("pre-upgrade");
        final VersionedConnector persisted = new VersionedConnector();
        persisted.setManagedProcessGroup(persistedGroup);
        persisted.setManagedFlowBundle(outgoingSnapshotBundle());
        final VersionedConnectorValueReference greeting = new VersionedConnectorValueReference();
        greeting.setValueType("STRING_LITERAL");
        greeting.setValue("Welcome");
        final VersionedConfigurationStep activeStep = new VersionedConfigurationStep();
        activeStep.setName("settings");
        activeStep.setProperties(Map.of("Greeting", greeting));

        assertTrue(connectorNode.restorePendingFlowEvolution(persisted, List.of(activeStep), List.of(activeStep)));

        assertTrue(connectorNode.isManagedFlowRestoreFailed());
        assertTrue(connectorNode.isPendingFlowEvolution());
        final IllegalStateException startFailure = assertThrows(IllegalStateException.class, connectorNode::verifyCanStart);
        assertTrue(startFailure.getMessage().contains("could not be restored"), startFailure.getMessage());

        final ConnectorFlowSnapshot snapshot = connectorNode.getAuthoritativeFlowSnapshot();
        assertSame(persistedGroup, snapshot.flow());
        assertEquals(outgoingSnapshotBundle(), snapshot.bundle());
        final ConnectorValueReference activeGreeting = snapshot.activeConfiguration().getNamedStepConfiguration("settings").configuration().getPropertyValue("Greeting");
        assertEquals(new StringLiteralValue("Welcome"), activeGreeting);

        // The upgraded Connector rejects the persisted working configuration after the pre-upgrade flow was restored
        final FlowEvolutionHookConnector rejectingConnector = new FlowEvolutionHookConnector();
        rejectingConnector.failStepConfigured = true;
        final StandardConnectorNode rejectingNode = createConnectorNode(rejectingConnector);
        doNothing().when(managedProcessGroup).restoreFlowPreservingIdentifiers(any(VersionedExternalFlow.class), eq(ResumeComponentState.RESUME_AS_PERSISTED));

        assertThrows(FlowUpdateException.class, () -> rejectingNode.restorePendingFlowEvolution(persisted, List.of(activeStep), List.of(activeStep)));

        assertTrue(rejectingNode.isPendingFlowEvolution());
        final ConnectorFlowSnapshot rejectedSnapshot = rejectingNode.getAuthoritativeFlowSnapshot();
        assertSame(persistedGroup, rejectedSnapshot.flow());
        assertEquals(outgoingSnapshotBundle(), rejectedSnapshot.bundle());
        final ConnectorValueReference rejectedGreeting = rejectedSnapshot.activeConfiguration().getNamedStepConfiguration("settings").configuration().getPropertyValue("Greeting");
        assertEquals(new StringLiteralValue("Welcome"), rejectedGreeting);
    }

    private static VersionedConnectorValueReference versionedSecretReference(final SecretReference secretReference) {
        final VersionedConnectorValueReference reference = new VersionedConnectorValueReference();
        reference.setValueType("SECRET_REFERENCE");
        reference.setProviderId(secretReference.getProviderId());
        reference.setProviderName(secretReference.getProviderName());
        reference.setSecretName(secretReference.getSecretName());
        reference.setFullyQualifiedSecretName(secretReference.getFullyQualifiedName());
        return reference;
    }

    @Test
    public void testRestorePendingFlowEvolutionRestoresDerivedSensitiveParameter() throws Exception {
        final StandardConnectorNode connectorNode = createConnectorNode(new FlowEvolutionHookConnector());
        clearInvocations(parameterContextFacade);
        final String connectionUrl = "jdbc:postgresql://database:5432/source?password=derived";
        final VersionedParameterContext parameterContext = persistedParameterContext("Connection URL");
        final VersionedParameter parameter = parameterContext.getParameters().iterator().next();
        parameter.setValue(new StandardParameterValueMapper(new InternalPassThroughPropertyEncryptionProvider())
            .getMapped(parameterContext.getName(), new Parameter.Builder().name("Connection URL").value(connectionUrl).sensitive(true).build(), connectionUrl));
        final VersionedConnector persisted = new VersionedConnector();
        persisted.setManagedProcessGroup(flowGroup("pre-upgrade"));
        persisted.setManagedParameterContext(parameterContext);
        persisted.setManagedFlowBundle(outgoingSnapshotBundle());

        assertTrue(connectorNode.restorePendingFlowEvolution(persisted, List.of(), List.of()));

        final ArgumentCaptor<Collection<ParameterValue>> valuesCaptor = ArgumentCaptor.forClass(Collection.class);
        verify(parameterContextFacade).updateParameters(valuesCaptor.capture());
        assertEquals(connectionUrl, valuesCaptor.getValue().iterator().next().getValue());
        assertTrue(connectorNode.isPendingFlowEvolution());
    }

    @Test
    public void testRestorePendingFlowEvolutionFillsParametersMissingFromLegacySave() throws Exception {
        // A Troubleshooting group saved before the managed Parameter Context was persisted is attributed to the stored Connector bundle
        final VersionedProcessGroup persistedGroup = flowGroup("pre-upgrade");
        final VersionedConnector persisted = new VersionedConnector();
        persisted.setManagedProcessGroup(persistedGroup);
        persisted.setBundle(outgoingSnapshotBundle());

        final VersionedParameter greeting = new VersionedParameter();
        greeting.setName("Greeting");
        greeting.setValue("Welcome");
        greeting.setSensitive(false);
        final VersionedParameterContext activeFlowParameters = new VersionedParameterContext();
        activeFlowParameters.setName("Active Flow Parameters");
        activeFlowParameters.setParameters(Set.of(greeting));
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        connector.activeFlowParameterContext = activeFlowParameters;
        final StandardConnectorNode connectorNode = createConnectorNode(connector);
        clearInvocations(parameterContextFacade);

        assertTrue(connectorNode.restorePendingFlowEvolution(persisted, List.of(), List.of()));

        final ArgumentCaptor<Collection<ParameterValue>> valuesCaptor = ArgumentCaptor.forClass(Collection.class);
        verify(parameterContextFacade).updateParameters(valuesCaptor.capture());
        final ParameterValue filledValue = valuesCaptor.getValue().iterator().next();
        assertEquals("Greeting", filledValue.getName());
        assertEquals("Welcome", filledValue.getValue());
        assertTrue(connectorNode.isPendingFlowEvolution());
        final ConnectorFlowSnapshot snapshot = connectorNode.getAuthoritativeFlowSnapshot();
        assertSame(persistedGroup, snapshot.flow());
        assertEquals(outgoingSnapshotBundle(), snapshot.bundle());

        // An active flow that cannot be built leaves the parameters unfilled and the restored upgrade pending
        final FlowEvolutionHookConnector failingConnector = new FlowEvolutionHookConnector();
        failingConnector.failActiveFlow = true;
        final StandardConnectorNode failingNode = createConnectorNode(failingConnector);
        clearInvocations(parameterContextFacade);

        assertTrue(failingNode.restorePendingFlowEvolution(persisted, List.of(), List.of()));

        verify(parameterContextFacade, never()).updateParameters(any());
        assertTrue(failingNode.isPendingFlowEvolution());
        assertSame(persistedGroup, failingNode.getAuthoritativeFlowSnapshot().flow());
    }

    @Test
    public void testRestorePendingFlowEvolutionRebuildsFlowWhenNoPreUpgradeFlowApplies() throws Exception {
        final FlowEvolutionHookConnector connector = new FlowEvolutionHookConnector();
        final StandardConnectorNode connectorNode = createConnectorNode(connector);

        // The Connector supplies no pre-upgrade flow. It is asked with the migrated persisted configuration, which keeps a property
        // that this version no longer declares. The saved configuration is then left for inheritConfiguration, so the Active and
        // Working configurations stay consistent for the Connector's prepareForUpdate.
        final ConnectorPropertyDescriptor greeting = new ConnectorPropertyDescriptor.Builder()
            .name("Greeting")
            .description("Greeting text")
            .build();
        connector.configurationSteps = List.of(new ConfigurationStep.Builder()
            .name("settings")
            .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                .name("General")
                .description("General settings")
                .properties(List.of(greeting))
                .build()))
            .build());
        final VersionedConnectorValueReference greetingValue = new VersionedConnectorValueReference();
        greetingValue.setValueType("STRING_LITERAL");
        greetingValue.setValue("Welcome");
        final VersionedConnectorValueReference legacyValue = new VersionedConnectorValueReference();
        legacyValue.setValueType("STRING_LITERAL");
        legacyValue.setValue("jdbc:legacy");
        final VersionedConfigurationStep persistedStep = new VersionedConfigurationStep();
        persistedStep.setName("settings");
        persistedStep.setProperties(Map.of("Greeting", greetingValue, "Legacy URL", legacyValue));
        final VersionedConnector savedByOutgoingVersion = connectorSavedBy(outgoingSnapshotBundle());
        savedByOutgoingVersion.setActiveFlowConfiguration(List.of(persistedStep));
        final ConnectorConfiguration activeConfigurationBeforeRestore = connectorNode.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration();

        assertFalse(connectorNode.restorePendingFlowEvolution(savedByOutgoingVersion,
            connectorNode.migrateConfiguration(savedByOutgoingVersion.getActiveFlowConfiguration()), List.of()));
        assertNull(connectorNode.getAuthoritativeFlowSnapshot());
        final ConnectorConfigurationContext preUpgradeConfiguration = connector.preUpgradeFlowContext.getConfigurationContext();
        assertEquals("Welcome", preUpgradeConfiguration.getProperty("settings", "Greeting").getValue());
        assertEquals("jdbc:legacy", preUpgradeConfiguration.getProperty("settings", "Legacy URL").getValue());
        final ConnectorConfiguration activeConfiguration = connectorNode.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration();
        assertEquals(activeConfigurationBeforeRestore, activeConfiguration);
        assertEquals(activeConfiguration, connectorNode.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration());

        // A pre-upgrade flow that cannot be built keeps that property in the snapshot, so a flow save before the next restart keeps
        // it in the persisted configuration that the next attempt migrates
        final FlowEvolutionHookConnector failingConnector = new FlowEvolutionHookConnector();
        failingConnector.configurationSteps = connector.configurationSteps;
        failingConnector.failPreUpgradeFlow = true;
        final StandardConnectorNode failingNode = createConnectorNode(failingConnector);

        assertTrue(failingNode.restorePendingFlowEvolution(savedByOutgoingVersion,
            failingNode.migrateConfiguration(savedByOutgoingVersion.getActiveFlowConfiguration()), List.of()));
        assertTrue(failingNode.isManagedFlowRestoreFailed());
        final ConnectorFlowSnapshot failedSnapshot = failingNode.getAuthoritativeFlowSnapshot();
        assertEquals(outgoingSnapshotBundle(), failedSnapshot.bundle());
        final StepConfiguration failedSettings = failedSnapshot.activeConfiguration().getNamedStepConfiguration("settings").configuration();
        assertEquals(new StringLiteralValue("Welcome"), failedSettings.getPropertyValue("Greeting"));
        assertEquals(new StringLiteralValue("jdbc:legacy"), failedSettings.getPropertyValue("Legacy URL"));

        // The Connector is asked only for a different version of the loaded bundle
        connector.preUpgradeFlow = new VersionedExternalFlow();
        final Bundle loadedBundle = new Bundle("org.apache.nifi", "test-standard-connector-node", "1.0.0");
        final Bundle otherArtifact = new Bundle("org.apache.nifi", "other-connector", "0.9.0");
        for (final Bundle savedBundle : List.of(loadedBundle, otherArtifact)) {
            assertFalse(connectorNode.restorePendingFlowEvolution(connectorSavedBy(savedBundle), List.of(), List.of()));
        }

        // A Connector that already holds its authoritative flow is not asked
        connectorNode.adoptAuthoritativeSnapshot(flowGroup("current"), null, Map.of(), loadedBundle);
        assertFalse(connectorNode.restorePendingFlowEvolution(connectorSavedBy(outgoingSnapshotBundle()), List.of(), List.of()));
    }

    private static VersionedConnector connectorSavedBy(final Bundle bundle) {
        final VersionedConnector persisted = new VersionedConnector();
        persisted.setBundle(bundle);
        return persisted;
    }

    private static VersionedProcessGroup flowGroup(final String name) {
        final VersionedProcessGroup group = new VersionedProcessGroup();
        group.setName(name);
        group.setIdentifier(name);
        return group;
    }

    private static Bundle outgoingSnapshotBundle() {
        return new Bundle("org.apache.nifi", "test-standard-connector-node", "0.9.0");
    }

    private static VersionedParameterContext persistedParameterContext(final String parameterName) {
        final VersionedParameter parameter = new VersionedParameter();
        parameter.setName(parameterName);
        parameter.setSensitive(true);
        parameter.setValue("persisted-value");
        final VersionedParameterContext context = new VersionedParameterContext();
        context.setIdentifier("managed-parameters");
        context.setName("Managed Parameters");
        context.setParameters(Set.of(parameter));
        return context;
    }

    private static Bundle createConnectorBundle() {
        final Bundle bundle = new Bundle();
        bundle.setGroup("org.apache.nifi");
        bundle.setArtifact("test-bundle");
        bundle.setVersion("1.0.0");
        return bundle;
    }

    private static void seedActiveConfiguration(final StandardConnectorNode node, final String stepName, final Map<String, ConnectorValueReference> properties) {
        node.getActiveFlowContext().getConfigurationContext().setProperties(stepName, new StepConfiguration(properties));
    }

    private StateManagerProvider stateManagerProviderWithStoredState() {
        return new StateManagerProvider() {
            @Override
            public StateManager getStateManager(final String componentId) {
                final StateManager stateManager = mock(StateManager.class);
                final StateMap storedState = new StandardStateMap(Map.of("key", "value"), Optional.of("1"));
                try {
                    when(stateManager.getState(any(Scope.class))).thenReturn(storedState);
                } catch (final IOException e) {
                    throw new AssertionError(e);
                }
                return stateManager;
            }

            @Override
            public StateManager getStateManager(final String componentId, final boolean dropStateKeySupported) {
                return getStateManager(componentId);
            }

            @Override
            public void shutdown() {
            }

            @Override
            public void enableClusterProvider() {
            }

            @Override
            public void disableClusterProvider() {
            }

            @Override
            public boolean isClusterProviderEnabled() {
                return false;
            }

            @Override
            public void onComponentRemoved(final String componentId) {
            }
        };
    }

    private ConnectorAction findChangeVersionAction(final StandardConnectorNode connectorNode) {
        ConnectorAction changeVersionAction = null;
        for (final ConnectorAction action : connectorNode.getAvailableActions()) {
            if ("CHANGE_VERSION".equals(action.getName())) {
                changeVersionAction = action;
                break;
            }
        }

        assertNotNull(changeVersionAction);
        return changeVersionAction;
    }

    private StandardConnectorNode createConnectorNode() throws FlowUpdateException {
        final SleepingConnector sleepingConnector = new SleepingConnector(Duration.ofMillis(1));
        return createConnectorNode(sleepingConnector);
    }

    private StartBlockingConnector createStartBlockingConnector() {
        startBlockingConnector = new StartBlockingConnector();
        return startBlockingConnector;
    }

    private StandardConnectorNode createConnectorNode(final Connector connector) throws FlowUpdateException {
        final SecretsManager defaultSecretsManager = mock(SecretsManager.class);
        when(defaultSecretsManager.getAllSecrets()).thenReturn(List.of());
        when(defaultSecretsManager.getSecrets(anySet())).thenReturn(Collections.emptyMap());
        when(defaultSecretsManager.getSecrets(anySet(), anyBoolean())).thenReturn(Collections.emptyMap());
        return createConnectorNode(connector, defaultSecretsManager);
    }

    private StandardConnectorNode createConnectorNode(final Connector connector, final ConnectorValidationTrigger validationTrigger) throws FlowUpdateException {
        final SecretsManager defaultSecretsManager = mock(SecretsManager.class);
        when(defaultSecretsManager.getAllSecrets()).thenReturn(List.of());
        when(defaultSecretsManager.getSecrets(anySet())).thenReturn(Collections.emptyMap());
        when(defaultSecretsManager.getSecrets(anySet(), anyBoolean())).thenReturn(Collections.emptyMap());
        return createConnectorNode(connector, defaultSecretsManager, new StandardConnectorStateTransition("TestConnectorNode"), validationTrigger);
    }

    private StandardConnectorNode createConnectorNode(final Connector connector, final ConnectorStateTransition stateTransition) throws FlowUpdateException {
        final SecretsManager defaultSecretsManager = mock(SecretsManager.class);
        when(defaultSecretsManager.getAllSecrets()).thenReturn(List.of());
        when(defaultSecretsManager.getSecrets(anySet())).thenReturn(Collections.emptyMap());
        when(defaultSecretsManager.getSecrets(anySet(), anyBoolean())).thenReturn(Collections.emptyMap());
        return createConnectorNode(connector, defaultSecretsManager, stateTransition);
    }

    private StandardConnectorNode createConnectorNode(final Connector connector, final SecretsManager initializedSecretsManager) throws FlowUpdateException {
        return createConnectorNode(connector, initializedSecretsManager, new StandardConnectorStateTransition("TestConnectorNode"));
    }

    private StandardConnectorNode createConnectorNode(final Connector connector, final SecretsManager initializedSecretsManager,
            final ConnectorStateTransition stateTransition) throws FlowUpdateException {
        return createConnectorNode(connector, initializedSecretsManager, stateTransition, new SynchronousConnectorValidationTrigger());
    }

    private StandardConnectorNode createConnectorNode(final Connector connector, final SecretsManager initializedSecretsManager,
            final ConnectorStateTransition stateTransition, final ConnectorValidationTrigger validationTrigger) throws FlowUpdateException {
        final FlowManager flowManager = mock(FlowManager.class);
        final ConnectorFlowSnapshotMapper snapshotMapper = new ConnectorFlowSnapshotMapper(
            extensionManager, mock(ControllerServiceProvider.class), new InternalPassThroughPropertyEncryptionProvider());
        final StandardConnectorNode node = new StandardConnectorNode(
            "test-connector-id",
            flowManager,
            extensionManager,
            stateManagerProvider,
            null,
            createConnectorDetails(connector),
            "TestConnector",
            connector.getClass().getCanonicalName(),
            new StandardConnectorConfigurationContext(assetManager, secretsManager),
            stateTransition,
            flowContextFactory,
            snapshotMapper,
            validationTrigger,
            false);

        final FrameworkConnectorInitializationContext initializationContext = mock(FrameworkConnectorInitializationContext.class);
        when(initializationContext.getSecretsManager()).thenReturn(initializedSecretsManager);
        when(initializationContext.getAssetManager()).thenReturn(assetManager);
        when(initializationContext.getCounterRepository()).thenReturn(counterRepository);
        when(initializationContext.getComponentMetricReporter()).thenReturn(mock(ComponentMetricReporter.class));

        node.initializeConnector(initializationContext);
        node.loadInitialFlow();
        return node;
    }

    private static class ConcurrentStartConnector extends SleepingConnector {
        private final CountDownLatch validationRequests = new CountDownLatch(2);
        private final CountDownLatch validationRelease = new CountDownLatch(1);
        private final AtomicInteger startInvocations = new AtomicInteger();
        private volatile boolean validationBlocked;

        private ConcurrentStartConnector() {
            super(Duration.ZERO);
        }

        @Override
        public List<ValidationResult> validate(final FlowContext flowContext, final ConnectorValidationContext connectorValidationContext) {
            if (validationBlocked) {
                validationRequests.countDown();
                try {
                    validationRelease.await();
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while waiting to release validation", e);
                }
            }

            return List.of();
        }

        @Override
        public void start(final FlowContext activeContext) {
            startInvocations.incrementAndGet();
        }

        private void blockValidation() {
            validationBlocked = true;
        }

        private boolean awaitValidationRequests(final long timeout, final TimeUnit timeUnit) throws InterruptedException {
            return validationRequests.await(timeout, timeUnit);
        }

        private void releaseValidation() {
            validationRelease.countDown();
        }

        private int getStartInvocations() {
            return startInvocations.get();
        }
    }

    private static class CoordinatedConnectorStateTransition extends StandardConnectorStateTransition {
        private volatile CountDownLatch coordinatedStateReads;

        private CoordinatedConnectorStateTransition() {
            super("TestConnectorNode");
        }

        @Override
        public ConnectorState getCurrentState() {
            final CountDownLatch stateReads = coordinatedStateReads;
            final ConnectorState currentState = super.getCurrentState();
            if (stateReads != null) {
                stateReads.countDown();
                try {
                    if (!stateReads.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Timed out waiting for coordinated state reads");
                    }
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while waiting for coordinated state reads", e);
                } finally {
                    if (stateReads.getCount() == 0) {
                        coordinatedStateReads = null;
                    }
                }
            }

            return currentState;
        }

        private void coordinateNextStateReads(final int count) {
            coordinatedStateReads = new CountDownLatch(count);
        }
    }

    private static class SynchronousConnectorValidationTrigger implements ConnectorValidationTrigger {
        @Override
        public void triggerAsync(final ConnectorNode connector) {
            trigger(connector);
        }

        @Override
        public void trigger(final ConnectorNode connector) {
            connector.performValidation();
        }
    }

    private static class ReloadFailingFlowContextFactory implements FlowContextFactory {
        private final FlowContextFactory delegate;
        private FrameworkFlowContext activeFlowContext;
        private FrameworkFlowContext workingFlowContext;

        private ReloadFailingFlowContextFactory(final FlowContextFactory delegate) {
            this.delegate = delegate;
        }

        @Override
        public FrameworkFlowContext createActiveFlowContext(final String connectorId, final ComponentLog connectorLogger, final Bundle bundle) {
            activeFlowContext = spy(delegate.createActiveFlowContext(connectorId, connectorLogger, bundle));
            return activeFlowContext;
        }

        @Override
        public FrameworkFlowContext createWorkingFlowContext(final String connectorId, final ComponentLog connectorLogger,
                final MutableConnectorConfigurationContext currentConfiguration, final Bundle bundle) {
            workingFlowContext = spy(delegate.createWorkingFlowContext(connectorId, connectorLogger, currentConfiguration, bundle));
            return workingFlowContext;
        }

        private void failActiveContextReload() {
            doThrow(new IllegalStateException("Active context reload failed")).when(activeFlowContext)
                .reload(any(Bundle.class), any(ComponentLog.class), any(MutableConnectorConfigurationContext.class));
        }

        private void failWorkingContextReload() {
            doThrow(new IllegalStateException("Working context reload failed")).when(workingFlowContext)
                .reload(any(Bundle.class), any(ComponentLog.class), any(MutableConnectorConfigurationContext.class));
        }
    }

    /**
     * Blocks the calling thread inside {@link #createWorkingFlowContext} while
     * {@link StandardConnectorNode#recreateWorkingFlowContext()} is in progress, until
     * {@link #releaseWorkingContextCreation()} is invoked.
     */
    private static class BlockingWorkingFlowContextFactory implements FlowContextFactory {
        private final FlowContextFactory delegate;
        private final CountDownLatch workingContextCreationStarted = new CountDownLatch(1);
        private final CountDownLatch permitWorkingContextCreation = new CountDownLatch(1);
        private volatile boolean blockWorkingContextCreation;

        private BlockingWorkingFlowContextFactory(final FlowContextFactory delegate) {
            this.delegate = delegate;
        }

        @Override
        public FrameworkFlowContext createActiveFlowContext(final String connectorId, final ComponentLog connectorLogger, final Bundle bundle) {
            return delegate.createActiveFlowContext(connectorId, connectorLogger, bundle);
        }

        @Override
        public FrameworkFlowContext createWorkingFlowContext(final String connectorId, final ComponentLog connectorLogger,
                final MutableConnectorConfigurationContext currentConfiguration, final Bundle bundle) {

            if (blockWorkingContextCreation) {
                workingContextCreationStarted.countDown();
                try {
                    permitWorkingContextCreation.await();
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while waiting to create the working flow context", e);
                }
            }

            return delegate.createWorkingFlowContext(connectorId, connectorLogger, currentConfiguration, bundle);
        }

        private void blockNextWorkingContextCreation() {
            blockWorkingContextCreation = true;
        }

        private boolean awaitWorkingContextCreation(final long timeout, final TimeUnit timeUnit) throws InterruptedException {
            return workingContextCreationStarted.await(timeout, timeUnit);
        }

        private void releaseWorkingContextCreation() {
            permitWorkingContextCreation.countDown();
        }
    }

    /**
     * Gives each working flow context its own copy of the given configuration, as the framework does, so that changes to the
     * working configuration do not change the active configuration.
     */
    private static class CopyingWorkingFlowContextFactory implements FlowContextFactory {
        private final FlowContextFactory delegate;

        private CopyingWorkingFlowContextFactory(final FlowContextFactory delegate) {
            this.delegate = delegate;
        }

        @Override
        public FrameworkFlowContext createActiveFlowContext(final String connectorId, final ComponentLog connectorLogger, final Bundle bundle) {
            return delegate.createActiveFlowContext(connectorId, connectorLogger, bundle);
        }

        @Override
        public FrameworkFlowContext createWorkingFlowContext(final String connectorId, final ComponentLog connectorLogger,
                final MutableConnectorConfigurationContext currentConfiguration, final Bundle bundle) {
            return delegate.createWorkingFlowContext(connectorId, connectorLogger, currentConfiguration.clone(), bundle);
        }
    }

    private ConnectorDetails createConnectorDetails(final Connector connector) {
        final ComponentLog componentLog = connectorLog == null ? new MockComponentLog("TestConnector", connector) : connectorLog;
        final BundleCoordinate bundleCoordinate = new BundleCoordinate("org.apache.nifi", "test-standard-connector-node", "1.0.0");
        return new ConnectorDetails(connector, bundleCoordinate, componentLog);
    }

    private StepConfiguration createStepConfiguration() {
        return createStepConfiguration(Map.of("testProperty", "testValue"));
    }

    private StepConfiguration createStepConfiguration(final Map<String, String> properties) {
        final Map<String, ConnectorValueReference> valueReferences = new HashMap<>();
        for (final Map.Entry<String, String> entry : properties.entrySet()) {
            valueReferences.put(entry.getKey(), new StringLiteralValue(entry.getValue()));
        }
        return new StepConfiguration(valueReferences);
    }

    private VersionedConfigurationStep createVersionedConfigurationStep(final String stepName, final Map<String, String> properties) {
        final Map<String, VersionedConnectorValueReference> valueReferences = new HashMap<>();
        for (final Map.Entry<String, String> entry : properties.entrySet()) {
            final VersionedConnectorValueReference valueReference = new VersionedConnectorValueReference();
            valueReference.setValueType(ConnectorValueType.STRING_LITERAL.name());
            valueReference.setValue(entry.getValue());
            valueReferences.put(entry.getKey(), valueReference);
        }

        final VersionedConfigurationStep configurationStep = new VersionedConfigurationStep();
        configurationStep.setName(stepName);
        configurationStep.setProperties(valueReferences);
        return configurationStep;
    }

    private ConfigurationStep createConfigurationStep(final String stepName, final String propertyName) {
        final ConnectorPropertyDescriptor propertyDescriptor = new ConnectorPropertyDescriptor.Builder()
            .name(propertyName)
            .description(propertyName)
            .required(false)
            .build();
        final ConnectorPropertyGroup propertyGroup = ConnectorPropertyGroup.builder()
            .name("General")
            .description("General")
            .properties(List.of(propertyDescriptor))
            .build();
        return new ConfigurationStep.Builder()
            .name(stepName)
            .propertyGroups(List.of(propertyGroup))
            .build();
    }

    private ConnectorConfiguration createTestConfiguration() {
        return createTestConfiguration("testGroup", "testProperty", "testValue");
    }

    private ConnectorConfiguration createTestConfiguration(final String configurationStepName, final String propertyName, final String propertyValue) {
        final StepConfiguration stepConfig = new StepConfiguration(Map.of(propertyName, new StringLiteralValue(propertyValue)));
        final NamedStepConfiguration configurationStepConfiguration = new NamedStepConfiguration(configurationStepName, stepConfig);
        return new ConnectorConfiguration(Set.of(configurationStepConfiguration));
    }

    private ConnectorConfiguration createTestConfigurationWithMultipleGroups() {
        final StepConfiguration firstStepConfig = new StepConfiguration(Map.of("prop1", new StringLiteralValue("value1")));
        final NamedStepConfiguration firstConfigurationStepConfiguration = new NamedStepConfiguration("configurationStep1", firstStepConfig);

        final StepConfiguration secondStepConfig = new StepConfiguration(Map.of("prop2", new StringLiteralValue("value2")));
        final NamedStepConfiguration secondConfigurationStepConfiguration = new NamedStepConfiguration("configurationStep2", secondStepConfig);

        return new ConnectorConfiguration(Set.of(firstConfigurationStepConfiguration, secondConfigurationStepConfiguration));
    }

    /**
     * Test connector that tracks method calls for verification
     */
    private static class TrackingConnector extends AbstractConnector {
        private final Set<String> onConfigurationStepConfiguredCalls = new HashSet<>();

        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return getInitialFlow();
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            return List.of();
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) throws FlowUpdateException {
            onConfigurationStepConfiguredCalls.add(stepName);
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }

        public boolean wasOnConfigurationStepConfiguredCalled(final String stepName) {
            return onConfigurationStepConfiguredCalls.contains(stepName);
        }

        public void reset() {
            onConfigurationStepConfiguredCalls.clear();
        }
    }

    private static class DeclaredTrackingConnector extends TrackingConnector {
        private final List<ConfigurationStep> configurationSteps;

        private DeclaredTrackingConnector(final List<ConfigurationStep> configurationSteps) {
            this.configurationSteps = configurationSteps;
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            return configurationSteps;
        }
    }

    /**
     * Test connector that extends TrackingConnector to throw from onStepConfigured for a specific step name.
     * Used to verify that synchronization continues even when one step fails.
     */
    private static class FailingStepConnector extends TrackingConnector {
        private final String failingStepName;
        private boolean failOnStep = false;

        public FailingStepConnector(final String failingStepName) {
            this.failingStepName = failingStepName;
        }

        public void setFailOnStep(final boolean failOnStep) {
            this.failOnStep = failOnStep;
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) throws FlowUpdateException {
            super.onStepConfigured(stepName, workingContext);
            if (failOnStep && failingStepName.equals(stepName)) {
                throw new FlowUpdateException("Simulated failure for step " + stepName);
            }
        }
    }

    /**
     * Test connector that returns invalid validation results from validateConfigurationStep
     */
    private static class ValidationFailingConnector extends AbstractConnector {
        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return getInitialFlow();
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ValidationResult> validateConfigurationStep(final ConfigurationStep configurationStep, final ConnectorConfigurationContext connectorConfigurationContext,
                final ConnectorValidationContext connectorValidationContext) {

            final ValidationResult invalidResult = new ValidationResult.Builder()
                .subject("Test Property")
                .valid(false)
                .explanation("The property value is invalid")
                .build();
            return List.of(invalidResult);
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConfigurationStep testStep = new ConfigurationStep.Builder()
                .name("testStep")
                .build();
            return List.of(testStep);
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }
    }

    /**
     * Connector whose secret property is gated by another property; used to ensure verify does not resolve or validate
     * secret references when dependencies are not satisfied (empty getSecrets map would otherwise fail verification).
     */
    private static class DependentSecretVerifyConnector extends AbstractConnector {
        private boolean verifyInvoked;

        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return null;
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor modeProperty = new ConnectorPropertyDescriptor.Builder()
                .name("Mode")
                .description("Authentication mode")
                .required(true)
                .defaultValue("OFF")
                .allowableValues("OFF", "WITH_SECRET")
                .build();

            final ConnectorPropertyDescriptor secretProperty = new ConnectorPropertyDescriptor.Builder()
                .name("SecretKey")
                .description("Secret when mode requires it")
                .type(PropertyType.SECRET)
                .dependsOn(modeProperty, "WITH_SECRET")
                .build();

            final ConnectorPropertyGroup propertyGroup = ConnectorPropertyGroup.builder()
                .name("g")
                .description("g")
                .properties(List.of(modeProperty, secretProperty))
                .build();

            final ConfigurationStep authStep = new ConfigurationStep.Builder()
                .name("authStep")
                .propertyGroups(List.of(propertyGroup))
                .build();

            return List.of(authStep);
        }

        @Override
        public List<ValidationResult> validateConfigurationStep(final ConfigurationStep configurationStep, final ConnectorConfigurationContext connectorConfigurationContext,
                final ConnectorValidationContext connectorValidationContext) {
            return List.of();
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            verifyInvoked = true;
            return List.of(new ConfigVerificationResult.Builder()
                .verificationStepName("Custom verify")
                .outcome(ConfigVerificationResult.Outcome.SUCCESSFUL)
                .build());
        }
    }

    /**
     * Connector with a single step whose only property holds a list of Asset references. It performs no validation of
     * its own, so any failure reported while verifying comes from the framework's checks of the referenced Assets.
     */
    private static class AssetVerifyConnector extends AbstractConnector {
        private volatile boolean verifyInvoked;

        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return null;
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor filesProperty = new ConnectorPropertyDescriptor.Builder()
                .name(ASSET_PROPERTY)
                .description("Files to read")
                .type(PropertyType.ASSET_LIST)
                .build();

            final ConnectorPropertyGroup propertyGroup = ConnectorPropertyGroup.builder()
                .name("g")
                .description("g")
                .properties(List.of(filesProperty))
                .build();

            final ConfigurationStep step = new ConfigurationStep.Builder()
                .name(ASSET_STEP)
                .propertyGroups(List.of(propertyGroup))
                .build();

            return List.of(step);
        }

        @Override
        public List<ValidationResult> validateConfigurationStep(final ConfigurationStep configurationStep, final ConnectorConfigurationContext connectorConfigurationContext,
                final ConnectorValidationContext connectorValidationContext) {
            return List.of();
        }

        @Override
        public List<ValidationResult> validate(final FlowContext flowContext, final ConnectorValidationContext validationContext) {
            return List.of();
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            verifyInvoked = true;
            return List.of(new ConfigVerificationResult.Builder()
                .verificationStepName("Custom verify")
                .outcome(ConfigVerificationResult.Outcome.SUCCESSFUL)
                .build());
        }

        boolean isVerifyInvoked() {
            return verifyInvoked;
        }
    }

    /**
     * Connector whose Asset list property only applies when the Source property is set to ASSET.
     */
    private static class DependentAssetConnector extends AssetVerifyConnector {
        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor sourceProperty = new ConnectorPropertyDescriptor.Builder()
                .name(ASSET_SOURCE_PROPERTY)
                .description("Where files are read from")
                .required(true)
                .allowableValues("LOCAL", "ASSET")
                .build();

            final ConnectorPropertyDescriptor filesProperty = new ConnectorPropertyDescriptor.Builder()
                .name(ASSET_PROPERTY)
                .description("Files to read when the source is ASSET")
                .type(PropertyType.ASSET_LIST)
                .dependsOn(sourceProperty, "ASSET")
                .build();

            final ConnectorPropertyGroup propertyGroup = ConnectorPropertyGroup.builder()
                .name("g")
                .description("g")
                .properties(List.of(sourceProperty, filesProperty))
                .build();

            final ConfigurationStep step = new ConfigurationStep.Builder()
                .name(ASSET_STEP)
                .propertyGroups(List.of(propertyGroup))
                .build();

            return List.of(step);
        }
    }

    /**
     * Connector with a required, non-dependent SECRET property. Used to confirm that when the framework receives a
     * structurally-empty SECRET_REFERENCE, it surfaces the connector's "is required" message rather than a
     * "[null] could not be found" failure from secret resolution. Defers to AbstractConnector.validateConfigurationStep
     * so the required-property check actually runs.
     */
    private static class RequiredSecretConnector extends AbstractConnector {
        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return null;
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor secretProperty = new ConnectorPropertyDescriptor.Builder()
                .name(REQUIRED_SECRET)
                .description("A required secret with no dependencies")
                .type(PropertyType.SECRET)
                .required(true)
                .build();

            final ConnectorPropertyGroup propertyGroup = ConnectorPropertyGroup.builder()
                .name("g")
                .description("g")
                .properties(List.of(secretProperty))
                .build();

            final ConfigurationStep step = new ConfigurationStep.Builder()
                .name(REQUIRED_STEP)
                .propertyGroups(List.of(propertyGroup))
                .build();

            return List.of(step);
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }
    }

    private static class StartRecordingSecretConnector extends RequiredSecretConnector {
        private final List<String> startedSecrets = new ArrayList<>();

        @Override
        public void start(final FlowContext activeContext) {
            startedSecrets.add(activeContext.getConfigurationContext().getProperty(REQUIRED_STEP, REQUIRED_SECRET).getValue());
        }

        @Override
        public void stop(final FlowContext activeContext) {
        }

        private List<String> getStartedSecrets() {
            return startedSecrets;
        }
    }

    /**
     * Records the value of the required Secret that the Connector sees while its configuration step is validated and verified.
     */
    private static class SecretRecordingVerifyConnector extends RequiredSecretConnector {
        private volatile String validatedSecret;
        private volatile String verifiedSecret;

        @Override
        public List<ValidationResult> validateConfigurationStep(final ConfigurationStep configurationStep, final ConnectorConfigurationContext connectorConfigurationContext,
                final ConnectorValidationContext connectorValidationContext) {
            validatedSecret = connectorConfigurationContext.getProperty(REQUIRED_STEP, REQUIRED_SECRET).getValue();
            return super.validateConfigurationStep(configurationStep, connectorConfigurationContext, connectorValidationContext);
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            verifiedSecret = flowContext.getConfigurationContext().createWithOverrides(stepName, overrides).getProperty(stepName, REQUIRED_SECRET).getValue();
            return List.of();
        }

        String getValidatedSecret() {
            return validatedSecret;
        }

        String getVerifiedSecret() {
            return verifiedSecret;
        }
    }

    private static class DefaultValueConnector extends AbstractConnector {
        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return null;
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor greeting = new ConnectorPropertyDescriptor.Builder()
                .name("Greeting")
                .description("Greeting text")
                .required(true)
                .defaultValue("Hello")
                .build();

            final ConnectorPropertyDescriptor repeatCount = new ConnectorPropertyDescriptor.Builder()
                .name("Repeat Count")
                .description("Number of times to repeat the greeting")
                .required(true)
                .defaultValue("1")
                .build();

            final ConnectorPropertyGroup propertyGroup = ConnectorPropertyGroup.builder()
                .name("General")
                .description("General settings")
                .properties(List.of(greeting, repeatCount))
                .build();

            final ConfigurationStep step = new ConfigurationStep.Builder()
                .name("settings")
                .propertyGroups(List.of(propertyGroup))
                .build();

            return List.of(step);
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }
    }

    private static class ImmutableDefaultConnector extends AbstractConnector {
        private static final String STEP_NAME = "settings";
        private static final String PROPERTY_NAME = "Legacy Format Support";

        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return null;
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) throws FlowUpdateException {
            final String activeValue = activeContext.getConfigurationContext().getProperty(STEP_NAME, PROPERTY_NAME).getValue();
            final String workingValue = workingContext.getConfigurationContext().getProperty(STEP_NAME, PROPERTY_NAME).getValue();
            if (activeValue != null && !activeValue.equals(workingValue)) {
                throw new FlowUpdateException("%s cannot be changed after the connector has been started. Active value: %s, Requested value: %s"
                    .formatted(PROPERTY_NAME, activeValue, workingValue));
            }
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor legacyFormatSupport = new ConnectorPropertyDescriptor.Builder()
                .name(PROPERTY_NAME)
                .description("Controls legacy output formatting")
                .required(true)
                .defaultValue("STANDARD")
                .build();
            final ConnectorPropertyGroup propertyGroup = ConnectorPropertyGroup.builder()
                .name("General")
                .description("General settings")
                .properties(List.of(legacyFormatSupport))
                .build();
            return List.of(new ConfigurationStep.Builder()
                .name(STEP_NAME)
                .propertyGroups(List.of(propertyGroup))
                .build());
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName,
                final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }
    }

    private static class DefaultValueVerifyingConnector extends DefaultValueConnector {
        private String verifiedGreeting;
        private String verifiedRepeatCount;

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            final ConnectorConfigurationContext configurationContext = flowContext.getConfigurationContext().createWithOverrides(stepName, overrides);
            verifiedGreeting = configurationContext.getProperty(stepName, "Greeting").getValue();
            verifiedRepeatCount = configurationContext.getProperty(stepName, "Repeat Count").getValue();
            return List.of();
        }

        public String getVerifiedGreeting() {
            return verifiedGreeting;
        }

        public String getVerifiedRepeatCount() {
            return verifiedRepeatCount;
        }
    }

    private static class DependentDefaultValueConnector extends AbstractConnector {
        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return null;
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor sslMode = new ConnectorPropertyDescriptor.Builder()
                .name("SSL Mode")
                .description("Whether SSL is required")
                .required(false)
                .defaultValue("REQUIRED")
                .build();

            final ConnectorPropertyDescriptor truststoreFilename = new ConnectorPropertyDescriptor.Builder()
                .name("Truststore Filename")
                .description("Location of the truststore")
                .required(true)
                .dependsOn(sslMode, "REQUIRED")
                .build();

            final ConnectorPropertyGroup propertyGroup = ConnectorPropertyGroup.builder()
                .name("Security")
                .description("Security settings")
                .properties(List.of(sslMode, truststoreFilename))
                .build();

            final ConfigurationStep step = new ConfigurationStep.Builder()
                .name("settings")
                .propertyGroups(List.of(propertyGroup))
                .build();

            return List.of(step);
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }
    }

    private static class DeclaredStepRecordingConnector extends AbstractConnector {
        private final Set<String> configuredStepNames = new HashSet<>();

        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return null;
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor greeting = new ConnectorPropertyDescriptor.Builder()
                .name("Greeting")
                .description("Greeting text")
                .required(true)
                .defaultValue("Hello")
                .build();

            final ConfigurationStep settings = new ConfigurationStep.Builder()
                .name("settings")
                .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                    .name("General")
                    .description("General settings")
                    .properties(List.of(greeting))
                    .build()))
                .build();

            final ConnectorPropertyDescriptor extraProperty = new ConnectorPropertyDescriptor.Builder()
                .name("Extra Property")
                .description("Property added by a newer version of the Connector")
                .required(true)
                .defaultValue("default")
                .build();

            final ConfigurationStep extra = new ConfigurationStep.Builder()
                .name("extra")
                .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                    .name("Extra Group")
                    .description("Group added by a newer version of the Connector")
                    .properties(List.of(extraProperty))
                    .build()))
                .build();

            return List.of(settings, extra);
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
            configuredStepNames.add(stepName);
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }

        Set<String> getConfiguredStepNames() {
            return configuredStepNames;
        }
    }

    private static class LegacyStepRemovingConnector extends AbstractConnector {
        private final Set<String> configuredStepNames = new HashSet<>();
        private final Set<ClassLoader> migrationClassLoaders = new HashSet<>();

        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return null;
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public void migrateProperties(final ConnectorPropertyConfiguration configuration) {
            migrationClassLoaders.add(Thread.currentThread().getContextClassLoader());
            configuration.removeStep("legacy");
        }

        Set<ClassLoader> getMigrationClassLoaders() {
            return migrationClassLoaders;
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor greeting = new ConnectorPropertyDescriptor.Builder()
                .name("Greeting")
                .description("Greeting text")
                .required(true)
                .defaultValue("Hello")
                .build();

            final ConfigurationStep settings = new ConfigurationStep.Builder()
                .name("settings")
                .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                    .name("General")
                    .description("General settings")
                    .properties(List.of(greeting))
                    .build()))
                .build();

            final ConnectorPropertyDescriptor legacyProperty = new ConnectorPropertyDescriptor.Builder()
                .name("Legacy Property")
                .description("Property of a step removed during migration")
                .required(true)
                .defaultValue("old")
                .build();

            final ConfigurationStep legacy = new ConfigurationStep.Builder()
                .name("legacy")
                .propertyGroups(List.of(ConnectorPropertyGroup.builder()
                    .name("Legacy Group")
                    .description("Group of a step removed during migration")
                    .properties(List.of(legacyProperty))
                    .build()))
                .build();

            return List.of(settings, legacy);
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
            configuredStepNames.add(stepName);
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }

        Set<String> getConfiguredStepNames() {
            return configuredStepNames;
        }
    }

    private static class TransitiveDependencyConnector extends AbstractConnector {
        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return null;
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            final ConnectorPropertyDescriptor authentication = new ConnectorPropertyDescriptor.Builder()
                .name("Authentication")
                .description("Authentication mode")
                .required(false)
                .build();

            final ConnectorPropertyDescriptor username = new ConnectorPropertyDescriptor.Builder()
                .name("Username")
                .description("Username used for authentication")
                .required(true)
                .defaultValue("admin")
                .dependsOn(authentication, "Basic")
                .build();

            final ConnectorPropertyDescriptor password = new ConnectorPropertyDescriptor.Builder()
                .name("Password")
                .description("Password used for authentication")
                .required(true)
                .dependsOn(username)
                .build();

            final ConnectorPropertyGroup propertyGroup = ConnectorPropertyGroup.builder()
                .name("Security")
                .description("Security settings")
                .properties(List.of(authentication, username, password))
                .build();

            final ConfigurationStep step = new ConfigurationStep.Builder()
                .name("settings")
                .propertyGroups(List.of(propertyGroup))
                .build();

            return List.of(step);
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }
    }

    /**
     * Test connector whose start blocks until it is explicitly released, and which records whether its stop was
     * invoked while a start was still in progress. Used to exercise the interleaving of a stop request with an
     * in-flight start.
     */
    private static class StartBlockingConnector extends AbstractConnector {
        private static final long MAX_START_BLOCK_SECONDS = 30L;

        private final CountDownLatch startEnteredLatch = new CountDownLatch(1);
        private final CountDownLatch startReleaseLatch = new CountDownLatch(1);
        private final CountDownLatch stopEnteredLatch = new CountDownLatch(1);
        private volatile boolean starting = false;
        private volatile boolean stoppedWhileStarting = false;
        private volatile boolean failStart = false;

        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return getInitialFlow();
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            return List.of();
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }

        @Override
        public void start(final FlowContext activeContext) throws FlowUpdateException {
            starting = true;
            startEnteredLatch.countDown();

            // The wait is bounded so that a test which fails before releasing the start cannot leave a scheduler
            // thread blocked indefinitely, which would hang shutdown of the scheduler during teardown.
            try {
                startReleaseLatch.await(MAX_START_BLOCK_SECONDS, TimeUnit.SECONDS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new FlowUpdateException(e);
            } finally {
                starting = false;
            }

            if (failStart) {
                throw new FlowUpdateException("Intentional start failure");
            }
        }

        @Override
        public void stop(final FlowContext activeContext) {
            if (starting) {
                stoppedWhileStarting = true;
            }

            stopEnteredLatch.countDown();
        }

        public boolean awaitStartEntered(final long timeout, final TimeUnit unit) throws InterruptedException {
            return startEnteredLatch.await(timeout, unit);
        }

        public boolean awaitStopEntered(final long timeout, final TimeUnit unit) throws InterruptedException {
            return stopEnteredLatch.await(timeout, unit);
        }

        public void releaseStart() {
            startReleaseLatch.countDown();
        }

        public void failStart() {
            failStart = true;
        }

        public boolean wasStoppedWhileStarting() {
            return stoppedWhileStarting;
        }
    }

    private static void assertEvolutionContextClosed(final FlowEvolutionContext context) {
        final IllegalStateException preUpgradeFailure = assertThrows(IllegalStateException.class, context::getPreUpgradeActiveFlowContext);
        assertTrue(preUpgradeFailure.getMessage().contains("can no longer be used"));
        final IllegalStateException postUpgradeFailure = assertThrows(IllegalStateException.class, context::getPostUpgradeBundle);
        assertTrue(postUpgradeFailure.getMessage().contains("can no longer be used"));
    }

    /**
     * Test connector that allows control over when drainFlowFiles completes via a CompletableFuture
     */
    private static class DrainBlockingConnector extends AbstractConnector {
        private final CompletableFuture<Void> drainCompletionFuture;

        public DrainBlockingConnector(final CompletableFuture<Void> drainCompletionFuture) {
            this.drainCompletionFuture = drainCompletionFuture;
        }

        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return getInitialFlow();
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            return List.of();
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }

        @Override
        public CompletableFuture<Void> drainFlowFiles(final FlowContext flowContext) {
            return drainCompletionFuture;
        }
    }

    /**
     * Test connector that uses a busy loop for draining that never completes naturally,
     * but can be interrupted via cancellation.
     */
    private static class BusyLoopDrainConnector extends AbstractConnector {
        private volatile boolean interrupted = false;
        private volatile boolean stopCalled = false;
        private final AtomicReference<Thread> drainThreadRef = new AtomicReference<>();
        private final CountDownLatch drainStartedLatch = new CountDownLatch(1);
        private final CountDownLatch drainCompletedLatch = new CountDownLatch(1);

        @Override
        public VersionedExternalFlow getInitialFlow() {
            return null;
        }

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext activeFlowContext) {
            return getInitialFlow();
        }

        @Override
        public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        public List<ConfigurationStep> getConfigurationSteps() {
            return List.of();
        }

        @Override
        public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) {
        }

        @Override
        protected void onStepConfigured(final String stepName, final FlowContext workingContext) {
        }

        @Override
        public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
            return List.of();
        }

        @Override
        public void stop(final FlowContext activeContext) {
            stopCalled = true;
        }

        @Override
        public CompletableFuture<Void> drainFlowFiles(final FlowContext flowContext) {
            final CompletableFuture<Void> future = new CompletableFuture<>();

            final Thread drainThread = new Thread(() -> {
                drainStartedLatch.countDown();
                try {
                    while (!Thread.currentThread().isInterrupted()) {
                        // Busy loop that never completes naturally
                    }
                } finally {
                    interrupted = Thread.currentThread().isInterrupted();
                    drainCompletedLatch.countDown();
                }
            });

            drainThreadRef.set(drainThread);

            future.whenComplete((result, throwable) -> {
                final Thread thread = drainThreadRef.get();
                if (thread != null) {
                    thread.interrupt();
                }
            });

            drainThread.start();

            return future;
        }

        public boolean awaitDrainStarted(final long timeout, final TimeUnit unit) throws InterruptedException {
            return drainStartedLatch.await(timeout, unit);
        }

        public boolean awaitDrainCompleted(final long timeout, final TimeUnit unit) throws InterruptedException {
            return drainCompletedLatch.await(timeout, unit);
        }

        public boolean wasInterrupted() {
            return interrupted;
        }

        public boolean wasStopCalled() {
            return stopCalled;
        }
    }

    private static final class GatedActiveFlowConnector extends FlowEvolutionHookConnector {
        final CountDownLatch reachedActiveFlow = new CountDownLatch(1);
        final CountDownLatch releaseActiveFlow = new CountDownLatch(1);

        @Override
        public VersionedExternalFlow getActiveFlow(final FlowContext flowContext) {
            reachedActiveFlow.countDown();
            try {
                if (!releaseActiveFlow.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting to return the active flow");
                }
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting to return the active flow", e);
            }
            return super.getActiveFlow(flowContext);
        }
    }

}
