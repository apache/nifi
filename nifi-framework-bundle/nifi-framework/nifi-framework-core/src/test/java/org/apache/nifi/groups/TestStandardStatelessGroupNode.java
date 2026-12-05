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

package org.apache.nifi.groups;

import org.apache.nifi.asset.AssetManager;
import org.apache.nifi.bundle.Bundle;
import org.apache.nifi.components.state.StateManagerProvider;
import org.apache.nifi.components.validation.ValidationTrigger;
import org.apache.nifi.controller.FlowController;
import org.apache.nifi.controller.GarbageCollectionLog;
import org.apache.nifi.controller.MockStateManagerProvider;
import org.apache.nifi.controller.ProcessorNode;
import org.apache.nifi.controller.ReloadComponent;
import org.apache.nifi.controller.ScheduledState;
import org.apache.nifi.controller.flow.StandardFlowManager;
import org.apache.nifi.controller.flowanalysis.FlowAnalyzer;
import org.apache.nifi.controller.kerberos.KerberosConfig;
import org.apache.nifi.controller.metrics.ComponentMetricReporter;
import org.apache.nifi.controller.repository.ContentRepository;
import org.apache.nifi.controller.repository.FlowFileEventRepository;
import org.apache.nifi.controller.repository.FlowFileRepository;
import org.apache.nifi.controller.repository.StandardCounterRepository;
import org.apache.nifi.controller.repository.claim.StandardResourceClaimManager;
import org.apache.nifi.controller.scheduling.LifecycleStateManager;
import org.apache.nifi.controller.scheduling.RepositoryContextFactory;
import org.apache.nifi.controller.scheduling.SchedulingAgent;
import org.apache.nifi.controller.scheduling.StandardLifecycleStateManager;
import org.apache.nifi.controller.scheduling.StandardProcessScheduler;
import org.apache.nifi.controller.service.ControllerServiceProvider;
import org.apache.nifi.controller.service.StandardControllerServiceProvider;
import org.apache.nifi.engine.FlowEngine;
import org.apache.nifi.flow.ExecutionEngine;
import org.apache.nifi.groups.processors.GatedLifecycleProcessor;
import org.apache.nifi.groups.processors.GatedLifecycleProcessor.LifecycleGate;
import org.apache.nifi.mock.MockNodeTypeProvider;
import org.apache.nifi.nar.ExtensionDiscoveringManager;
import org.apache.nifi.nar.StandardExtensionDiscoveringManager;
import org.apache.nifi.nar.SystemBundle;
import org.apache.nifi.parameter.StandardParameterContextManager;
import org.apache.nifi.provenance.ProvenanceRepository;
import org.apache.nifi.python.PythonBridge;
import org.apache.nifi.reporting.BulletinRepository;
import org.apache.nifi.scheduling.SchedulingStrategy;
import org.apache.nifi.security.encryption.InternalPassThroughPropertyEncryptionProvider;
import org.apache.nifi.util.NiFiProperties;
import org.apache.nifi.validation.RuleViolationsManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TestStandardStatelessGroupNode {
    private static final long TIMEOUT_SECONDS = 10;

    private FlowEngine componentLifecycleThreadPool;
    private StandardProcessScheduler processScheduler;
    private StandardFlowManager flowManager;
    private ControllerServiceProvider controllerServiceProvider;

    @BeforeEach
    public void setup() {
        final ExtensionDiscoveringManager extensionManager = new StandardExtensionDiscoveringManager();
        final BulletinRepository bulletinRepository = mock(BulletinRepository.class);
        final StateManagerProvider stateManagerProvider = new MockStateManagerProvider();
        final LifecycleStateManager lifecycleStateManager = new StandardLifecycleStateManager();
        final ReloadComponent reloadComponent = mock(ReloadComponent.class);
        final NiFiProperties nifiProperties = NiFiProperties.createBasicNiFiProperties("src/test/resources/conf/nifi.properties", Map.of(
            NiFiProperties.ADMINISTRATIVE_YIELD_DURATION, "10 millis"));

        final FlowFileRepository flowFileRepository = mock(FlowFileRepository.class);
        final ContentRepository contentRepository = mock(ContentRepository.class);
        final ProvenanceRepository provenanceRepository = mock(ProvenanceRepository.class);
        final RepositoryContextFactory repositoryContextFactory = mock(RepositoryContextFactory.class);
        when(repositoryContextFactory.getFlowFileRepository()).thenReturn(flowFileRepository);
        when(repositoryContextFactory.getContentRepository()).thenReturn(contentRepository);
        when(repositoryContextFactory.getProvenanceRepository()).thenReturn(provenanceRepository);

        final FlowController flowController = mock(FlowController.class);
        when(flowController.isInitialized()).thenReturn(true);
        when(flowController.getExtensionManager()).thenReturn(extensionManager);
        when(flowController.getStateManagerProvider()).thenReturn(stateManagerProvider);
        when(flowController.getReloadComponent()).thenReturn(reloadComponent);
        when(flowController.getRepositoryContextFactory()).thenReturn(repositoryContextFactory);
        when(flowController.getResourceClaimManager()).thenReturn(new StandardResourceClaimManager());
        when(flowController.getCounterRepository()).thenReturn(new StandardCounterRepository());
        when(flowController.getComponentMetricReporter()).thenReturn(mock(ComponentMetricReporter.class));
        when(flowController.getGarbageCollectionLog()).thenReturn(mock(GarbageCollectionLog.class));
        when(flowController.getProvenanceRepository()).thenReturn(provenanceRepository);
        when(flowController.getBulletinRepository()).thenReturn(bulletinRepository);
        when(flowController.getLifecycleStateManager()).thenReturn(lifecycleStateManager);
        when(flowController.getFlowFileEventRepository()).thenReturn(mock(FlowFileEventRepository.class));
        when(flowController.getValidationTrigger()).thenReturn(mock(ValidationTrigger.class));
        when(flowController.getPropertyEncryptionProvider()).thenReturn(new InternalPassThroughPropertyEncryptionProvider());
        when(flowController.getAssetManager()).thenReturn(mock(AssetManager.class));
        when(flowController.createKerberosConfig(any(NiFiProperties.class))).thenReturn(KerberosConfig.NOT_CONFIGURED);

        componentLifecycleThreadPool = new FlowEngine(4, "Component Lifecycle Thread Pool", true);
        processScheduler = new StandardProcessScheduler(componentLifecycleThreadPool, extensionManager, new MockNodeTypeProvider(), () -> controllerServiceProvider,
            reloadComponent, stateManagerProvider, nifiProperties, lifecycleStateManager);
        processScheduler.setSchedulingAgent(SchedulingStrategy.TIMER_DRIVEN, mock(SchedulingAgent.class));
        when(flowController.getProcessScheduler()).thenReturn(processScheduler);

        final Bundle systemBundle = SystemBundle.create(nifiProperties);
        extensionManager.discoverExtensions(systemBundle, Set.of());

        flowManager = new StandardFlowManager(nifiProperties, null, flowController, mock(FlowFileEventRepository.class), new StandardParameterContextManager());
        controllerServiceProvider = new StandardControllerServiceProvider(processScheduler, bulletinRepository, flowManager, extensionManager);
        when(flowController.getControllerServiceProvider()).thenReturn(controllerServiceProvider);
        when(flowController.getFlowManager()).thenReturn(flowManager);
        flowManager.initialize(controllerServiceProvider, mock(PythonBridge.class), mock(FlowAnalyzer.class), mock(RuleViolationsManager.class));

        final ProcessGroup rootGroup = flowManager.createProcessGroup("root");
        rootGroup.setName("Root");
        flowManager.setRootGroup(rootGroup);
    }

    @AfterEach
    public void tearDown() {
        GatedLifecycleProcessor.releaseAll();
        componentLifecycleThreadPool.shutdown();
    }

    @Test
    @Timeout(60)
    public void testStartFutureContract() throws Exception {
        final ProcessGroup statelessGroup = flowManager.createProcessGroup("stateless-group");
        statelessGroup.setName("Stateless Group");
        flowManager.getRootGroup().addProcessGroup(statelessGroup);
        statelessGroup.setExecutionEngine(ExecutionEngine.STATELESS);

        final ProcessorNode processor = flowManager.createProcessor(GatedLifecycleProcessor.class.getName(), "gated-processor", SystemBundle.SYSTEM_BUNDLE_COORDINATE);
        statelessGroup.addProcessor(processor);
        processor.performValidation();

        final StatelessGroupNode groupNode = statelessGroup.getStatelessGroupNode().orElseThrow();
        final String processorId = processor.getIdentifier();

        // Hold the Stateless flow in @OnScheduled so that the group stays STARTING; a second start joins the attempt in progress.
        final LifecycleGate startGate = GatedLifecycleProcessor.holdOnScheduled(processorId);
        final CompletableFuture<Void> firstStart = startGroup(groupNode);
        assertTrue(startGate.awaitEntered(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertEquals(ScheduledState.STARTING, groupNode.getCurrentState());

        final CompletableFuture<Void> startWhileStarting = startGroup(groupNode);
        assertFalse(firstStart.isDone());
        assertFalse(startWhileStarting.isDone());

        startGate.release();
        firstStart.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        startWhileStarting.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertEquals(ScheduledState.RUNNING, groupNode.getCurrentState());

        // A start request for a group that is already running is already complete.
        assertTrue(startGroup(groupNode).isDone());

        // Hold the Stateless flow in @OnUnscheduled so that the group stays STOPPING; a start request fails because Stateless Groups do not restart themselves.
        final LifecycleGate stopGate = GatedLifecycleProcessor.holdOnUnscheduled(processorId);
        final CompletableFuture<Void> stopFuture = processScheduler.stopStatelessGroup(groupNode);
        assertTrue(stopGate.awaitEntered(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertEquals(ScheduledState.STOPPING, groupNode.getCurrentState());

        final ExecutionException rejected = assertThrows(ExecutionException.class, () -> startGroup(groupNode).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, rejected.getCause());

        stopGate.release();
        stopFuture.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertEquals(ScheduledState.STOPPED, groupNode.getCurrentState());

        // A stop while STARTING cancels the start Future immediately, and the abandoned attempt shuts down the flow it created once it finishes.
        final LifecycleGate restartGate = GatedLifecycleProcessor.holdOnScheduled(processorId);
        final CompletableFuture<Void> abandonedStart = startGroup(groupNode);
        assertTrue(restartGate.awaitEntered(TIMEOUT_SECONDS, TimeUnit.SECONDS));

        final CompletableFuture<Void> stopWhileStarting = processScheduler.stopStatelessGroup(groupNode);
        assertThrows(CancellationException.class, () -> abandonedStart.getNow(null));
        stopWhileStarting.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertEquals(ScheduledState.STOPPED, groupNode.getCurrentState());

        final LifecycleGate abandonedShutdownGate = GatedLifecycleProcessor.holdOnUnscheduled(processorId);
        restartGate.release();
        assertTrue(abandonedShutdownGate.awaitEntered(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        abandonedShutdownGate.release();
        assertEquals(ScheduledState.STOPPED, groupNode.getCurrentState());
    }

    private CompletableFuture<Void> startGroup(final StatelessGroupNode groupNode) {
        groupNode.setDesiredState(ScheduledState.RUNNING);
        return processScheduler.startStatelessGroup(groupNode);
    }
}
