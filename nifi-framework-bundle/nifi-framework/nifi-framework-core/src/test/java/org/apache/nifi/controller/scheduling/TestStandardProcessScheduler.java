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
package org.apache.nifi.controller.scheduling;

import org.apache.commons.io.FileUtils;
import org.apache.nifi.annotation.lifecycle.OnDisabled;
import org.apache.nifi.annotation.lifecycle.OnEnabled;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.bundle.Bundle;
import org.apache.nifi.bundle.BundleCoordinate;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.state.StateManagerProvider;
import org.apache.nifi.components.validation.ValidationStatus;
import org.apache.nifi.components.validation.ValidationTrigger;
import org.apache.nifi.components.validation.VerifiableComponentFactory;
import org.apache.nifi.connectable.Connectable;
import org.apache.nifi.connectable.Funnel;
import org.apache.nifi.connectable.Port;
import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.controller.ConfigurationContext;
import org.apache.nifi.controller.ExtensionBuilder;
import org.apache.nifi.controller.FlowController;
import org.apache.nifi.controller.LoggableComponent;
import org.apache.nifi.controller.NodeTypeProvider;
import org.apache.nifi.controller.ProcessScheduler;
import org.apache.nifi.controller.ProcessorNode;
import org.apache.nifi.controller.ReloadComponent;
import org.apache.nifi.controller.ReportingTaskNode;
import org.apache.nifi.controller.ScheduledState;
import org.apache.nifi.controller.StandardProcessorNode;
import org.apache.nifi.controller.TerminationAwareLogger;
import org.apache.nifi.controller.ValidationContextFactory;
import org.apache.nifi.controller.flow.FlowManager;
import org.apache.nifi.controller.kerberos.KerberosConfig;
import org.apache.nifi.controller.reporting.StandardReportingInitializationContext;
import org.apache.nifi.controller.reporting.StandardReportingTaskNode;
import org.apache.nifi.controller.repository.ActiveProcessSessionFactory;
import org.apache.nifi.controller.repository.WeakHashMapProcessSessionFactory;
import org.apache.nifi.controller.scheduling.processors.FailOnScheduledProcessor;
import org.apache.nifi.controller.service.ControllerServiceNode;
import org.apache.nifi.controller.service.ControllerServiceProvider;
import org.apache.nifi.controller.service.ControllerServiceState;
import org.apache.nifi.controller.service.StandardConfigurationContext;
import org.apache.nifi.controller.service.StandardControllerServiceProvider;
import org.apache.nifi.controller.service.mock.MockProcessGroup;
import org.apache.nifi.engine.FlowEngine;
import org.apache.nifi.flow.ExecutionEngine;
import org.apache.nifi.groups.ProcessGroup;
import org.apache.nifi.lifecycle.ProcessorStopLifecycleMethods;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.nar.ExtensionDiscoveringManager;
import org.apache.nifi.nar.StandardExtensionDiscoveringManager;
import org.apache.nifi.nar.SystemBundle;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.ProcessSessionFactory;
import org.apache.nifi.processor.Processor;
import org.apache.nifi.processor.StandardProcessorInitializationContext;
import org.apache.nifi.processor.StandardValidationContextFactory;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.reporting.AbstractReportingTask;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.reporting.ReportingContext;
import org.apache.nifi.reporting.ReportingInitializationContext;
import org.apache.nifi.reporting.ReportingTask;
import org.apache.nifi.scheduling.SchedulingStrategy;
import org.apache.nifi.util.NiFiProperties;
import org.apache.nifi.util.SynchronousValidationTrigger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.AdditionalMatchers;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import java.io.File;
import java.lang.ref.Reference;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TestStandardProcessScheduler {

    private StandardProcessScheduler scheduler = null;
    private ReportingTaskNode taskNode = null;
    private TestReportingTask reportingTask = null;
    private final StateManagerProvider stateMgrProvider = mock(StateManagerProvider.class);
    private FlowController controller;
    private FlowManager flowManager;
    private ProcessGroup rootGroup;
    private NiFiProperties nifiProperties;
    private Bundle systemBundle;
    private ExtensionDiscoveringManager extensionManager;
    private ControllerServiceProvider serviceProvider;

    private volatile String propsFile = TestStandardProcessScheduler.class.getResource("/standardprocessschedulertest.nifi.properties").getFile();

    @BeforeEach
    public void setup() throws InitializationException {
        final Map<String, String> overrideProperties = new HashMap<>();
        overrideProperties.put(NiFiProperties.ADMINISTRATIVE_YIELD_DURATION, "2 millis");
        overrideProperties.put(NiFiProperties.PROCESSOR_SCHEDULING_TIMEOUT, "10 millis");
        this.nifiProperties = NiFiProperties.createBasicNiFiProperties(propsFile, overrideProperties);

        // load the system bundle
        systemBundle = SystemBundle.create(nifiProperties);
        extensionManager = new StandardExtensionDiscoveringManager();
        extensionManager.discoverExtensions(systemBundle, Collections.emptySet());

        final FlowController schedulerFlowController = mock(FlowController.class);
        when(schedulerFlowController.getReloadComponent()).thenReturn(mock(ReloadComponent.class));
        scheduler = new StandardProcessScheduler(new FlowEngine(1, "Unit Test", true), schedulerFlowController,
            stateMgrProvider, nifiProperties, new StandardLifecycleStateManager());
        scheduler.setSchedulingAgent(SchedulingStrategy.TIMER_DRIVEN, mock(SchedulingAgent.class));

        reportingTask = new TestReportingTask();
        final ReportingInitializationContext config = new StandardReportingInitializationContext(UUID.randomUUID().toString(), "Test", SchedulingStrategy.TIMER_DRIVEN, "5 secs",
                mock(ComponentLog.class), null, KerberosConfig.NOT_CONFIGURED, null);
        reportingTask.initialize(config);

        final ValidationContextFactory validationContextFactory = new StandardValidationContextFactory(null);
        final TerminationAwareLogger logger = mock(TerminationAwareLogger.class);
        final ReloadComponent reloadComponent = mock(ReloadComponent.class);
        final LoggableComponent<ReportingTask> loggableComponent = new LoggableComponent<>(reportingTask, systemBundle.getBundleDetails().getCoordinate(), logger);
        taskNode = new StandardReportingTaskNode(loggableComponent, UUID.randomUUID().toString(), mock(FlowController.class), scheduler, validationContextFactory,
            reloadComponent, extensionManager, new SynchronousValidationTrigger());

        flowManager = mock(FlowManager.class);
        controller = mock(FlowController.class);
        when(controller.getFlowManager()).thenReturn(flowManager);
        when(controller.getExtensionManager()).thenReturn(extensionManager);

        serviceProvider = new StandardControllerServiceProvider(scheduler, null, flowManager, extensionManager);

        final ConcurrentMap<String, ProcessorNode> processorMap = new ConcurrentHashMap<>();
        doAnswer((Answer<ProcessorNode>) invocation -> {
            final String id = invocation.getArgument(0);
            return processorMap.get(id);
        }).when(flowManager).getProcessorNode(anyString());

        doAnswer((Answer<Object>) invocation -> {
            final ProcessorNode procNode = invocation.getArgument(0);
            processorMap.putIfAbsent(procNode.getIdentifier(), procNode);
            return null;
        }).when(flowManager).onProcessorAdded(any(ProcessorNode.class));

        when(controller.getControllerServiceProvider()).thenReturn(serviceProvider);

        rootGroup = new MockProcessGroup(flowManager);
        when(flowManager.getGroup(anyString())).thenReturn(rootGroup);

        when(controller.getReloadComponent()).thenReturn(mock(ReloadComponent.class));

        doAnswer((Answer<ControllerServiceNode>) invocation -> {
            final String type = invocation.getArgument(0);
            final String id = invocation.getArgument(1);
            final BundleCoordinate bundleCoordinate = invocation.getArgument(2);

            final ControllerServiceNode serviceNode = new ExtensionBuilder()
                .identifier(id)
                .type(type)
                .bundleCoordinate(bundleCoordinate)
                .controllerServiceProvider(serviceProvider)
                .processScheduler(mock(ProcessScheduler.class))
                .nodeTypeProvider(mock(NodeTypeProvider.class))
                .validationTrigger(mock(ValidationTrigger.class))
                .reloadComponent(mock(ReloadComponent.class))
                .verifiableComponentFactory(mock(VerifiableComponentFactory.class))
                .stateManagerProvider(mock(StateManagerProvider.class))
                .extensionManager(extensionManager)
                .buildControllerService();

            serviceProvider.onControllerServiceAdded(serviceNode);
            return serviceNode;
        }).when(flowManager).createControllerService(anyString(), anyString(), any(BundleCoordinate.class),
            AdditionalMatchers.or(anySet(), isNull()), anyBoolean(), anyBoolean(), nullable(String.class));
    }

    @AfterEach
    public void after() throws Exception {
        controller.shutdown(true);
        FileUtils.deleteDirectory(new File("./target/standardprocessschedulertest"));
    }

    /**
     * We have run into an issue where a Reporting Task is scheduled to run but
     * throws an Exception from a method with the @OnScheduled annotation. User
     * stops Reporting Task, updates configuration to fix the issue. Reporting
     * Task then finishes running @OnSchedule method and is then scheduled to
     * run. This unit test is intended to verify that we have this resolved.
     */
    @Test
    public void testReportingTaskDoesntKeepRunningAfterStop() throws InterruptedException {
        taskNode.performValidation();
        scheduler.schedule(taskNode);

        // Let it try to run a few times.
        Thread.sleep(25L);

        scheduler.unschedule(taskNode);

        final int attempts = reportingTask.onScheduleAttempts.get();
        // give it a sec to make sure that it's finished running.
        Thread.sleep(250L);
        final int attemptsAfterStop = reportingTask.onScheduleAttempts.get() - attempts;

        // allow 1 extra run, due to timing issues that could call it as it's being stopped.
        assertTrue(attemptsAfterStop <= 1,
                "After unscheduling Reporting Task, task ran an additional " + attemptsAfterStop + " times");
    }

    @Test
    @Timeout(30)
    public void testReportingTaskRunsWithVirtualThreadSchedulingAgent() throws InterruptedException, InitializationException {
        verifyReportingTaskRunsWithSchedulingAgent(true);
    }

    @Test
    @Timeout(30)
    public void testReportingTaskRunsWithTimerDrivenSchedulingAgent() throws InterruptedException, InitializationException {
        verifyReportingTaskRunsWithSchedulingAgent(false);
    }

    private void verifyReportingTaskRunsWithSchedulingAgent(final boolean virtualThreads) throws InterruptedException, InitializationException {
        final FlowController flowController = mock(FlowController.class);
        when(flowController.getExtensionManager()).thenReturn(extensionManager);
        when(flowController.getReloadComponent()).thenReturn(mock(ReloadComponent.class));

        final FlowEngine flowEngine = new FlowEngine(2, "Scheduling Agent Unit Test", true);
        final StandardProcessScheduler realScheduler = new StandardProcessScheduler(flowEngine, extensionManager,
                flowController, () -> serviceProvider, mock(ReloadComponent.class), stateMgrProvider, nifiProperties, new StandardLifecycleStateManager());

        final RepositoryContextFactory contextFactory = mock(RepositoryContextFactory.class);
        final SchedulingAgent schedulingAgent = virtualThreads
                ? new VirtualThreadSchedulingAgent(flowController, contextFactory, nifiProperties, 10)
                : new TimerDrivenSchedulingAgent(flowController, flowEngine, contextFactory, nifiProperties);
        realScheduler.setSchedulingAgent(SchedulingStrategy.TIMER_DRIVEN, schedulingAgent);

        final TestReportingTask task = new TestReportingTask();
        task.failOnScheduled.set(false);
        final ReportingInitializationContext config = new StandardReportingInitializationContext(UUID.randomUUID().toString(), "SchedulingAgentTest", SchedulingStrategy.TIMER_DRIVEN,
                "10 millis", mock(ComponentLog.class), null, KerberosConfig.NOT_CONFIGURED, null);

        task.initialize(config);
        final LoggableComponent<ReportingTask> loggableTask = new LoggableComponent<>(task, systemBundle.getBundleDetails().getCoordinate(), mock(TerminationAwareLogger.class));
        final ReportingTaskNode taskNode = new StandardReportingTaskNode(loggableTask, UUID.randomUUID().toString(), flowController, realScheduler,
                new StandardValidationContextFactory(null), mock(ReloadComponent.class), extensionManager, new SynchronousValidationTrigger());
        taskNode.setSchedulingPeriod("10 millis");
        taskNode.performValidation();

        realScheduler.schedule(taskNode);

        try {
            assertTrue(task.triggered.await(5, TimeUnit.SECONDS));
        } finally {
            realScheduler.unschedule(taskNode);
            realScheduler.shutdown();
        }
    }

    @Test
    @Timeout(60)
    public void testDisableControllerServiceWithProcessorTryingToStartUsingIt() throws InterruptedException, ExecutionException {
        final String uuid = UUID.randomUUID().toString();
        final Processor proc = new ServiceReferencingProcessor();
        proc.initialize(new StandardProcessorInitializationContext(uuid, null, null, null, KerberosConfig.NOT_CONFIGURED));

        final ReloadComponent reloadComponent = mock(ReloadComponent.class);
        final VerifiableComponentFactory verifiableComponentFactory = mock(VerifiableComponentFactory.class);

        final ControllerServiceNode service = flowManager.createControllerService(NoStartServiceImpl.class.getName(), "service",
                systemBundle.getBundleDetails().getCoordinate(), null, true, true, null);

        rootGroup.addControllerService(service);

        final LoggableComponent<Processor> loggableComponent = new LoggableComponent<>(proc, systemBundle.getBundleDetails().getCoordinate(), null);
        final ValidationContextFactory validationContextFactory = new StandardValidationContextFactory(serviceProvider);
        final ProcessorNode procNode = new StandardProcessorNode(loggableComponent, uuid, validationContextFactory, scheduler,
            serviceProvider, reloadComponent, verifiableComponentFactory, extensionManager, new SynchronousValidationTrigger());

        rootGroup.addProcessor(procNode);

        Map<String, String> procProps = new HashMap<>();
        procProps.put(ServiceReferencingProcessor.SERVICE_DESC.getName(), service.getIdentifier());
        procNode.setProperties(procProps);

        service.performValidation();
        scheduler.enableControllerService(service);

        procNode.performValidation();
        scheduler.startProcessor(procNode, true);

        Thread.sleep(25L);

        scheduler.stopProcessor(procNode, ProcessorStopLifecycleMethods.TRIGGER_ALL);
        assertTrue(service.isActive());
        assertSame(ControllerServiceState.ENABLING, service.getState());
        scheduler.disableControllerService(service).get();
        assertFalse(service.isActive());
        assertSame(ControllerServiceState.DISABLED, service.getState());
    }

    public class TestReportingTask extends AbstractReportingTask {

        private final AtomicBoolean failOnScheduled = new AtomicBoolean(true);
        private final AtomicInteger onScheduleAttempts = new AtomicInteger(0);
        private final AtomicInteger triggerCount = new AtomicInteger(0);
        private final CountDownLatch triggered = new CountDownLatch(1);

        @OnScheduled
        public void onScheduled() {
            onScheduleAttempts.incrementAndGet();

            if (failOnScheduled.get()) {
                throw new IllegalStateException("Intentional Exception for testing purposes");
            }
        }

        @Override
        public void onTrigger(final ReportingContext context) {
            triggerCount.getAndIncrement();
            triggered.countDown();
        }
    }

    public static class ServiceReferencingProcessor extends AbstractProcessor {

        static final PropertyDescriptor SERVICE_DESC = new PropertyDescriptor.Builder()
                .name("service")
                .identifiesControllerService(NoStartService.class)
                .required(true)
                .build();

        @Override
        protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
            final List<PropertyDescriptor> properties = new ArrayList<>();
            properties.add(SERVICE_DESC);
            return properties;
        }

        @Override
        public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        }
    }

    /**
     * Validates the atomic nature of ControllerServiceNode.enable() method
     * which must only trigger @OnEnabled once, regardless of how many threads
     * may have a reference to the underlying ProcessScheduler and
     * ControllerServiceNode.
     */
    @Test
    public void validateServiceEnablementLogicHappensOnlyOnce() {
        final StandardProcessScheduler scheduler = createScheduler();

        final ControllerServiceNode serviceNode = flowManager.createControllerService(SimpleTestService.class.getName(),
                "1", systemBundle.getBundleDetails().getCoordinate(), null, false, true, null);

        serviceNode.performValidation();

        assertFalse(serviceNode.isActive());
        final SimpleTestService ts = (SimpleTestService) serviceNode.getControllerServiceImplementation();
        final AtomicBoolean asyncFailed = new AtomicBoolean();

        try (final ExecutorService executor = Executors.newCachedThreadPool()) {
            for (int i = 0; i < 1000; i++) {
                executor.execute(() -> {
                    try {
                        scheduler.enableControllerService(serviceNode).get();
                        assertTrue(serviceNode.isActive());
                    } catch (final Exception e) {
                        asyncFailed.set(true);
                    }
                });
            }
        }

        assertFalse(asyncFailed.get());
        assertEquals(1, ts.enableInvocationCount());
    }

    /**
     * Validates the atomic nature of ControllerServiceNode.disable(..) method
     * which must never trigger @OnDisabled, regardless of how many threads may
     * have a reference to the underlying ProcessScheduler and
     * ControllerServiceNode.
     */
    @Test
    public void validateDisabledServiceCantBeDisabled() throws Exception {
        final StandardProcessScheduler scheduler = createScheduler();

        final ControllerServiceNode serviceNode = flowManager.createControllerService(SimpleTestService.class.getName(),
                "1", systemBundle.getBundleDetails().getCoordinate(), null, false, true, null);
        final SimpleTestService ts = (SimpleTestService) serviceNode.getControllerServiceImplementation();
        final ExecutorService executor = Executors.newCachedThreadPool();

        final AtomicBoolean asyncFailed = new AtomicBoolean();
        for (int i = 0; i < 1000; i++) {
            executor.execute(() -> {
                try {
                    scheduler.disableControllerService(serviceNode);
                    assertFalse(serviceNode.isActive());
                } catch (final Exception e) {
                    asyncFailed.set(true);
                }
            });
        }

        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);
        assertFalse(asyncFailed.get());
        assertEquals(0, ts.disableInvocationCount());
    }

    /**
     * Validates the atomic nature of ControllerServiceNode.disable() method
     * which must only trigger @OnDisabled once, regardless of how many threads
     * may have a reference to the underlying ProcessScheduler and
     * ControllerServiceNode.
     */
    @Test
    public void validateEnabledServiceCanOnlyBeDisabledOnce() throws Exception {
        final StandardProcessScheduler scheduler = createScheduler();
        final ControllerServiceNode serviceNode = flowManager.createControllerService(SimpleTestService.class.getName(),
                "1", systemBundle.getBundleDetails().getCoordinate(), null, false, true, null);

        assertSame(ValidationStatus.VALID, serviceNode.performValidation());

        final SimpleTestService ts = (SimpleTestService) serviceNode.getControllerServiceImplementation();
        scheduler.enableControllerService(serviceNode).get();
        assertTrue(serviceNode.isActive());
        final ExecutorService executor = Executors.newCachedThreadPool();

        final AtomicBoolean asyncFailed = new AtomicBoolean();
        for (int i = 0; i < 1000; i++) {
            executor.execute(() -> {
                try {
                    scheduler.disableControllerService(serviceNode);
                    assertFalse(serviceNode.isActive());
                } catch (final Exception e) {
                    asyncFailed.set(true);
                }
            });
        }
        // need to sleep a while since we are emulating async invocations on
        // method that is also internally async
        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS); // change to seconds.
        assertFalse(asyncFailed.get());
        assertEquals(1, ts.disableInvocationCount());
    }

    @Test
    public void validateDisablingOfTheFailedService() {
        final StandardProcessScheduler scheduler = createScheduler();

        final ControllerServiceNode serviceNode = flowManager.createControllerService(FailingService.class.getName(),
                "1", systemBundle.getBundleDetails().getCoordinate(), null, false, true, null);
        serviceNode.performValidation();

        final Future<?> future = scheduler.enableControllerService(serviceNode);
        try {
            future.get();
        } catch (final Exception ignored) {
            // Expected behavior because the FailingService throws Exception when attempting to enable
        }

        scheduler.shutdown();

        /*
         * Because it was never disabled it will remain active since its
         * enabling is being retried. This may actually be a bug in the
         * scheduler since it probably has to shut down all components (disable
         * services, shut down processors etc) before shutting down itself
         */
        assertTrue(serviceNode.isActive());
        assertSame(ControllerServiceState.ENABLING, serviceNode.getState());
    }

    /**
     * Validates that a service blocking indefinitely in @OnEnabled can be interrupted and disabled.
     */
    @Test
    public void validateNeverEnablingServiceCanStillBeDisabled() throws Exception {
        final StandardProcessScheduler scheduler = createScheduler();

        final ControllerServiceNode serviceNode = flowManager.createControllerService(LongEnablingService.class.getName(),
                "1", systemBundle.getBundleDetails().getCoordinate(), null, false, true, null);

        final LongEnablingService service = (LongEnablingService) serviceNode.getControllerServiceImplementation();
        service.setLimit(Long.MAX_VALUE);

        serviceNode.performValidation();
        scheduler.enableControllerService(serviceNode);

        assertTrue(serviceNode.isActive());
        final long maxTime = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (service.enableInvocationCount() != 1 && System.nanoTime() <= maxTime) {
            Thread.sleep(1L);
        }
        assertEquals(1, service.enableInvocationCount());

        final CompletableFuture<Void> disableFuture = scheduler.disableControllerService(serviceNode);
        disableFuture.get(5, TimeUnit.SECONDS);
        assertFalse(serviceNode.isActive());
        assertEquals(1, service.disableInvocationCount());
        assertEquals(ControllerServiceState.DISABLED, serviceNode.getState());
    }

    @Test
    @Timeout(10)
    public void testRepeatedDisableWhileEnablingCompletesFutures() throws Exception {
        final StandardProcessScheduler scheduler = createScheduler();
        final ControllerServiceNode serviceNode = flowManager.createControllerService(LongEnablingService.class.getName(),
                "1", systemBundle.getBundleDetails().getCoordinate(), null, false, true, null);
        final LongEnablingService service = (LongEnablingService) serviceNode.getControllerServiceImplementation();
        service.setLimit(TimeUnit.SECONDS.toMillis(1));

        serviceNode.performValidation();
        final CompletableFuture<Void> enableFuture = scheduler.enableControllerService(serviceNode);

        final long enableInvocationDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (service.enableInvocationCount() == 0 && System.nanoTime() < enableInvocationDeadline) {
            Thread.sleep(1L);
        }

        assertEquals(1, service.enableInvocationCount());
        assertEquals(ControllerServiceState.ENABLING, serviceNode.getState());

        final CompletableFuture<Void> firstDisableFuture = scheduler.disableControllerService(serviceNode);
        final CompletableFuture<Void> secondDisableFuture = scheduler.disableControllerService(serviceNode);

        final ExecutionException enableFailure = assertThrows(ExecutionException.class, () -> enableFuture.get(5, TimeUnit.SECONDS));
        assertInstanceOf(CancellationException.class, enableFailure.getCause());
        firstDisableFuture.get(5, TimeUnit.SECONDS);
        secondDisableFuture.get(5, TimeUnit.SECONDS);
        assertEquals(ControllerServiceState.DISABLED, serviceNode.getState());
    }

    @Test
    @Timeout(10)
    public void testEnableControllerServiceWithConfigurationContext() throws Exception {
        final ControllerServiceNode serviceNode = flowManager.createControllerService(PropertyTrackingService.class.getName(),
            "property-tracking-service", systemBundle.getBundleDetails().getCoordinate(), null, false, true, null);

        rootGroup.addControllerService(serviceNode);
        serviceNode.setProperties(Map.of(PropertyTrackingService.TRACKING_PROPERTY.getName(), "original-value"));
        serviceNode.performValidation();

        final ConfigurationContext overrideContext = new StandardConfigurationContext(
            serviceNode, Map.of(PropertyTrackingService.TRACKING_PROPERTY.getName(), "overridden-value"), null,
            rootGroup.getParameterContext(), serviceProvider, null);

        final CompletableFuture<Void> future = scheduler.enableControllerService(serviceNode, overrideContext);
        future.get(5, TimeUnit.SECONDS);

        final PropertyTrackingService service = (PropertyTrackingService) serviceNode.getControllerServiceImplementation();
        assertEquals(1, service.enableInvocationCount());
        assertEquals("overridden-value", service.getEnabledPropertyValue());
        assertEquals(ControllerServiceState.ENABLED, serviceNode.getState());
    }

    @Test
    @Timeout(10)
    public void testEnableControllerServiceWithConfigurationContextUsesOverriddenProperties() throws ExecutionException, InterruptedException, TimeoutException {
        final ControllerServiceNode serviceNode = flowManager.createControllerService(PropertyTrackingService.class.getName(),
            "property-tracking-service-2", systemBundle.getBundleDetails().getCoordinate(), null, false, true, null);

        rootGroup.addControllerService(serviceNode);
        serviceNode.performValidation();

        final ConfigurationContext validOverrideContext = new StandardConfigurationContext(
            serviceNode, Map.of(PropertyTrackingService.TRACKING_PROPERTY.getName(), "override-value"), null,
            rootGroup.getParameterContext(), serviceProvider, null);

        final CompletableFuture<Void> future = scheduler.enableControllerService(serviceNode, validOverrideContext);
        future.get(5, TimeUnit.SECONDS);

        final PropertyTrackingService service = (PropertyTrackingService) serviceNode.getControllerServiceImplementation();
        assertEquals(1, service.enableInvocationCount());
        assertEquals("override-value", service.getEnabledPropertyValue());
        assertEquals(ControllerServiceState.ENABLED, serviceNode.getState());
    }

    @Test
    public void testProcessorStopWaitsForSchedulingAgentUnschedule() throws Exception {
        final CountDownLatch schedulingStarted = new CountDownLatch(1);
        final Semaphore schedulingRelease = new Semaphore(0);
        final CountDownLatch unschedulingStarted = new CountDownLatch(1);
        final Semaphore unschedulingRelease = new Semaphore(0);
        final SchedulingAgent schedulingAgent = mock(SchedulingAgent.class);

        doAnswer(invocation -> scheduleAgent(true, invocation.getArgument(1), schedulingStarted, schedulingRelease)).when(schedulingAgent)
            .schedule(any(Connectable.class), any(LifecycleState.class));
        doAnswer(invocation -> scheduleAgent(false, invocation.getArgument(1), unschedulingStarted, unschedulingRelease)).when(schedulingAgent)
            .unschedule(any(Connectable.class), any(LifecycleState.class));
        scheduler.setSchedulingAgent(SchedulingStrategy.TIMER_DRIVEN, schedulingAgent);

        final ProcessorNode processorNode = createValidatedProcessorNode();

        // Hold the startup task inside SchedulingAgent.schedule() after the Processor transitions to RUNNING.
        scheduler.startProcessor(processorNode, true);
        assertTrue(schedulingStarted.await(5, TimeUnit.SECONDS));

        // Start the stop sequence while the startup task is still returning from the scheduling callback.
        final CompletableFuture<Void> stopFuture = scheduler.stopProcessor(processorNode, ProcessorStopLifecycleMethods.TRIGGER_ALL);

        try {
            // Allow startup to return, then hold the stop task inside SchedulingAgent.unschedule().
            schedulingRelease.release();
            assertTrue(unschedulingStarted.await(5, TimeUnit.SECONDS));

            // The Processor cannot report that it is stopped while unscheduling is still running.
            assertFalse(stopFuture.isDone());
        } finally {
            schedulingRelease.release();
            unschedulingRelease.release();
        }

        // Releasing the unschedule callback allows the normal stop sequence to finish.
        stopFuture.get(5, TimeUnit.SECONDS);
        assertEquals(ScheduledState.STOPPED, processorNode.getPhysicalScheduledState());
    }

    @Test
    @Timeout(30)
    public void testRepeatedStartWhileRunningCompletesFuture() throws Exception {
        final HoldingOnScheduledProcessor processor = new HoldingOnScheduledProcessor();
        final ProcessorNode processorNode = createValidatedProcessorNode(processor);

        final CompletableFuture<Void> firstStart = scheduler.startProcessor(processorNode, true);
        assertTrue(processor.started.await(5, TimeUnit.SECONDS));
        assertEquals(ScheduledState.STARTING, processorNode.getPhysicalScheduledState());
        assertFalse(firstStart.isDone());

        // A second start joins the attempt that is still in @OnScheduled and stays incomplete until that attempt is running.
        final CompletableFuture<Void> secondStart = scheduler.startProcessor(processorNode, true);
        assertFalse(secondStart.isDone());

        processor.release.countDown();
        firstStart.get(5, TimeUnit.SECONDS);
        secondStart.get(5, TimeUnit.SECONDS);
        assertEquals(ScheduledState.RUNNING, processorNode.getPhysicalScheduledState());

        // A start request for a Processor that is already running is already complete.
        assertTrue(scheduler.startProcessor(processorNode, true).isDone());
        scheduler.startProcessor(processorNode, false).get(5, TimeUnit.SECONDS);
        assertEquals(ScheduledState.RUNNING, processorNode.getPhysicalScheduledState());
    }

    @Test
    @Timeout(30)
    public void testStartWhileStoppingCompletesFuture() throws Exception {
        final CountDownLatch unschedulingStarted = new CountDownLatch(1);
        final Semaphore unschedulingRelease = new Semaphore(0);
        useUnscheduleHoldingAgent(unschedulingStarted, unschedulingRelease);

        final ProcessorNode processorNode = createValidatedProcessorNode();
        scheduler.startProcessor(processorNode, true).get(5, TimeUnit.SECONDS);
        final AtomicBoolean lockHeldDuringRestart = useRestartingProcessGroup(processorNode);

        // Hold the stop task inside SchedulingAgent.unschedule() so that the Processor remains in the STOPPING state.
        final CompletableFuture<Void> stopFuture = scheduler.stopProcessor(processorNode, ProcessorStopLifecycleMethods.TRIGGER_ALL);

        try {
            assertTrue(unschedulingStarted.await(5, TimeUnit.SECONDS));
            assertEquals(ScheduledState.STOPPING, processorNode.getPhysicalScheduledState());

            // A start that will restart the Processor stays incomplete until the stop finishes and the restart is running.
            final CompletableFuture<Void> startFuture = scheduler.startProcessor(processorNode, false);
            assertFalse(startFuture.isDone());

            // A start that does not tolerate stopping is rejected.
            final ExecutionException rejected = assertThrows(ExecutionException.class, () -> scheduler.startProcessor(processorNode, true).get(5, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, rejected.getCause());

            unschedulingRelease.release();
            stopFuture.get(5, TimeUnit.SECONDS);
            startFuture.get(5, TimeUnit.SECONDS);
            assertEquals(ScheduledState.RUNNING, processorNode.getPhysicalScheduledState());
            assertFalse(lockHeldDuringRestart.get());
        } finally {
            unschedulingRelease.release();
        }
    }

    @Test
    @Timeout(30)
    public void testStartWhileStoppingThenTerminatedCancelsStart() throws Exception {
        final CountDownLatch unschedulingStarted = new CountDownLatch(1);
        final Semaphore unschedulingRelease = new Semaphore(0);
        final SchedulingAgent schedulingAgent = useUnscheduleHoldingAgent(unschedulingStarted, unschedulingRelease);

        final ProcessorNode processorNode = createValidatedProcessorNode();
        scheduler.startProcessor(processorNode, true).get(5, TimeUnit.SECONDS);
        useRestartingProcessGroup(processorNode);

        final CompletableFuture<Void> stopFuture = scheduler.stopProcessor(processorNode, ProcessorStopLifecycleMethods.TRIGGER_ALL);

        try {
            assertTrue(unschedulingStarted.await(5, TimeUnit.SECONDS));
            assertEquals(ScheduledState.STOPPING, processorNode.getPhysicalScheduledState());

            final CompletableFuture<Void> startWhileStopping = scheduler.startProcessor(processorNode, false);
            assertFalse(startWhileStopping.isDone());
            assertEquals(ScheduledState.RUNNING, processorNode.getDesiredState());

            // Terminate while the stop task is still held, so the stop task finishes after the Processor was terminated.
            scheduler.terminateProcessor(processorNode);

            assertThrows(CancellationException.class, () -> startWhileStopping.getNow(null));
            stopFuture.get(5, TimeUnit.SECONDS);
            assertEquals(ScheduledState.STOPPED, processorNode.getPhysicalScheduledState());
            assertEquals(ScheduledState.STOPPED, processorNode.getDesiredState());
        } finally {
            unschedulingRelease.release();
        }

        // The stop task completes after the release. It must not restart the Processor.
        verify(schedulingAgent, Mockito.after(500).times(1)).schedule(any(Connectable.class), any(LifecycleState.class));
        assertEquals(ScheduledState.STOPPED, processorNode.getPhysicalScheduledState());
    }

    /**
     * Uses a Scheduling Agent whose {@code unschedule} blocks until released, so that a stop remains in the STOPPING state.
     *
     * @return the Scheduling Agent
     */
    private SchedulingAgent useUnscheduleHoldingAgent(final CountDownLatch unschedulingStarted, final Semaphore unschedulingRelease) {
        final SchedulingAgent schedulingAgent = mock(SchedulingAgent.class);
        doAnswer(invocation -> {
            final LifecycleState lifecycleState = invocation.getArgument(1);
            lifecycleState.setScheduled(true);
            return null;
        }).when(schedulingAgent).schedule(any(Connectable.class), any(LifecycleState.class));
        doAnswer(invocation -> scheduleAgent(false, invocation.getArgument(1), unschedulingStarted, unschedulingRelease)).when(schedulingAgent)
            .unschedule(any(Connectable.class), any(LifecycleState.class));
        scheduler.setSchedulingAgent(SchedulingStrategy.TIMER_DRIVEN, schedulingAgent);
        return schedulingAgent;
    }

    @Test
    @Timeout(30)
    public void testStartWhileStartingThenStoppedRestarts() throws Exception {
        final HoldingOnScheduledProcessor processor = new HoldingOnScheduledProcessor();
        final ProcessorNode processorNode = createValidatedProcessorNode(processor);
        final AtomicBoolean lockHeldDuringRestart = useRestartingProcessGroup(processorNode);

        final CompletableFuture<Void> startFuture = scheduler.startProcessor(processorNode, true);
        assertTrue(processor.started.await(5, TimeUnit.SECONDS));
        assertEquals(ScheduledState.STARTING, processorNode.getPhysicalScheduledState());

        final CompletableFuture<Void> stopFuture = scheduler.stopProcessor(processorNode, ProcessorStopLifecycleMethods.TRIGGER_ALL);
        assertEquals(ScheduledState.STOPPING, processorNode.getPhysicalScheduledState());
        assertThrows(CancellationException.class, () -> startFuture.getNow(null));

        // A start that tolerates stopping asks for the Processor to run once the stop that interrupted @OnScheduled has finished.
        final CompletableFuture<Void> startWhileStopping = scheduler.startProcessor(processorNode, false);
        assertFalse(startWhileStopping.isDone());
        assertEquals(ScheduledState.RUNNING, processorNode.getDesiredState());

        // The startup task returns from @OnScheduled, finds the Processor stopping, and completes the stop itself.
        processor.release.countDown();
        stopFuture.get(5, TimeUnit.SECONDS);

        startWhileStopping.get(5, TimeUnit.SECONDS);
        assertEquals(ScheduledState.RUNNING, processorNode.getPhysicalScheduledState());
        assertEquals(ScheduledState.RUNNING, processorNode.getDesiredState());
        assertFalse(lockHeldDuringRestart.get());
    }

    @Test
    public void testFunnelCanStartAfterSchedulingFailure() {
        final SchedulingAgent schedulingAgent = mock(SchedulingAgent.class);
        final IllegalStateException schedulingFailure = new IllegalStateException("Scheduling failed");
        doThrow(schedulingFailure).doNothing().when(schedulingAgent).schedule(any(Connectable.class), any(LifecycleState.class));
        scheduler.setSchedulingAgent(SchedulingStrategy.TIMER_DRIVEN, schedulingAgent);

        final Funnel funnel = mock(Funnel.class);
        when(funnel.getIdentifier()).thenReturn("funnel");
        when(funnel.getProcessGroup()).thenReturn(rootGroup);
        when(funnel.getScheduledState()).thenReturn(ScheduledState.STOPPED);
        when(funnel.getSchedulingStrategy()).thenReturn(SchedulingStrategy.TIMER_DRIVEN);

        assertSame(schedulingFailure, assertThrows(IllegalStateException.class, () -> scheduler.startFunnel(funnel)));
        scheduler.startFunnel(funnel);
        scheduler.startFunnel(funnel);

        verify(schedulingAgent, times(2)).schedule(any(Connectable.class), any(LifecycleState.class));
    }

    private Void scheduleAgent(final boolean scheduled, final LifecycleState lifecycleState,
            final CountDownLatch callbackStarted, final Semaphore callbackRelease) {
        lifecycleState.setScheduled(scheduled);
        callbackStarted.countDown();
        callbackRelease.acquireUninterruptibly();
        return null;
    }

    // Test that if processor throws Exception in @OnScheduled, it keeps getting scheduled
    @Test
    @Timeout(10)
    public void testProcessorThrowsExceptionOnScheduledRetry() throws InterruptedException {
        final FailOnScheduledProcessor proc = new FailOnScheduledProcessor();
        proc.setDesiredFailureCount(3);

        proc.initialize(new StandardProcessorInitializationContext(UUID.randomUUID().toString(), null, null, null, KerberosConfig.NOT_CONFIGURED));
        final ReloadComponent reloadComponent = mock(ReloadComponent.class);
        final VerifiableComponentFactory verifiableComponentFactory = mock(VerifiableComponentFactory.class);
        final LoggableComponent<Processor> loggableComponent = new LoggableComponent<>(proc, systemBundle.getBundleDetails().getCoordinate(), null);

        final ProcessorNode procNode = new StandardProcessorNode(loggableComponent, UUID.randomUUID().toString(),
            new StandardValidationContextFactory(serviceProvider), scheduler, serviceProvider, reloadComponent,
            verifiableComponentFactory, extensionManager, new SynchronousValidationTrigger());

        procNode.performValidation();
        rootGroup.addProcessor(procNode);

        scheduler.startProcessor(procNode, true);
        while (!proc.isSucceeded()) {
            Thread.sleep(5L);
        }

        assertEquals(3, proc.getOnScheduledInvocationCount());
    }

    // Test that if processor times out in the @OnScheduled but responds to interrupt, it keeps getting scheduled
    @Test
    @Timeout(10)
    public void testProcessorTimeOutRespondsToInterrupt() throws InterruptedException {
        final FailOnScheduledProcessor proc = new FailOnScheduledProcessor();
        proc.setDesiredFailureCount(0);
        proc.setOnScheduledSleepDuration(20, TimeUnit.MINUTES, true, 1);

        proc.initialize(new StandardProcessorInitializationContext(UUID.randomUUID().toString(), null, null, null, KerberosConfig.NOT_CONFIGURED));
        final ReloadComponent reloadComponent = mock(ReloadComponent.class);
        final VerifiableComponentFactory verifiableComponentFactory = mock(VerifiableComponentFactory.class);
        final LoggableComponent<Processor> loggableComponent = new LoggableComponent<>(proc, systemBundle.getBundleDetails().getCoordinate(), null);

        final ProcessorNode procNode = new StandardProcessorNode(loggableComponent, UUID.randomUUID().toString(),
            new StandardValidationContextFactory(serviceProvider),
            scheduler, serviceProvider, reloadComponent, verifiableComponentFactory, extensionManager, new SynchronousValidationTrigger());

        rootGroup.addProcessor(procNode);

        procNode.performValidation();
        scheduler.startProcessor(procNode, true);
        while (!proc.isSucceeded()) {
            Thread.sleep(5L);
        }

        // The first time that the processor's @OnScheduled method is called, it will sleep for 20 minutes. The scheduler should interrupt
        // that thread and then try again. The second time, the Processor will not sleep because setOnScheduledSleepDuration was called
        // above with iterations = 1
        assertEquals(2, proc.getOnScheduledInvocationCount());
    }

    // Test that if processor times out in the @OnScheduled and does not respond to interrupt, it is not scheduled again
    @Test
    @Timeout(10)
    public void testProcessorTimeOutNoResponseToInterrupt() throws InterruptedException {
        final FailOnScheduledProcessor proc = new FailOnScheduledProcessor();
        proc.setDesiredFailureCount(0);
        proc.setOnScheduledSleepDuration(20, TimeUnit.MINUTES, false, 1);

        proc.initialize(new StandardProcessorInitializationContext(UUID.randomUUID().toString(), null, null, null, KerberosConfig.NOT_CONFIGURED));
        final ReloadComponent reloadComponent = mock(ReloadComponent.class);
        final VerifiableComponentFactory verifiableComponentFactory = mock(VerifiableComponentFactory.class);
        final LoggableComponent<Processor> loggableComponent = new LoggableComponent<>(proc, systemBundle.getBundleDetails().getCoordinate(), null);

        final ProcessorNode procNode = new StandardProcessorNode(loggableComponent, UUID.randomUUID().toString(),
            new StandardValidationContextFactory(serviceProvider), scheduler, serviceProvider, reloadComponent,
            verifiableComponentFactory, extensionManager, new SynchronousValidationTrigger());

        rootGroup.addProcessor(procNode);

        procNode.performValidation();
        scheduler.startProcessor(procNode, true);

        while (proc.getOnScheduledInvocationCount() < 1) {
            Thread.sleep(100L);
        }
        assertEquals(1, proc.getOnScheduledInvocationCount());
        Thread.sleep(100L);
        assertEquals(1, proc.getOnScheduledInvocationCount());

        // Allow test to complete.
        proc.setAllowSleepInterrupt(true);
    }

    public static class FailingService extends AbstractControllerService {

        @OnEnabled
        public void enable(final ConfigurationContext context) {
            throw new RuntimeException("intentional");
        }
    }

    public static class RandomShortDelayEnablingService extends AbstractControllerService {
        private final Random random = new Random();

        @OnEnabled
        public void enable(final ConfigurationContext context) {
            try {
                Thread.sleep(random.nextInt(20));
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public static class SimpleTestService extends AbstractControllerService {
        private final AtomicInteger enableCounter = new AtomicInteger();
        private final AtomicInteger disableCounter = new AtomicInteger();

        @OnEnabled
        public void enable() {
            this.enableCounter.incrementAndGet();
        }

        @OnDisabled
        public void disable() {
            this.disableCounter.incrementAndGet();
        }

        public int enableInvocationCount() {
            return this.enableCounter.get();
        }

        public int disableInvocationCount() {
            return this.disableCounter.get();
        }
    }

    public static class PropertyTrackingService extends AbstractControllerService {
        public static final PropertyDescriptor TRACKING_PROPERTY = new PropertyDescriptor.Builder()
            .name("Tracking Property")
            .description("A property for tracking what value was used during enabling")
            .required(false)
            .defaultValue("default-value")
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

        private volatile String enabledPropertyValue;
        private final AtomicInteger enableCounter = new AtomicInteger();

        @Override
        protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
            return List.of(TRACKING_PROPERTY);
        }

        @OnEnabled
        public void enable(final ConfigurationContext context) {
            this.enabledPropertyValue = context.getProperty(TRACKING_PROPERTY).getValue();
            this.enableCounter.incrementAndGet();
        }

        public String getEnabledPropertyValue() {
            return enabledPropertyValue;
        }

        public int enableInvocationCount() {
            return enableCounter.get();
        }
    }

    private StandardProcessScheduler createScheduler() {
        return new StandardProcessScheduler(new FlowEngine(1, "Unit Test", true), mock(FlowController.class),
            stateMgrProvider, nifiProperties, new StandardLifecycleStateManager());
    }

    /**
     * Verifies that {@link StandardProcessScheduler#terminateProcessor(ProcessorNode)} causes any
     * {@link ActiveProcessSessionFactory} retained on the {@link LifecycleState} to have its active
     * sessions rolled back, even when no Processor thread is currently in flight.
     *
     * Reproduces the scenario in which a Processor that extends {@code AbstractSessionFactoryProcessor}
     * has cleanly returned from {@code onTrigger} but stashed the Session in a member field; the Session
     * remains unacknowledged on its incoming queue and offload of the node hangs unless terminate causes
     * a rollback through the LifecycleState's retained factories.
     */
    @Test
    @Timeout(30)
    public void testTerminateProcessorRollsBackRetainedSessionWhenNoActiveThreads() {
        final TerminationTestHarness harness = createTerminationTestHarness();
        final ProcessorNode procNode = createSimpleProcessorNode(harness);

        final LifecycleState lifecycleState = harness.lifecycleStateManager().getOrRegisterLifecycleState(procNode.getIdentifier(), false, false);

        final ProcessSession retainedSession = mock(ProcessSession.class);
        final ProcessSessionFactory delegateFactory = mock(ProcessSessionFactory.class);
        when(delegateFactory.createSession()).thenReturn(retainedSession);

        final WeakHashMapProcessSessionFactory retainedFactory = new WeakHashMapProcessSessionFactory(delegateFactory);
        lifecycleState.incrementActiveThreadCount(retainedFactory);
        final ProcessSession sessionWrapper = retainedFactory.createSession();
        lifecycleState.decrementActiveThreadCount();

        assertEquals(0, lifecycleState.getActiveThreadCount());
        assertEquals(ScheduledState.STOPPED, procNode.getScheduledState());

        harness.scheduler().terminateProcessor(procNode);

        verify(retainedSession).rollback();
        // Keep the Session wrapper reachable through verification so that the factory's WeakHashMap
        // entry tracking it cannot be cleared by the GC before terminateActiveSessions() iterates it.
        Reference.reachabilityFence(sessionWrapper);
        Reference.reachabilityFence(retainedFactory);

        harness.scheduler().shutdown();
    }

    @Test
    public void testRunPortOnceSchedulesPortOnce() {
        final SchedulingAgent schedulingAgent = mock(SchedulingAgent.class);
        scheduler.setSchedulingAgent(SchedulingStrategy.TIMER_DRIVEN, schedulingAgent);

        final Port port = createMockPort(ScheduledState.STOPPED, true, ExecutionEngine.STANDARD);
        final Callable<Future<Void>> stopCallback = () -> CompletableFuture.completedFuture(null);

        final Future<Void> future = scheduler.runPortOnce(port, stopCallback);

        assertTrue(future.isDone());
        verify(port).onSchedulingRunOnce();
        verify(schedulingAgent).scheduleOnce(eq(port), any(LifecycleState.class), eq(stopCallback));
        assertEquals(ScheduledState.STOPPED, port.getScheduledState());
    }

    @Test
    public void testRunPortOnceRejectsDisabledPort() {
        final SchedulingAgent schedulingAgent = mock(SchedulingAgent.class);
        scheduler.setSchedulingAgent(SchedulingStrategy.TIMER_DRIVEN, schedulingAgent);

        final Port port = createMockPort(ScheduledState.DISABLED, true, ExecutionEngine.STANDARD);

        assertThrows(IllegalStateException.class, () -> scheduler.runPortOnce(port, () -> CompletableFuture.completedFuture(null)));
        verify(port, never()).onSchedulingRunOnce();
        verify(schedulingAgent, never()).scheduleOnce(any(), any(), any());
        assertEquals(ScheduledState.DISABLED, port.getScheduledState());
    }

    @Test
    public void testRunPortOnceRejectsInvalidPort() {
        final SchedulingAgent schedulingAgent = mock(SchedulingAgent.class);
        scheduler.setSchedulingAgent(SchedulingStrategy.TIMER_DRIVEN, schedulingAgent);

        final Port port = createMockPort(ScheduledState.STOPPED, false, ExecutionEngine.STANDARD);

        assertThrows(IllegalStateException.class, () -> scheduler.runPortOnce(port, () -> CompletableFuture.completedFuture(null)));
        verify(schedulingAgent, never()).scheduleOnce(any(), any(), any());
        assertEquals(ScheduledState.STOPPED, port.getScheduledState());
    }

    @Test
    public void testRunPortOnceRejectsStatelessGroup() {
        final SchedulingAgent schedulingAgent = mock(SchedulingAgent.class);
        scheduler.setSchedulingAgent(SchedulingStrategy.TIMER_DRIVEN, schedulingAgent);

        final Port port = createMockPort(ScheduledState.STOPPED, true, ExecutionEngine.STATELESS);

        assertThrows(IllegalStateException.class, () -> scheduler.runPortOnce(port, () -> CompletableFuture.completedFuture(null)));
        verify(schedulingAgent, never()).scheduleOnce(any(), any(), any());
        assertEquals(ScheduledState.STOPPED, port.getScheduledState());
    }

    @Test
    public void testRunPortOnceRestoresStoppedStateWhenSchedulingFails() {
        final SchedulingAgent schedulingAgent = mock(SchedulingAgent.class);
        doThrow(new IllegalStateException("Scheduling failed")).when(schedulingAgent).scheduleOnce(any(), any(), any());
        scheduler.setSchedulingAgent(SchedulingStrategy.TIMER_DRIVEN, schedulingAgent);

        final Port port = createMockPort(ScheduledState.STOPPED, true, ExecutionEngine.STANDARD);

        assertThrows(IllegalStateException.class, () -> scheduler.runPortOnce(port, () -> CompletableFuture.completedFuture(null)));
        verify(port).onSchedulingRunOnce();
        verify(port).shutdown();
        assertEquals(ScheduledState.STOPPED, port.getScheduledState());
    }

    private static Port createMockPort(final ScheduledState scheduledState, final boolean valid, final ExecutionEngine executionEngine) {
        final ProcessGroup processGroup = mock(ProcessGroup.class);
        when(processGroup.resolveExecutionEngine()).thenReturn(executionEngine);

        final Port port = mock(Port.class);
        when(port.getIdentifier()).thenReturn(UUID.randomUUID().toString());
        when(port.getScheduledState()).thenReturn(scheduledState);
        when(port.isValid()).thenReturn(valid);
        when(port.getSchedulingStrategy()).thenReturn(SchedulingStrategy.TIMER_DRIVEN);
        when(port.getProcessGroup()).thenReturn(processGroup);
        return port;
    }

    /**
     * Verifies that the stop background poll loop exits when the lifecycle state is terminated.
     */
    @Test
    @Timeout(30)
    public void testStopBackgroundPollLoopExitsAfterLifecycleStateTerminated() throws Exception {
        final TerminationTestHarness harness = createTerminationTestHarness();
        final ProcessorNode procNode = createSimpleProcessorNode(harness);

        final LifecycleState lifecycleState = harness.lifecycleStateManager().getOrRegisterLifecycleState(procNode.getIdentifier(), false, false);
        lifecycleState.setScheduled(true);
        // Represents an in-flight onTrigger thread that is wedged and will not return on its own.
        lifecycleState.incrementActiveThreadCount(null);

        // The stop sequence requires the Processor to be in RUNNING; reflectively force it there since this
        // test does not run a real scheduling agent.
        forceScheduledState(procNode, ScheduledState.RUNNING);

        harness.scheduler().stopProcessor(procNode, ProcessorStopLifecycleMethods.TRIGGER_ONSTOPPED);

        // Allow the first poll iteration to run and reschedule itself at +100ms.
        Thread.sleep(50L);

        harness.scheduler().terminateProcessor(procNode);

        // Wait long enough for the previously rescheduled poll iteration to fire after termination, then
        // assert that the polling task is not continuing to reschedule itself in the executor queue.
        Thread.sleep(500L);

        final long deadline = System.currentTimeMillis() + 500L;
        while (System.currentTimeMillis() < deadline) {
            final int queueSize = harness.componentLifeCyclePool().getQueue().size();
            assertFalse(queueSize > 0, "Stop polling task continued to reschedule after LifecycleState termination; queue size = " + queueSize);
            Thread.sleep(20L);
        }

        harness.scheduler().shutdown();
    }

    private TerminationTestHarness createTerminationTestHarness() {
        final FlowController flowController = mock(FlowController.class);
        when(flowController.getExtensionManager()).thenReturn(extensionManager);
        when(flowController.getReloadComponent()).thenReturn(mock(ReloadComponent.class));
        when(flowController.getControllerServiceProvider()).thenReturn(serviceProvider);

        final LifecycleStateManager lifecycleStateManager = new StandardLifecycleStateManager();
        final FlowEngine componentLifeCyclePool = new FlowEngine(2, "Termination Test", true);

        final StandardProcessScheduler localScheduler = new StandardProcessScheduler(componentLifeCyclePool, flowController,
            stateMgrProvider, nifiProperties, lifecycleStateManager);
        localScheduler.setSchedulingAgent(SchedulingStrategy.TIMER_DRIVEN, mock(SchedulingAgent.class));

        return new TerminationTestHarness(localScheduler, lifecycleStateManager, componentLifeCyclePool);
    }

    private ProcessorNode createValidatedProcessorNode() {
        return createValidatedProcessorNode(new NoOpProcessor());
    }

    private ProcessorNode createValidatedProcessorNode(final Processor processor) {
        final String identifier = UUID.randomUUID().toString();
        processor.initialize(new StandardProcessorInitializationContext(identifier, null, null, null, KerberosConfig.NOT_CONFIGURED));
        final LoggableComponent<Processor> loggableComponent = new LoggableComponent<>(processor, systemBundle.getBundleDetails().getCoordinate(), mock(TerminationAwareLogger.class));
        final ProcessorNode processorNode = new StandardProcessorNode(loggableComponent, identifier, new StandardValidationContextFactory(serviceProvider), scheduler,
            serviceProvider, mock(ReloadComponent.class), mock(VerifiableComponentFactory.class), extensionManager, new SynchronousValidationTrigger());
        rootGroup.addProcessor(processorNode);
        processorNode.performValidation();
        return processorNode;
    }

    /**
     * Points the Processor at a Process Group that restarts it through the scheduler, because the test Process Group does not restart Processors.
     *
     * @return a flag that is set if a restart is requested while the scheduler or the Processor's monitor is held
     */
    private AtomicBoolean useRestartingProcessGroup(final ProcessorNode processorNode) {
        final AtomicBoolean lockHeldDuringRestart = new AtomicBoolean(false);
        final ProcessGroup restartingGroup = mock(ProcessGroup.class);
        when(restartingGroup.resolveExecutionEngine()).thenReturn(ExecutionEngine.STANDARD);
        when(restartingGroup.startProcessor(any(ProcessorNode.class), anyBoolean())).thenAnswer(invocation -> {
            if (Thread.holdsLock(scheduler) || Thread.holdsLock(processorNode)) {
                lockHeldDuringRestart.set(true);
            }

            return scheduler.startProcessor(invocation.getArgument(0), invocation.getArgument(1));
        });

        processorNode.setProcessGroup(restartingGroup);
        processorNode.performValidation();
        return lockHeldDuringRestart;
    }

    private ProcessorNode createSimpleProcessorNode(final TerminationTestHarness harness) {
        final String uuid = UUID.randomUUID().toString();
        final Processor processor = new NoOpProcessor();
        processor.initialize(new StandardProcessorInitializationContext(uuid, null, null, null, KerberosConfig.NOT_CONFIGURED));

        final TerminationAwareLogger logger = mock(TerminationAwareLogger.class);
        final LoggableComponent<Processor> loggableComponent = new LoggableComponent<>(processor, systemBundle.getBundleDetails().getCoordinate(), logger);
        final ProcessorNode procNode = new StandardProcessorNode(loggableComponent, uuid,
            new StandardValidationContextFactory(serviceProvider), harness.scheduler(), serviceProvider, mock(ReloadComponent.class),
            mock(VerifiableComponentFactory.class), extensionManager, new SynchronousValidationTrigger());
        rootGroup.addProcessor(procNode);
        return procNode;
    }

    private static void forceScheduledState(final ProcessorNode procNode, final ScheduledState targetState) throws Exception {
        final Field scheduledStateField = ProcessorNode.class.getDeclaredField("scheduledState");
        scheduledStateField.setAccessible(true);
        @SuppressWarnings("unchecked")
        final AtomicReference<ScheduledState> scheduledStateRef = (AtomicReference<ScheduledState>) scheduledStateField.get(procNode);
        scheduledStateRef.set(targetState);
    }

    public static class NoOpProcessor extends AbstractProcessor {
        @Override
        public void onTrigger(final ProcessContext context, final ProcessSession session) {
        }
    }

    public static class HoldingOnScheduledProcessor extends AbstractProcessor {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @OnScheduled
        public void onScheduled(final ProcessContext context) {
            started.countDown();
            while (release.getCount() > 0) {
                try {
                    release.await();
                } catch (final InterruptedException ignored) {
                    // A stop interrupts this thread. Keep holding until the test releases the latch.
                }
            }
        }

        @Override
        public void onTrigger(final ProcessContext context, final ProcessSession session) {
        }
    }

    private record TerminationTestHarness(StandardProcessScheduler scheduler, LifecycleStateManager lifecycleStateManager, FlowEngine componentLifeCyclePool) {
    }
}
