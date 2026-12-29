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
package org.apache.nifi.connectable;

import org.apache.nifi.asset.AssetManager;
import org.apache.nifi.components.state.Scope;
import org.apache.nifi.components.state.StateManager;
import org.apache.nifi.components.state.StateManagerProvider;
import org.apache.nifi.components.state.StateMap;
import org.apache.nifi.controller.ClusterTopologyProvider;
import org.apache.nifi.controller.NodeTypeProvider;
import org.apache.nifi.controller.ProcessScheduler;
import org.apache.nifi.controller.ReloadComponent;
import org.apache.nifi.controller.flow.FlowManager;
import org.apache.nifi.controller.queue.FlowFileQueue;
import org.apache.nifi.controller.queue.QueueSize;
import org.apache.nifi.controller.service.ControllerServiceProvider;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.groups.FlowFileConcurrency;
import org.apache.nifi.groups.FlowFileOutboundPolicy;
import org.apache.nifi.groups.ProcessGroup;
import org.apache.nifi.groups.StandardProcessGroup;
import org.apache.nifi.groups.StatelessGroupNodeFactory;
import org.apache.nifi.nar.ExtensionManager;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.security.encryption.PropertyEncryptionProvider;
import org.apache.nifi.util.NiFiProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Regression tests for a lock-order inversion between {@link LocalPort#onTrigger(ProcessContext, ProcessSession)}
 * and <code>StandardProcessGroup.addConnection</code>.
 *
 * <p>
 * <code>addConnection</code> acquires the Process Group's write lock and then the Port's write lock. A Port trigger used to acquire the Port's
 * read lock and then call back into the Process Group (which needs the Process Group's read lock). Those two orders form a cycle, so a
 * Port that was triggering while a Connection was being added could deadlock the flow permanently.
 * </p>
 *
 * <p>
 * These tests use a real {@link StandardProcessGroup} and a real {@link LocalPort}, and force the problematic interleaving deterministically rather than relying on timing.
 * </p>
 */
class LocalPortLockOrderTest {
    private static final long TIMEOUT_SECONDS = 15;

    private ExecutorService executor;
    private StandardProcessGroup processGroup;

    @BeforeEach
    void setup() throws IOException {
        final StateManagerProvider stateManagerProvider = mock(StateManagerProvider.class);
        final StateManager stateManager = mock(StateManager.class);
        final StateMap stateMap = mock(StateMap.class);
        when(stateManagerProvider.getStateManager(anyString())).thenReturn(stateManager);
        when(stateManager.getState(eq(Scope.LOCAL))).thenReturn(stateMap);

        processGroup = new StandardProcessGroup("group-1", mock(ControllerServiceProvider.class), mock(ProcessScheduler.class), mock(PropertyEncryptionProvider.class),
            mock(ExtensionManager.class), stateManagerProvider, mock(FlowManager.class), mock(ReloadComponent.class), mock(NodeTypeProvider.class),
            mock(ClusterTopologyProvider.class), mock(NiFiProperties.class), mock(StatelessGroupNodeFactory.class), mock(AssetManager.class), null);

        // Daemon threads, so that if a regression does reintroduce the deadlock, the stuck threads cannot keep the JVM alive.
        executor = Executors.newCachedThreadPool(runnable -> {
            final Thread thread = new Thread(runnable, "LocalPortLockOrderTest");
            thread.setDaemon(true);
            return thread;
        });
    }

    @AfterEach
    void shutdown() {
        executor.shutdownNow();
    }

    @ParameterizedTest
    @EnumSource(value = FlowFileConcurrency.class, names = {"UNBOUNDED", "SINGLE_BATCH_PER_NODE"})
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void testOutputPortTriggerDoesNotDeadlockWithAddConnection(final FlowFileConcurrency concurrency) throws Exception {
        processGroup.setFlowFileConcurrency(concurrency);
        if (concurrency != FlowFileConcurrency.UNBOUNDED) {
            // Exercises the Data Valve and the "is data queued" checks, which also need the Process Group's lock.
            processGroup.setFlowFileOutboundPolicy(FlowFileOutboundPolicy.BATCH_OUTPUT);
        }

        final TestPort port = createPort(ConnectableType.OUTPUT_PORT);
        assertNoDeadlockBetweenTriggerAndAddConnection(port);
    }

    @ParameterizedTest
    @EnumSource(value = FlowFileConcurrency.class, names = {"UNBOUNDED", "SINGLE_BATCH_PER_NODE"})
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void testInputPortTriggerDoesNotDeadlockWithAddConnection(final FlowFileConcurrency concurrency) throws Exception {
        processGroup.setFlowFileConcurrency(concurrency);

        final TestPort port = createPort(ConnectableType.INPUT_PORT);
        assertNoDeadlockBetweenTriggerAndAddConnection(port);
    }

    /**
     * Forces the problematic interleaving:
     * <ol>
     *     <li>The "web" thread is inside <code>addConnection</code>, holding the Process Group write lock, and does not continue to the Port until...</li>
     *     <li>...the "timer-driven" thread has started triggering the Port and has made its first call into the Process Group.</li>
     * </ol>
     * Before the fix, the trigger thread held the Port read lock at that point and then needed the Process Group read lock, while the web thread
     * needed the Port write lock. After the fix, the trigger thread does not hold the Port lock while it consults the Process Group.
     */
    private void assertNoDeadlockBetweenTriggerAndAddConnection(final TestPort port) throws Exception {
        final CountDownLatch writerHoldsGroupLock = new CountDownLatch(1);
        final Connection connection = createConnection("connection-1", port);
        doAnswer(invocation -> {
            // Invoked by StandardProcessGroup.addConnection while it holds the Process Group write lock, and before it calls Port.addConnection.
            writerHoldsGroupLock.countDown();
            assertTrue(port.triggerReachedGroup.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Port trigger never consulted the Process Group");
            return null;
        }).when(connection).setProcessGroup(any());

        final Future<?> addConnectionFuture = executor.submit(() -> processGroup.addConnection(connection));
        assertTrue(writerHoldsGroupLock.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "addConnection did not start");

        final Future<?> triggerFuture = executor.submit(() -> {
            port.markTriggerThread();
            port.onTrigger(createContext(), createSession(List.of()));
        });

        awaitCompletion(addConnectionFuture, "StandardProcessGroup.addConnection");
        awaitCompletion(triggerFuture, "LocalPort.onTrigger");

        assertEquals(1, processGroup.getConnections().size());
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void testOutputPortTriggeringContinuouslyWhileAddingConnections() throws Exception {
        final TestPort port = createPort(ConnectableType.OUTPUT_PORT);

        final int connectionCount = 200;
        final AtomicBoolean finished = new AtomicBoolean(false);
        final AtomicInteger triggerCount = new AtomicInteger();

        final Future<?> triggerFuture = executor.submit(() -> {
            while (!finished.get()) {
                port.onTrigger(createContext(), createSession(List.of()));
                triggerCount.incrementAndGet();
            }
        });

        final Future<?> addFuture = executor.submit(() -> {
            try {
                for (int i = 0; i < connectionCount; i++) {
                    processGroup.addConnection(createConnection("connection-" + i, port));
                }
            } finally {
                finished.set(true);
            }
        });

        awaitCompletion(addFuture, "adding connections");
        awaitCompletion(triggerFuture, "triggering output port");

        assertEquals(connectionCount, processGroup.getConnections().size());
        assertTrue(triggerCount.get() > 0);
    }

    @Test
    void testOutputPortTransfersFlowFilesWhenUnbounded() {
        final TestPort port = createPort(ConnectableType.OUTPUT_PORT);
        final List<FlowFile> flowFiles = List.of(mock(FlowFile.class), mock(FlowFile.class));
        final ProcessSession session = createSession(flowFiles);

        assertDoesNotThrow(() -> port.onTrigger(createContext(), session));

        verify(session).transfer(flowFiles, Relationship.ANONYMOUS);
        verify(session).commitAsync();
    }

    @Test
    void testInputPortTransfersFlowFilesWhenUnbounded() {
        final TestPort port = createPort(ConnectableType.INPUT_PORT);
        final List<FlowFile> flowFiles = List.of(mock(FlowFile.class));
        final ProcessSession session = createSession(flowFiles);

        assertDoesNotThrow(() -> port.onTrigger(createContext(), session));

        verify(session).transfer(flowFiles, Relationship.ANONYMOUS);
        verify(session).commitAsync();
    }

    @Test
    void testInputPortTransfersBatchWhenSingleBatchPerNode() {
        processGroup.setFlowFileConcurrency(FlowFileConcurrency.SINGLE_BATCH_PER_NODE);
        final TestPort port = createPort(ConnectableType.INPUT_PORT);

        final List<FlowFile> flowFiles = List.of(mock(FlowFile.class), mock(FlowFile.class));
        final ProcessSession session = mock(ProcessSession.class);
        when(session.getQueueSize()).thenReturn(new QueueSize(flowFiles.size(), 0L), new QueueSize(0, 0L));
        when(session.get(anyInt())).thenReturn(flowFiles);

        assertDoesNotThrow(() -> port.onTrigger(createContext(), session));

        verify(session).transfer(flowFiles, Relationship.ANONYMOUS);
    }

    @Test
    void testOutputPortYieldsWithoutTransferringWhenBatchOutputAndDataQueuedForProcessing() {
        processGroup.setFlowFileConcurrency(FlowFileConcurrency.SINGLE_BATCH_PER_NODE);
        processGroup.setFlowFileOutboundPolicy(FlowFileOutboundPolicy.BATCH_OUTPUT);

        // A connection in the group that has data queued and whose destination is not an Output Port means data is still being processed.
        final FlowFileQueue queue = mock(FlowFileQueue.class);
        when(queue.isEmpty()).thenReturn(false);
        final Connectable processor = mock(Connectable.class);
        when(processor.getConnectableType()).thenReturn(ConnectableType.PROCESSOR);
        final Connection queuedConnection = mock(Connection.class);
        when(queuedConnection.getIdentifier()).thenReturn("queued-connection");
        when(queuedConnection.getFlowFileQueue()).thenReturn(queue);
        when(queuedConnection.getDestination()).thenReturn(processor);
        processGroup.inheritConnection(queuedConnection);

        final TestPort port = createPort(ConnectableType.OUTPUT_PORT);
        final ProcessContext context = createContext();
        final ProcessSession session = createSession(List.of(mock(FlowFile.class)));

        port.onTrigger(context, session);

        verify(context).yield();
        verify(session, never()).transfer(any(List.class), any(Relationship.class));
    }

    @Test
    void testPortLocksReleasedAfterTrigger() {
        final TestPort port = createPort(ConnectableType.OUTPUT_PORT);
        final Connection connection = createConnection("connection-1", port);

        port.onTrigger(createContext(), createSession(List.of()));

        // If the Port's read lock had leaked, adding a connection (which needs the write lock) would block forever.
        assertDoesNotThrow(() -> executor.submit(() -> processGroup.addConnection(connection)).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
    }

    private void awaitCompletion(final Future<?> future, final String description) throws Exception {
        try {
            future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (final TimeoutException e) {
            fail("Deadlock detected: " + description + " did not complete within " + TIMEOUT_SECONDS + " seconds");
        }
    }

    private TestPort createPort(final ConnectableType type) {
        final TestPort port = new TestPort(type);
        port.setProcessGroup(processGroup);
        return port;
    }

    private Connection createConnection(final String id, final LocalPort destinationPort) {
        final Connectable source = mock(Connectable.class);
        when(source.getIdentifier()).thenReturn(id + "-source");
        when(source.getConnectableType()).thenReturn(ConnectableType.PROCESSOR);
        when(source.getProcessGroup()).thenReturn(processGroup);

        final Connection connection = mock(Connection.class);
        when(connection.getIdentifier()).thenReturn(id);
        when(connection.getSource()).thenReturn(source);
        when(connection.getDestination()).thenReturn(destinationPort);

        final FlowFileQueue queue = mock(FlowFileQueue.class);
        when(queue.isEmpty()).thenReturn(true);
        when(connection.getFlowFileQueue()).thenReturn(queue);
        return connection;
    }

    private ProcessContext createContext() {
        final ProcessContext context = mock(ProcessContext.class);
        when(context.getAvailableRelationships()).thenReturn(Set.of(Relationship.ANONYMOUS));
        return context;
    }

    private ProcessSession createSession(final List<FlowFile> flowFiles) {
        final ProcessSession session = mock(ProcessSession.class);
        when(session.getQueueSize()).thenReturn(new QueueSize(0, 0L));
        when(session.get(anyInt())).thenReturn(flowFiles).thenReturn(List.of());
        when(session.get()).thenReturn(flowFiles.isEmpty() ? null : flowFiles.getFirst()).thenReturn(null);
        return session;
    }

    /**
     * Real Port that reports the first time that the thread triggering it consults its Process Group. That is the first thing either type of Port
     * does after it is triggered, so before the fix the trigger thread was already holding the Port's read lock at that point.
     */
    private static class TestPort extends LocalPort {
        private final CountDownLatch triggerReachedGroup = new CountDownLatch(1);
        private volatile Thread triggerThread;

        TestPort(final ConnectableType type) {
            super("port-1", "Test Port", type, mock(ProcessScheduler.class), 1, 1000, "10 millis");
        }

        void markTriggerThread() {
            triggerThread = Thread.currentThread();
        }

        @Override
        public ProcessGroup getProcessGroup() {
            if (Thread.currentThread() == triggerThread) {
                triggerReachedGroup.countDown();
            }
            return super.getProcessGroup();
        }
    }
}
