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
package org.apache.nifi.provenance;

import org.apache.nifi.asset.AssetManager;
import org.apache.nifi.components.state.Scope;
import org.apache.nifi.components.state.StateManager;
import org.apache.nifi.components.state.StateManagerProvider;
import org.apache.nifi.components.state.StateMap;
import org.apache.nifi.connectable.Connectable;
import org.apache.nifi.connectable.ConnectableType;
import org.apache.nifi.connectable.Connection;
import org.apache.nifi.connectable.LocalPort;
import org.apache.nifi.connectable.Port;
import org.apache.nifi.controller.ClusterTopologyProvider;
import org.apache.nifi.controller.FlowController;
import org.apache.nifi.controller.NodeTypeProvider;
import org.apache.nifi.controller.ProcessScheduler;
import org.apache.nifi.controller.ProcessorNode;
import org.apache.nifi.controller.ReloadComponent;
import org.apache.nifi.controller.flow.FlowManager;
import org.apache.nifi.controller.flow.StandardFlowManager;
import org.apache.nifi.controller.queue.FlowFileQueue;
import org.apache.nifi.controller.repository.FlowFileEventRepository;
import org.apache.nifi.controller.service.ControllerServiceProvider;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.groups.ProcessGroup;
import org.apache.nifi.groups.StandardProcessGroup;
import org.apache.nifi.groups.StatelessGroupNodeFactory;
import org.apache.nifi.nar.ExtensionManager;
import org.apache.nifi.parameter.ParameterContextManager;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.security.encryption.PropertyEncryptionProvider;
import org.apache.nifi.util.NiFiProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import javax.net.ssl.SSLContext;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The Provenance Repository calls {@link ComponentIdentifierLookup} while it holds its own internal locks, when it rolls over to a new Event File.
 * If the lookup needed a Process Group lock, then a thread that holds a Process Group write lock (for example, while adding a Connection) and is
 * waiting for a Port that is committing a session (and is therefore waiting on the Provenance Repository) could never make progress, and every
 * Processor that needs to commit a session would eventually be stuck behind the Provenance Repository.
 */
class ComponentIdentifierLookupTest {
    private static final long TIMEOUT_SECONDS = 15;

    private StandardFlowManager flowManager;
    private StandardProcessGroup rootGroup;
    private ComponentIdentifierLookup lookup;
    private ExecutorService executor;

    @BeforeEach
    void setup() throws IOException {
        final FlowController flowController = mock(FlowController.class);
        when(flowController.isInitialized()).thenReturn(true);
        flowManager = new StandardFlowManager(mock(NiFiProperties.class), mock(SSLContext.class), flowController,
            mock(FlowFileEventRepository.class), mock(ParameterContextManager.class));
        when(flowController.getFlowManager()).thenReturn(flowManager);

        final StateManagerProvider stateManagerProvider = mock(StateManagerProvider.class);
        final StateManager stateManager = mock(StateManager.class);
        when(stateManagerProvider.getStateManager(anyString())).thenReturn(stateManager);
        when(stateManager.getState(eq(Scope.LOCAL))).thenReturn(mock(StateMap.class));

        rootGroup = new StandardProcessGroup("root-group", mock(ControllerServiceProvider.class), mock(ProcessScheduler.class), mock(PropertyEncryptionProvider.class),
            mock(ExtensionManager.class), stateManagerProvider, flowManager, mock(ReloadComponent.class), mock(NodeTypeProvider.class),
            mock(ClusterTopologyProvider.class), mock(NiFiProperties.class), mock(StatelessGroupNodeFactory.class), mock(AssetManager.class), null);
        flowManager.setRootGroup(rootGroup);

        lookup = new ComponentIdentifierLookup(flowController);

        // Daemon threads, so that if a regression does reintroduce the deadlock, the stuck thread cannot keep the JVM alive.
        executor = Executors.newCachedThreadPool(runnable -> {
            final Thread thread = new Thread(runnable, "ComponentIdentifierLookupTest");
            thread.setDaemon(true);
            return thread;
        });
    }

    @AfterEach
    void shutdown() {
        executor.shutdownNow();
    }

    @Test
    void testComponentIdentifiersIncludeAllRegisteredProcessorsAndPorts() {
        flowManager.onProcessorAdded(processor("processor-1"));
        flowManager.onProcessorAdded(processor("processor-2"));
        flowManager.onInputPortAdded(port("input-port-1"));
        flowManager.onOutputPortAdded(port("output-port-1"));

        final List<String> identifiers = lookup.getComponentIdentifiers();

        assertEquals(4, identifiers.size());
        assertTrue(identifiers.containsAll(List.of("processor-1", "processor-2", "input-port-1", "output-port-1")));
    }

    @Test
    void testComponentIdentifiersDoNotIncludeRemovedPorts() {
        final Port inputPort = port("input-port-1");
        final Port outputPort = port("output-port-1");
        flowManager.onInputPortAdded(inputPort);
        flowManager.onOutputPortAdded(outputPort);
        assertEquals(2, lookup.getComponentIdentifiers().size());

        flowManager.onInputPortRemoved(inputPort);
        flowManager.onOutputPortRemoved(outputPort);

        assertTrue(lookup.getComponentIdentifiers().isEmpty());
    }

    @Test
    void testQueueIdentifiersIncludeRegisteredConnections() {
        final Connection connection = mock(Connection.class);
        when(connection.getIdentifier()).thenReturn("connection-1");
        when(connection.getFlowFileQueue()).thenReturn(mock(FlowFileQueue.class));
        flowManager.onConnectionAdded(connection);

        assertEquals(List.of("connection-1"), lookup.getQueueIdentifiers());
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void testComponentIdentifiersDoNotWaitForProcessGroupWriteLock() throws Exception {
        flowManager.onProcessorAdded(processor("processor-1"));
        flowManager.onInputPortAdded(port("input-port-1"));
        flowManager.onOutputPortAdded(port("output-port-1"));

        final CountDownLatch writerHoldsGroupLock = new CountDownLatch(1);
        final CountDownLatch releaseWriter = new CountDownLatch(1);

        final Connectable source = mock(Connectable.class);
        when(source.getProcessGroup()).thenReturn(rootGroup);
        final Connectable destination = mock(Connectable.class);
        when(destination.getProcessGroup()).thenReturn(rootGroup);

        final Connection connection = mock(Connection.class);
        when(connection.getIdentifier()).thenReturn("connection-1");
        when(connection.getSource()).thenReturn(source);
        when(connection.getDestination()).thenReturn(destination);
        when(connection.getFlowFileQueue()).thenReturn(mock(FlowFileQueue.class));
        doAnswer(invocation -> {
            // Invoked by addConnection while it holds the Process Group write lock
            writerHoldsGroupLock.countDown();
            releaseWriter.await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            return null;
        }).when(connection).setProcessGroup(any());

        final Future<?> writer = executor.submit(() -> rootGroup.addConnection(connection));
        try {
            assertTrue(writerHoldsGroupLock.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "addConnection did not start");

            final Future<List<String>> componentIds = executor.submit(lookup::getComponentIdentifiers);
            final Future<List<String>> queueIds = executor.submit(lookup::getQueueIdentifiers);
            try {
                assertEquals(3, componentIds.get(5, TimeUnit.SECONDS).size());
                assertEquals(0, queueIds.get(5, TimeUnit.SECONDS).size());
            } catch (final TimeoutException e) {
                fail("Identifier lookup waited for the Process Group lock, which can deadlock the Provenance Repository.\n" + describeBlockedThreads());
            }
        } finally {
            releaseWriter.countDown();
        }

        writer.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * Reproduces the complete lock cycle that stopped all ingestion on a runtime, using real framework classes:
     * <ol>
     *     <li><b>Rollover thread</b>: a stand-in for <code>WriteAheadStorePartition.tryRollover</code>. It holds the partition's lock and, while writing the new
     *         Event File's header, calls {@link ComponentIdentifierLookup}.</li>
     *     <li><b>Output Port thread</b>: holds the Port's read lock while it transfers FlowFiles and commits the session. Committing needs the partition's lock, which the
     *         rollover thread holds, so it waits.</li>
     *     <li><b>Web thread</b>: <code>StandardProcessGroup.addConnection</code> holds the Process Group's write lock and then needs the Port's write lock, which the
     *         Output Port thread holds, so it waits.</li>
     * </ol>
     * If the lookup needs the Process Group's lock (held by the web thread), the three threads form a cycle and none of them can ever finish.
     * The rollover thread is held at the point just before the lookup until the web thread owns the Process Group lock, so that the interleaving is deterministic.
     */
    @Test
    @Timeout(value = 90, unit = TimeUnit.SECONDS)
    void testNoDeadlockBetweenAddConnectionPortCommitAndProvenanceRollover() throws Exception {
        final ReentrantLock partitionLock = new ReentrantLock();
        final CountDownLatch rolloverHoldsPartitionLock = new CountDownLatch(1);
        final CountDownLatch outputPortIsCommitting = new CountDownLatch(1);
        final CountDownLatch webThreadHoldsGroupLock = new CountDownLatch(1);

        // Stand-in for WriteAheadStorePartition.tryRollover: the partition lock is held while the new Event File header is written, which calls the lookup.
        final Runnable rolloverWhileHoldingPartitionLock = () -> {
            partitionLock.lock();
            try {
                lookup.getComponentIdentifiers();
                lookup.getQueueIdentifiers();
            } finally {
                partitionLock.unlock();
            }
        };

        final LocalPort port = new LocalPort("port-1", "Test Port", ConnectableType.OUTPUT_PORT, mock(ProcessScheduler.class), 1, 1000, "10 millis");
        port.setProcessGroup(rootGroup);

        final ProcessContext context = mock(ProcessContext.class);
        when(context.getAvailableRelationships()).thenReturn(Set.of(Relationship.ANONYMOUS));
        final ProcessSession session = mock(ProcessSession.class);
        when(session.get(anyInt())).thenReturn(List.of(mock(FlowFile.class))).thenReturn(List.of());
        doAnswer(invocation -> {
            outputPortIsCommitting.countDown();
            // Committing a session registers provenance events, which needs the partition lock.
            rolloverWhileHoldingPartitionLock.run();
            return null;
        }).when(session).commitAsync();

        final Connectable source = mock(Connectable.class);
        when(source.getConnectableType()).thenReturn(ConnectableType.PROCESSOR);
        when(source.getProcessGroup()).thenReturn(rootGroup);
        final Connection connection = mock(Connection.class);
        when(connection.getIdentifier()).thenReturn("connection-1");
        when(connection.getSource()).thenReturn(source);
        when(connection.getDestination()).thenReturn(port);
        when(connection.getFlowFileQueue()).thenReturn(mock(FlowFileQueue.class));
        doAnswer(invocation -> {
            // Invoked by addConnection while it holds the Process Group write lock, and before it asks the Port for its write lock.
            webThreadHoldsGroupLock.countDown();
            return null;
        }).when(connection).setProcessGroup(any());

        // 1. The rollover thread takes the partition lock, and waits there until the web thread owns the Process Group lock.
        final Future<?> rollover = executor.submit(() -> {
            partitionLock.lock();
            try {
                rolloverHoldsPartitionLock.countDown();
                assertTrue(webThreadHoldsGroupLock.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Web thread never obtained the Process Group lock");
                lookup.getComponentIdentifiers();
                lookup.getQueueIdentifiers();
            } finally {
                partitionLock.unlock();
            }
            return null;
        });
        assertTrue(rolloverHoldsPartitionLock.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Rollover did not start");

        // 2. The Output Port takes its read lock and then blocks waiting for the partition lock while committing.
        final Future<?> outputPort = executor.submit(() -> port.onTrigger(context, session));
        assertTrue(outputPortIsCommitting.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "Output Port never committed");
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        while (!partitionLock.hasQueuedThreads() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(partitionLock.hasQueuedThreads(), "Output Port was not waiting for the partition lock");

        // 3. The web thread takes the Process Group write lock, which releases the rollover thread, and then asks the Port for its write lock.
        final Future<?> web = executor.submit(() -> rootGroup.addConnection(connection));

        awaitAll("provenance rollover", rollover, "Output Port commit", outputPort, "StandardProcessGroup.addConnection", web);
        assertEquals(1, rootGroup.getConnections().size());
    }

    private void awaitAll(final Object... descriptionsAndFutures) throws Exception {
        for (int i = 0; i < descriptionsAndFutures.length; i += 2) {
            final String description = (String) descriptionsAndFutures[i];
            final Future<?> future = (Future<?>) descriptionsAndFutures[i + 1];
            try {
                future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (final TimeoutException e) {
                fail("Deadlock detected: " + description + " did not complete within " + TIMEOUT_SECONDS + " seconds.\n" + describeBlockedThreads());
            }
        }
    }

    private String describeBlockedThreads() {
        final StringBuilder sb = new StringBuilder("Threads that are still blocked:\n");
        Thread.getAllStackTraces().forEach((thread, stackTrace) -> {
            if (thread.getName().equals("ComponentIdentifierLookupTest") && stackTrace.length > 0) {
                sb.append("  ").append(thread.getName()).append(" [").append(thread.getState()).append("]\n");
                for (int i = 0; i < Math.min(stackTrace.length, 12); i++) {
                    sb.append("      at ").append(stackTrace[i]).append('\n');
                }
            }
        });
        return sb.toString();
    }

    @Test
    void testDoesNotTraverseProcessGroups() {
        final FlowController flowController = mock(FlowController.class);
        final FlowManager mockFlowManager = mock(FlowManager.class);
        when(flowController.getFlowManager()).thenReturn(mockFlowManager);

        final ProcessGroup untouchableGroup = mock(ProcessGroup.class, invocation -> {
            throw new AssertionError("Process Group must not be accessed when looking up component identifiers: " + invocation);
        });
        when(mockFlowManager.getRootGroup()).thenReturn(untouchableGroup);

        final ComponentIdentifierLookup isolatedLookup = new ComponentIdentifierLookup(flowController);

        assertTrue(isolatedLookup.getComponentIdentifiers().isEmpty());
    }

    private ProcessorNode processor(final String id) {
        final ProcessorNode processor = mock(ProcessorNode.class);
        when(processor.getIdentifier()).thenReturn(id);
        return processor;
    }

    private Port port(final String id) {
        final Port port = mock(Port.class);
        when(port.getIdentifier()).thenReturn(id);
        return port;
    }
}
