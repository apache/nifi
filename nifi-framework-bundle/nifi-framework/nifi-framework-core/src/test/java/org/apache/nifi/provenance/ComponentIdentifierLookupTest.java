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
import org.apache.nifi.connectable.Connection;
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
import org.apache.nifi.groups.ProcessGroup;
import org.apache.nifi.groups.StandardProcessGroup;
import org.apache.nifi.groups.StatelessGroupNodeFactory;
import org.apache.nifi.nar.ExtensionManager;
import org.apache.nifi.parameter.ParameterContextManager;
import org.apache.nifi.security.encryption.PropertyEncryptionProvider;
import org.apache.nifi.util.NiFiProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.net.ssl.SSLContext;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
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
                fail("Identifier lookup waited for the Process Group lock, which can deadlock the Provenance Repository");
            }
        } finally {
            releaseWriter.countDown();
        }

        writer.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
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
