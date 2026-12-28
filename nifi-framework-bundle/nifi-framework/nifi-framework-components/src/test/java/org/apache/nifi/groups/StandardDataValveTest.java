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

import org.apache.nifi.connectable.ConnectableType;
import org.apache.nifi.connectable.Connection;
import org.apache.nifi.connectable.Port;
import org.apache.nifi.controller.queue.FlowFileQueue;
import org.apache.nifi.state.MockStateManager;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class StandardDataValveTest {

    @Test
    void testClosedInputDoesNotBlockUpstreamAfterStateRecovery() {
        final ProcessGroup parent = mock(ProcessGroup.class);
        final ProcessGroup upstream = mock(ProcessGroup.class);
        when(upstream.getIdentifier()).thenReturn("upstream");
        when(upstream.getFlowFileOutboundPolicy()).thenReturn(FlowFileOutboundPolicy.BATCH_OUTPUT);

        final ProcessGroup downstream = mock(ProcessGroup.class);
        when(downstream.getIdentifier()).thenReturn("downstream");
        when(downstream.getFlowFileConcurrency()).thenReturn(FlowFileConcurrency.SINGLE_BATCH_PER_NODE);
        when(downstream.getFlowFileOutboundPolicy()).thenReturn(FlowFileOutboundPolicy.BATCH_OUTPUT);

        final Port outputPort = mock(Port.class);
        when(outputPort.getConnectableType()).thenReturn(ConnectableType.OUTPUT_PORT);
        when(outputPort.getProcessGroup()).thenReturn(upstream);
        when(upstream.getOutputPorts()).thenReturn(Set.of(outputPort));

        final Port inputPort = mock(Port.class);
        when(inputPort.getConnectableType()).thenReturn(ConnectableType.INPUT_PORT);
        when(inputPort.getProcessGroup()).thenReturn(downstream);
        when(downstream.getInputPorts()).thenReturn(Set.of(inputPort));

        final FlowFileQueue queue = mock(FlowFileQueue.class);
        when(queue.isEmpty()).thenReturn(true);
        final Connection connection = mock(Connection.class);
        when(connection.getFlowFileQueue()).thenReturn(queue);
        when(connection.getSource()).thenReturn(outputPort);
        when(connection.getDestination()).thenReturn(inputPort);
        when(outputPort.getConnections()).thenReturn(Set.of(connection));
        when(inputPort.getIncomingConnections()).thenReturn(List.of(connection));

        final MockStateManager stateManager = new MockStateManager(parent);
        stateManager.setIgnoreAnnotations(true);
        final StandardDataValve valve = new StandardDataValve(parent, stateManager);
        assertTrue(valve.tryOpenFlowIntoGroup(downstream));
        assertFalse(new StandardDataValve(parent, stateManager).tryOpenFlowOutOfGroup(upstream),
                "A recovered open input should block upstream output");

        valve.closeFlowIntoGroup(downstream);

        final StandardDataValve recoveredValve = new StandardDataValve(parent, stateManager);
        assertTrue(recoveredValve.tryOpenFlowOutOfGroup(upstream), "A recovered closed input should allow upstream output");
    }
}
