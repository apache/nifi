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
package org.apache.nifi.toolkit.client.impl;

import jakarta.ws.rs.client.Invocation;
import jakarta.ws.rs.client.WebTarget;
import org.apache.nifi.web.api.entity.ProcessorsEntity;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JerseyProcessGroupClientTest {

    private static final String PROCESS_GROUP_ID = "process-group-id";

    private WebTarget processorsTarget;

    private Invocation.Builder requestBuilder;

    private JerseyProcessGroupClient client;

    @BeforeEach
    void setUp() {
        final WebTarget baseTarget = mock(WebTarget.class);
        final WebTarget processGroupsTarget = mock(WebTarget.class);
        processorsTarget = mock(WebTarget.class);
        requestBuilder = mock(Invocation.Builder.class);

        when(baseTarget.path("/process-groups")).thenReturn(processGroupsTarget);
        when(processGroupsTarget.path("{id}/processors")).thenReturn(processorsTarget);
        when(processorsTarget.resolveTemplate("id", PROCESS_GROUP_ID)).thenReturn(processorsTarget);
        when(processorsTarget.request()).thenReturn(requestBuilder);
        client = new JerseyProcessGroupClient(baseTarget);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testGetProcessors(final boolean includeDescendantGroups) throws Exception {
        when(processorsTarget.queryParam("includeDescendantGroups", includeDescendantGroups)).thenReturn(processorsTarget);
        final ProcessorsEntity processorsEntity = new ProcessorsEntity();
        when(requestBuilder.get(ProcessorsEntity.class)).thenReturn(processorsEntity);

        final ProcessorsEntity processors = client.getProcessors(PROCESS_GROUP_ID, includeDescendantGroups);

        assertSame(processorsEntity, processors);
        verify(processorsTarget).queryParam("includeDescendantGroups", includeDescendantGroups);
    }

    @Test
    void testGetProcessorsBlankProcessGroupId() {
        assertThrows(IllegalArgumentException.class, () -> client.getProcessors(" ", true));
    }
}
