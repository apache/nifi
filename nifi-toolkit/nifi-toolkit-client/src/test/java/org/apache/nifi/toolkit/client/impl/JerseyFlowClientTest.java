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
import org.apache.nifi.web.api.entity.ControllerServicesEntity;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JerseyFlowClientTest {

    private static final String PROCESS_GROUP_ID = "process-group-id";

    private WebTarget controllerServicesTarget;

    private Invocation.Builder requestBuilder;

    private JerseyFlowClient client;

    @BeforeEach
    void setUp() {
        final WebTarget baseTarget = mock(WebTarget.class);
        final WebTarget flowTarget = mock(WebTarget.class);
        controllerServicesTarget = mock(WebTarget.class);
        requestBuilder = mock(Invocation.Builder.class);

        when(baseTarget.path("/flow")).thenReturn(flowTarget);
        when(flowTarget.path("process-groups/{id}/controller-services")).thenReturn(controllerServicesTarget);
        when(controllerServicesTarget.resolveTemplate("id", PROCESS_GROUP_ID)).thenReturn(controllerServicesTarget);
        when(controllerServicesTarget.request()).thenReturn(requestBuilder);
        client = new JerseyFlowClient(baseTarget);
    }

    @ParameterizedTest
    @CsvSource({
            "true, true",
            "true, false",
            "false, true",
            "false, false"
    })
    void testGetControllerServices(final boolean includeAncestorGroups, final boolean includeDescendantGroups) throws Exception {
        when(controllerServicesTarget.queryParam("includeAncestorGroups", includeAncestorGroups)).thenReturn(controllerServicesTarget);
        when(controllerServicesTarget.queryParam("includeDescendantGroups", includeDescendantGroups)).thenReturn(controllerServicesTarget);
        final ControllerServicesEntity controllerServicesEntity = new ControllerServicesEntity();
        when(requestBuilder.get(ControllerServicesEntity.class)).thenReturn(controllerServicesEntity);

        final ControllerServicesEntity controllerServices = client.getControllerServices(PROCESS_GROUP_ID, includeAncestorGroups, includeDescendantGroups);

        assertSame(controllerServicesEntity, controllerServices);
        verify(controllerServicesTarget).queryParam("includeAncestorGroups", includeAncestorGroups);
        verify(controllerServicesTarget).queryParam("includeDescendantGroups", includeDescendantGroups);
    }

    @Test
    void testGetControllerServicesBlankGroupId() {
        assertThrows(IllegalArgumentException.class, () -> client.getControllerServices(" ", true, true));
    }
}
