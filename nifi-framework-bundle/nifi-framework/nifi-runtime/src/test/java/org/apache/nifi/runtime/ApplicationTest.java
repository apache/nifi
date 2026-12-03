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
package org.apache.nifi.runtime;

import org.apache.nifi.NiFiServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.UncheckedIOException;
import java.net.BindException;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class ApplicationTest {

    @Mock
    private NiFiServer applicationServer;

    @Mock
    private ManagementServer managementServer;

    @Test
    void testStartServers() {
        Application.startServers(applicationServer, managementServer);

        final InOrder startOrder = inOrder(managementServer, applicationServer);
        startOrder.verify(managementServer).start();
        startOrder.verify(applicationServer).start();
        verify(managementServer, never()).stop();
    }

    @Test
    void testStartServersManagementServerFailed() {
        final UncheckedIOException failure = new UncheckedIOException("Management Server start failed", new BindException("Address already in use"));
        doThrow(failure).when(managementServer).start();

        final UncheckedIOException exception = assertThrows(UncheckedIOException.class, () -> Application.startServers(applicationServer, managementServer));

        assertSame(failure, exception);
        verify(applicationServer, never()).start();
    }

    @Test
    void testStartServersApplicationServerFailed() {
        final IllegalStateException failure = new IllegalStateException("Application Server start failed");
        doThrow(failure).when(applicationServer).start();

        final IllegalStateException exception = assertThrows(IllegalStateException.class, () -> Application.startServers(applicationServer, managementServer));

        assertSame(failure, exception);
        verify(managementServer).stop();
    }
}
