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
package org.apache.nifi.processors.smb;

import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.provenance.ProvenanceEventRecord;
import org.apache.nifi.provenance.ProvenanceEventType;
import org.apache.nifi.services.smb.SmbClientProviderService;
import org.apache.nifi.services.smb.SmbClientService;
import org.apache.nifi.services.smb.SmbException;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;

import static org.apache.nifi.processors.smb.DeleteSmb.ERROR_CODE_ATTRIBUTE;
import static org.apache.nifi.processors.smb.DeleteSmb.ERROR_CODE_OBJECT_NAME_NOT_FOUND;
import static org.apache.nifi.processors.smb.DeleteSmb.ERROR_CODE_OBJECT_PATH_NOT_FOUND;
import static org.apache.nifi.processors.smb.DeleteSmb.ERROR_MESSAGE_ATTRIBUTE;
import static org.apache.nifi.processors.smb.DeleteSmb.REL_FAILURE;
import static org.apache.nifi.processors.smb.DeleteSmb.REL_NOT_FOUND;
import static org.apache.nifi.processors.smb.DeleteSmb.REL_SUCCESS;
import static org.apache.nifi.processors.smb.DeleteSmb.SMB_CLIENT_PROVIDER_SERVICE;
import static org.apache.nifi.processors.smb.DeleteSmb.UNCATEGORIZED_ERROR;
import static org.apache.nifi.util.TestRunners.newTestRunner;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DeleteSmbTest {

    private static final String CLIENT_SERVICE_PROVIDER_ID = "client-provider-service-id";
    private static final String FILE_PATH = "directory/file";
    private static final long ERROR_CODE_ACCESS_DENIED = 0xC0000022L;

    @Mock
    private SmbClientService clientService;

    @Mock
    private SmbClientProviderService clientProviderService;

    private TestRunner testRunner;

    @BeforeEach
    void setUp() throws Exception {
        when(clientProviderService.getIdentifier()).thenReturn(CLIENT_SERVICE_PROVIDER_ID);

        testRunner = newTestRunner(DeleteSmb.class);
        testRunner.addControllerService(CLIENT_SERVICE_PROVIDER_ID, clientProviderService);
        testRunner.enableControllerService(clientProviderService);
        testRunner.setProperty(SMB_CLIENT_PROVIDER_SERVICE, CLIENT_SERVICE_PROVIDER_ID);
    }

    @Test
    void testDeleteFile() throws Exception {
        when(clientProviderService.getClient(any(ComponentLog.class), anyMap())).thenReturn(clientService);
        when(clientProviderService.getServiceLocation(anyMap())).thenReturn(URI.create("smb://localhost:445/share"));

        runProcessor();

        testRunner.assertAllFlowFilesTransferred(REL_SUCCESS, 1);
        verify(clientService).deleteFile(FILE_PATH);
        verify(clientService).close();

        final List<ProvenanceEventRecord> provenanceEvents = testRunner.getProvenanceEvents();
        assertEquals(1, provenanceEvents.size());
        assertEquals(ProvenanceEventType.REMOTE_INVOCATION, provenanceEvents.getFirst().getEventType());
        assertEquals("smb://localhost:445/share/directory/file", provenanceEvents.getFirst().getTransitUri());
    }

    @ParameterizedTest
    @ValueSource(longs = {ERROR_CODE_OBJECT_NAME_NOT_FOUND, ERROR_CODE_OBJECT_PATH_NOT_FOUND})
    void testFileNotFound(final long errorCode) throws Exception {
        when(clientProviderService.getClient(any(ComponentLog.class), anyMap())).thenReturn(clientService);
        doThrow(new SmbException("not found", errorCode, null)).when(clientService).deleteFile(FILE_PATH);

        runProcessor();

        testRunner.assertAllFlowFilesTransferred(REL_NOT_FOUND, 1);
        assertTrue(testRunner.getProvenanceEvents().isEmpty());
    }

    @Test
    void testDeleteFails() throws Exception {
        when(clientProviderService.getClient(any(ComponentLog.class), anyMap())).thenReturn(clientService);
        doThrow(new SmbException("access denied", ERROR_CODE_ACCESS_DENIED, null)).when(clientService).deleteFile(FILE_PATH);

        runProcessor();

        assertFailure(String.valueOf(ERROR_CODE_ACCESS_DENIED), "access denied");
    }

    @Test
    void testConnectionFails() throws Exception {
        when(clientProviderService.getClient(any(ComponentLog.class), anyMap())).thenThrow(new IOException("connection failed"));

        runProcessor();

        assertFailure(UNCATEGORIZED_ERROR, "connection failed");
    }

    private void runProcessor() {
        testRunner.enqueue("", Map.of("path", "directory", "filename", "file"));
        testRunner.run();
    }

    private void assertFailure(final String errorCode, final String errorMessage) {
        testRunner.assertAllFlowFilesTransferred(REL_FAILURE, 1);
        testRunner.assertPenalizeCount(1);
        assertTrue(testRunner.getProvenanceEvents().isEmpty());

        final MockFlowFile flowFile = testRunner.getFlowFilesForRelationship(REL_FAILURE).getFirst();
        flowFile.assertAttributeEquals(ERROR_CODE_ATTRIBUTE, errorCode);
        flowFile.assertAttributeEquals(ERROR_MESSAGE_ATTRIBUTE, errorMessage);
    }
}
