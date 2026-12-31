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
package org.apache.nifi.processors.gcp.storage;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.CopyWriter;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.gcp.credentials.service.GCPCredentialsService;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.provenance.ProvenanceEventType;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CopyGCSObjectTest {
    private static final String SOURCE_BUCKET = "source-bucket";
    private static final String SOURCE_KEY = "incoming/object.parquet";
    private static final String DESTINATION_BUCKET = "archive-bucket";
    private static final String DESTINATION_KEY = "archive/object.parquet";
    private static final String CONTENT = "original FlowFile content";

    @Mock
    private Storage storage;

    @Mock
    private CopyWriter copyWriter;

    @Mock
    private Blob copied;

    private CopyGCSObject processor;
    private TestRunner runner;

    @BeforeEach
    void setUp() throws Exception {
        processor = new CopyGCSObject() {
            @Override
            protected Storage getCloudService(final ProcessContext context) {
                return storage;
            }

            @Override
            protected Storage getCloudService() {
                return storage;
            }
        };

        runner = TestRunners.newTestRunner(processor);
        final GCPCredentialsService credentials = new TestCredentialsService();
        runner.addControllerService("credentials", credentials);
        runner.enableControllerService(credentials);
        runner.setProperty(CopyGCSObject.GCP_CREDENTIALS_PROVIDER_SERVICE, "credentials");
        runner.setProperty(CopyGCSObject.PROJECT_ID, "test-project");
        runner.setProperty(CopyGCSObject.SOURCE_BUCKET, "${source.bucket}");
        runner.setProperty(CopyGCSObject.SOURCE_KEY, "${source.key}");
        runner.setProperty(CopyGCSObject.DESTINATION_BUCKET, "${target.bucket}");
        runner.setProperty(CopyGCSObject.DESTINATION_KEY, "${target.key}");
        runner.assertValid();
    }

    private static class TestCredentialsService extends AbstractControllerService implements GCPCredentialsService {
        @Override
        public GoogleCredentials getGoogleCredentials() {
            throw new AssertionError("Mocked Storage client must not request credentials");
        }
    }

    private Map<String, String> attributes() {
        return Map.of("source.bucket", SOURCE_BUCKET, "source.key", SOURCE_KEY,
                "target.bucket", DESTINATION_BUCKET, "target.key", DESTINATION_KEY, "filename", "flowfile-name");
    }

    private void mockCopySuccess() {
        when(storage.copy(any(Storage.CopyRequest.class))).thenReturn(copyWriter);
        when(copyWriter.getResult()).thenReturn(copied);
        when(copied.getGeneration()).thenReturn(17L);
        when(copied.getSize()).thenReturn(100L);
        when(storage.getOptions()).thenReturn(StorageOptions.newBuilder().setProjectId("test-project").setCredentials(NoCredentials.getInstance()).build());
    }

    private Storage.CopyRequest captureRequest() {
        final ArgumentCaptor<Storage.CopyRequest> captor = ArgumentCaptor.forClass(Storage.CopyRequest.class);
        verify(storage).copy(captor.capture());
        return captor.getValue();
    }

    @Test
    void copiesWithoutOverwritingAndPreservesFlowFile() {
        mockCopySuccess();
        runner.enqueue(CONTENT, attributes());
        runner.run();

        final Storage.CopyRequest request = captureRequest();
        assertEquals(BlobId.of(SOURCE_BUCKET, SOURCE_KEY), request.getSource());
        assertEquals(BlobId.of(DESTINATION_BUCKET, DESTINATION_KEY), request.getTarget().getBlobId());
        assertTrue(request.getTargetOptions().contains(Storage.BlobTargetOption.doesNotExist()));

        runner.assertAllFlowFilesTransferred(CopyGCSObject.REL_SUCCESS, 1);
        final MockFlowFile result = runner.getFlowFilesForRelationship(CopyGCSObject.REL_SUCCESS).getFirst();
        result.assertContentEquals(CONTENT);
        result.assertAttributeEquals("filename", "flowfile-name");
        result.assertAttributeEquals("source.key", SOURCE_KEY);
        result.assertAttributeEquals(CopyGCSObject.DESTINATION_BUCKET_ATTR, DESTINATION_BUCKET);
        result.assertAttributeEquals(CopyGCSObject.DESTINATION_KEY_ATTR, DESTINATION_KEY);
        result.assertAttributeEquals(CopyGCSObject.DESTINATION_GENERATION_ATTR, "17");
        result.assertAttributeEquals(CopyGCSObject.DESTINATION_SIZE_ATTR, "100");
        assertTrue(runner.getProvenanceEvents().stream().anyMatch(event -> event.getEventType() == ProvenanceEventType.SEND
                && event.getTransitUri().endsWith("/" + DESTINATION_KEY)));
        verify(copyWriter).getResult();
        verify(storage).getOptions();
        verifyNoMoreInteractions(storage);
    }

    @Test
    void allowsExplicitOverwrite() {
        runner.setProperty(CopyGCSObject.OVERWRITE, "true");
        mockCopySuccess();
        runner.enqueue(CONTENT, attributes());
        runner.run();

        final Storage.CopyRequest request = captureRequest();
        assertFalse(request.getTargetOptions().contains(Storage.BlobTargetOption.doesNotExist()));
        runner.assertAllFlowFilesTransferred(CopyGCSObject.REL_SUCCESS, 1);
    }

    @Test
    void copiesWithinSameBucketToDifferentKey() {
        runner.setProperty(CopyGCSObject.DESTINATION_BUCKET, SOURCE_BUCKET);
        mockCopySuccess();
        runner.enqueue(CONTENT, attributes());
        runner.run();

        assertEquals(BlobId.of(SOURCE_BUCKET, DESTINATION_KEY), captureRequest().getTarget().getBlobId());
        runner.assertAllFlowFilesTransferred(CopyGCSObject.REL_SUCCESS, 1);
    }

    @Test
    void clearsStaleCopyErrorsOnSuccessfulRetry() {
        final Map<String, String> retried = new HashMap<>(attributes());
        retried.put(CopyGCSObject.ERROR_CODE_ATTR, "503");
        retried.put(CopyGCSObject.ERROR_MESSAGE_ATTR, "previous failure");
        mockCopySuccess();
        runner.enqueue(CONTENT, retried);
        runner.run();

        final MockFlowFile result = runner.getFlowFilesForRelationship(CopyGCSObject.REL_SUCCESS).getFirst();
        result.assertAttributeNotExists(CopyGCSObject.ERROR_CODE_ATTR);
        result.assertAttributeNotExists(CopyGCSObject.ERROR_MESSAGE_ATTR);
    }

    @Test
    void copiesSpecifiedSourceGeneration() {
        runner.setProperty(CopyGCSObject.SOURCE_GENERATION, "42");
        mockCopySuccess();
        runner.enqueue(CONTENT, attributes());
        runner.run();

        assertEquals(BlobId.of(SOURCE_BUCKET, SOURCE_KEY, 42L), captureRequest().getSource());
        runner.assertAllFlowFilesTransferred(CopyGCSObject.REL_SUCCESS, 1);
    }

    @ParameterizedTest
    @ValueSource(ints = {403, 404, 412, 503})
    void routesStorageErrorsToFailure(final int statusCode) {
        when(storage.copy(any(Storage.CopyRequest.class))).thenThrow(new StorageException(statusCode, "copy error"));
        runner.enqueue(CONTENT, attributes());
        runner.run();

        final Storage.CopyRequest request = captureRequest();
        assertTrue(request.getTargetOptions().contains(Storage.BlobTargetOption.doesNotExist()));
        assertFailure(statusCode);
    }

    @Test
    void waitsForCopyCompletionAndRoutesDeferredError() {
        when(storage.copy(any(Storage.CopyRequest.class))).thenReturn(copyWriter);
        when(copyWriter.getResult()).thenThrow(new StorageException(412, "destination exists"));
        runner.enqueue(CONTENT, attributes());
        runner.run();

        verify(copyWriter).getResult();
        assertFailure(412);
    }

    private void assertFailure(final int statusCode) {
        runner.assertAllFlowFilesTransferred(CopyGCSObject.REL_FAILURE, 1);
        runner.assertPenalizeCount(1);
        final MockFlowFile failed = runner.getFlowFilesForRelationship(CopyGCSObject.REL_FAILURE).getFirst();
        failed.assertContentEquals(CONTENT);
        failed.assertAttributeEquals(CopyGCSObject.ERROR_CODE_ATTR, Integer.toString(statusCode));
        failed.assertAttributeNotExists(CopyGCSObject.DESTINATION_KEY_ATTR);
    }

    @Test
    void rejectsInvalidSourceGenerationWithoutCallingStorage() {
        runner.setProperty(CopyGCSObject.SOURCE_GENERATION, "${source.generation}");
        final Map<String, String> invalid = new HashMap<>(attributes());
        invalid.put("source.generation", "not-a-number");
        runner.enqueue(CONTENT, invalid);
        runner.run();

        runner.assertAllFlowFilesTransferred(CopyGCSObject.REL_FAILURE, 1);
        verifyNoInteractions(storage);
    }

    @Test
    void canUsePriorDestinationAttributesInSourceExpression() {
        runner.setProperty(CopyGCSObject.SOURCE_BUCKET, "${gcs.copy.destination.bucket}");
        runner.setProperty(CopyGCSObject.SOURCE_KEY, "${gcs.copy.destination.key}");
        final Map<String, String> chained = new HashMap<>(attributes());
        chained.put(CopyGCSObject.DESTINATION_BUCKET_ATTR, SOURCE_BUCKET);
        chained.put(CopyGCSObject.DESTINATION_KEY_ATTR, SOURCE_KEY);
        mockCopySuccess();
        runner.enqueue(CONTENT, chained);
        runner.run();

        assertEquals(BlobId.of(SOURCE_BUCKET, SOURCE_KEY), captureRequest().getSource());
        runner.assertAllFlowFilesTransferred(CopyGCSObject.REL_SUCCESS, 1);
    }

    @Test
    void rejectsMissingDestinationWithoutCallingStorage() {
        runner.enqueue(CONTENT, Map.of("source.bucket", SOURCE_BUCKET, "source.key", SOURCE_KEY));
        runner.run();

        runner.assertAllFlowFilesTransferred(CopyGCSObject.REL_FAILURE, 1);
        verifyNoInteractions(storage);
    }

    @Test
    void rejectsCopyToSameObject() {
        runner.setProperty(CopyGCSObject.DESTINATION_BUCKET, SOURCE_BUCKET);
        runner.setProperty(CopyGCSObject.DESTINATION_KEY, SOURCE_KEY);
        runner.enqueue(CONTENT, attributes());
        runner.run();

        runner.assertAllFlowFilesTransferred(CopyGCSObject.REL_FAILURE, 1);
        verifyNoInteractions(storage);
    }

    @Test
    void verifiesPermissionsPerBucket() {
        when(storage.testIamPermissions(SOURCE_BUCKET, List.of("storage.objects.get"))).thenReturn(List.of(true));
        when(storage.testIamPermissions(DESTINATION_BUCKET, List.of("storage.objects.create"))).thenReturn(List.of(false));

        final List<ConfigVerificationResult> results = processor.verify(runner.getProcessContext(), mock(ComponentLog.class), attributes());
        assertEquals(ConfigVerificationResult.Outcome.SUCCESSFUL, results.get(1).getOutcome());
        assertEquals(ConfigVerificationResult.Outcome.FAILED, results.get(2).getOutcome());
    }

    @Test
    void verifiesOverwriteRequiresDeletePermissionOnDestination() {
        runner.setProperty(CopyGCSObject.OVERWRITE, "true");
        when(storage.testIamPermissions(SOURCE_BUCKET, List.of("storage.objects.get"))).thenReturn(List.of(true));
        when(storage.testIamPermissions(DESTINATION_BUCKET, List.of("storage.objects.create", "storage.objects.delete"))).thenReturn(List.of(true, false));

        final List<ConfigVerificationResult> results = processor.verify(runner.getProcessContext(), mock(ComponentLog.class), attributes());
        assertEquals(ConfigVerificationResult.Outcome.FAILED, results.get(2).getOutcome());
    }
}
