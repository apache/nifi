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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageClass;
import com.google.cloud.storage.StorageException;
import org.apache.nifi.flowfile.attributes.CoreAttributes;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.quality.Strictness;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * Unit tests for {@link GetGCSObjectMetadata}. No connections to the Google Cloud service are made.
 */
class GetGCSObjectMetadataTest extends AbstractGCSTest {
    private static final String KEY = "folder/object.tar";
    private static final String CONTENT = "original content";
    private static final String FILENAME = "local-file.tar";
    private static final String CONTENT_TYPE = "application/x-tar";
    private static final Long SIZE = 1234L;
    private static final String ETAG = "CNiZ";
    private static final String MD5 = "XrY7u+Ae7tCTyyK7j1rNww==";
    private static final String CRC32C = "AAAAAA==";
    private static final Long GENERATION = 42L;
    private static final Long METAGENERATION = 3L;
    private static final OffsetDateTime CREATE_TIME = OffsetDateTime.of(2026, 12, 1, 10, 0, 0, 0, ZoneOffset.UTC);
    private static final OffsetDateTime UPDATE_TIME = OffsetDateTime.of(2026, 12, 2, 11, 30, 0, 0, ZoneOffset.UTC);

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public GetGCSObjectMetadata getProcessor() {
        return new GetGCSObjectMetadata() {
            @Override
            protected Storage getCloudService() {
                return storage;
            }
        };
    }

    @Override
    protected void addRequiredPropertiesToRunner(final TestRunner runner) {
        runner.setProperty(GetGCSObjectMetadata.BUCKET, BUCKET);
        runner.setProperty(GetGCSObjectMetadata.KEY, KEY);
    }

    private TestRunner buildRunner() throws Exception {
        reset(storage);
        final TestRunner runner = buildNewRunner(getProcessor());
        addRequiredPropertiesToRunner(runner);
        runner.assertValid();
        return runner;
    }

    private static Map<String, String> userMetadata() {
        final Map<String, String> metadata = new LinkedHashMap<>();
        metadata.put("source", "nifi");
        metadata.put("checksum", "abc123");
        metadata.put("empty", null);
        return metadata;
    }

    private static Blob blob() {
        // lenient: each Metadata Target reads a different subset of the fields
        final Blob blob = mock(Blob.class, withSettings().strictness(Strictness.LENIENT));
        when(blob.getBucket()).thenReturn(BUCKET);
        when(blob.getName()).thenReturn(KEY);
        when(blob.getSize()).thenReturn(SIZE);
        when(blob.getContentType()).thenReturn(CONTENT_TYPE);
        when(blob.getEtag()).thenReturn(ETAG);
        when(blob.getMd5()).thenReturn(MD5);
        when(blob.getCrc32c()).thenReturn(CRC32C);
        when(blob.getGeneration()).thenReturn(GENERATION);
        when(blob.getMetageneration()).thenReturn(METAGENERATION);
        when(blob.getStorageClass()).thenReturn(StorageClass.STANDARD);
        when(blob.getCreateTimeOffsetDateTime()).thenReturn(CREATE_TIME);
        when(blob.getUpdateTimeOffsetDateTime()).thenReturn(UPDATE_TIME);
        when(blob.getMetadata()).thenReturn(userMetadata());
        return blob;
    }

    private static Map<String, String> incomingAttributes() {
        return Map.of(CoreAttributes.FILENAME.key(), FILENAME, CoreAttributes.MIME_TYPE.key(), "text/plain");
    }

    @Test
    void testFoundWithAttributesTargetByDefault() throws Exception {
        final TestRunner runner = buildRunner();
        final Blob blob = blob();
        when(storage.get(BlobId.of(BUCKET, KEY))).thenReturn(blob);

        runner.enqueue(CONTENT, incomingAttributes());
        runner.run();

        runner.assertAllFlowFilesTransferred(GetGCSObjectMetadata.REL_FOUND, 1);
        final MockFlowFile flowFile = runner.getFlowFilesForRelationship(GetGCSObjectMetadata.REL_FOUND).getFirst();
        flowFile.assertContentEquals(CONTENT);
        flowFile.assertAttributeEquals(CoreAttributes.FILENAME.key(), FILENAME);
        flowFile.assertAttributeEquals(CoreAttributes.MIME_TYPE.key(), "text/plain");
        flowFile.assertAttributeEquals(StorageAttributes.BUCKET_ATTR, BUCKET);
        flowFile.assertAttributeEquals(StorageAttributes.KEY_ATTR, KEY);
        flowFile.assertAttributeEquals(StorageAttributes.SIZE_ATTR, String.valueOf(SIZE));
        flowFile.assertAttributeEquals(StorageAttributes.ETAG_ATTR, ETAG);
        flowFile.assertAttributeEquals(StorageAttributes.MD5_ATTR, MD5);
        flowFile.assertAttributeEquals(StorageAttributes.CRC32C_ATTR, CRC32C);
        flowFile.assertAttributeEquals(StorageAttributes.GENERATION_ATTR, String.valueOf(GENERATION));
        flowFile.assertAttributeEquals(StorageAttributes.CREATE_TIME_ATTR, String.valueOf(CREATE_TIME.toInstant().toEpochMilli()));
        flowFile.assertAttributeEquals(StorageAttributes.UPDATE_TIME_ATTR, String.valueOf(UPDATE_TIME.toInstant().toEpochMilli()));
        flowFile.assertAttributeEquals(GetGCSObjectMetadata.CONTENT_TYPE_ATTR, CONTENT_TYPE);
        flowFile.assertAttributeEquals(GetGCSObjectMetadata.USER_METADATA_ATTR_PREFIX + "source", "nifi");
        flowFile.assertAttributeEquals(GetGCSObjectMetadata.USER_METADATA_ATTR_PREFIX + "checksum", "abc123");
        flowFile.assertAttributeNotExists(GetGCSObjectMetadata.USER_METADATA_ATTR_PREFIX + "empty");
        flowFile.assertAttributeNotExists(GetGCSObjectMetadata.ERROR_CODE_ATTR);
    }

    @Test
    void testFoundWithAttributeIncludePattern() throws Exception {
        final TestRunner runner = buildRunner();
        runner.setProperty(GetGCSObjectMetadata.ATTRIBUTE_INCLUDE_PATTERN, "^gcs\\.(etag|metadata\\.source)$");
        final Blob blob = blob();
        when(storage.get(BlobId.of(BUCKET, KEY))).thenReturn(blob);

        runner.enqueue(CONTENT, incomingAttributes());
        runner.run();

        runner.assertAllFlowFilesTransferred(GetGCSObjectMetadata.REL_FOUND, 1);
        final MockFlowFile flowFile = runner.getFlowFilesForRelationship(GetGCSObjectMetadata.REL_FOUND).getFirst();
        flowFile.assertAttributeEquals(StorageAttributes.ETAG_ATTR, ETAG);
        flowFile.assertAttributeEquals(GetGCSObjectMetadata.USER_METADATA_ATTR_PREFIX + "source", "nifi");
        flowFile.assertAttributeEquals(StorageAttributes.BUCKET_ATTR, BUCKET);
        flowFile.assertAttributeEquals(StorageAttributes.KEY_ATTR, KEY);
        flowFile.assertAttributeNotExists(StorageAttributes.SIZE_ATTR);
        flowFile.assertAttributeNotExists(StorageAttributes.MD5_ATTR);
        flowFile.assertAttributeNotExists(GetGCSObjectMetadata.CONTENT_TYPE_ATTR);
        flowFile.assertAttributeNotExists(GetGCSObjectMetadata.USER_METADATA_ATTR_PREFIX + "checksum");
    }

    @Test
    void testFoundWithFlowFileBodyTarget() throws Exception {
        final TestRunner runner = buildRunner();
        runner.setProperty(GetGCSObjectMetadata.METADATA_TARGET, GetGCSObjectMetadata.MetadataTarget.FLOWFILE_BODY);
        final Blob blob = blob();
        when(storage.get(BlobId.of(BUCKET, KEY))).thenReturn(blob);

        runner.enqueue(CONTENT, incomingAttributes());
        runner.run();

        runner.assertAllFlowFilesTransferred(GetGCSObjectMetadata.REL_FOUND, 1);
        final MockFlowFile flowFile = runner.getFlowFilesForRelationship(GetGCSObjectMetadata.REL_FOUND).getFirst();
        flowFile.assertAttributeEquals(CoreAttributes.MIME_TYPE.key(), GetGCSObjectMetadata.JSON_MIME_TYPE);
        flowFile.assertAttributeEquals(CoreAttributes.FILENAME.key(), FILENAME);
        flowFile.assertAttributeEquals(StorageAttributes.BUCKET_ATTR, BUCKET);
        flowFile.assertAttributeEquals(StorageAttributes.KEY_ATTR, KEY);
        flowFile.assertAttributeNotExists(StorageAttributes.SIZE_ATTR);
        flowFile.assertAttributeNotExists(GetGCSObjectMetadata.USER_METADATA_ATTR_PREFIX + "source");

        final JsonNode json = MAPPER.readTree(flowFile.getContent());
        assertEquals(List.of("Content-Length", "Content-Type", "ETag", "Last-Modified", "Storage-Class", "CRC32C", "MD5",
                "Generation", "Metageneration", "source", "checksum"), fieldNames(json));
        assertEquals(SIZE.longValue(), json.get("Content-Length").asLong());
        assertEquals(CONTENT_TYPE, json.get("Content-Type").asText());
        assertEquals(ETAG, json.get("ETag").asText());
        assertEquals(UPDATE_TIME.toInstant().toEpochMilli(), json.get("Last-Modified").asLong());
        assertEquals("STANDARD", json.get("Storage-Class").asText());
        assertEquals(MD5, json.get("MD5").asText());
        assertEquals(GENERATION.longValue(), json.get("Generation").asLong());
        assertEquals("nifi", json.get("source").asText());
        assertFalse(json.has("empty"), "Custom Metadata with null value must be skipped");
    }

    private static List<String> fieldNames(final JsonNode json) {
        final List<String> names = new ArrayList<>();
        json.fieldNames().forEachRemaining(names::add);
        return names;
    }

    @Test
    void testNotFoundWhenStorageReturnsNull() throws Exception {
        final TestRunner runner = buildRunner();
        when(storage.get(BlobId.of(BUCKET, KEY))).thenReturn(null);

        runner.enqueue(CONTENT);
        runner.run();

        runner.assertAllFlowFilesTransferred(GetGCSObjectMetadata.REL_NOT_FOUND, 1);
        final MockFlowFile flowFile = runner.getFlowFilesForRelationship(GetGCSObjectMetadata.REL_NOT_FOUND).getFirst();
        flowFile.assertContentEquals(CONTENT);
        flowFile.assertAttributeNotExists(GetGCSObjectMetadata.ERROR_CODE_ATTR);
    }

    @Test
    void testNotFoundWhenStorageThrows404() throws Exception {
        final TestRunner runner = buildRunner();
        when(storage.get(BlobId.of(BUCKET, KEY))).thenThrow(new StorageException(404, "No such object"));

        runner.enqueue(CONTENT);
        runner.run();

        runner.assertAllFlowFilesTransferred(GetGCSObjectMetadata.REL_NOT_FOUND, 1);
        final MockFlowFile flowFile = runner.getFlowFilesForRelationship(GetGCSObjectMetadata.REL_NOT_FOUND).getFirst();
        flowFile.assertAttributeEquals(GetGCSObjectMetadata.ERROR_CODE_ATTR, "404");
        flowFile.assertAttributeEquals(GetGCSObjectMetadata.ERROR_MESSAGE_ATTR, "No such object");
        assertFalse(flowFile.isPenalized());
    }

    @Test
    void testFailureWithErrorAttributes() throws Exception {
        final TestRunner runner = buildRunner();
        when(storage.get(BlobId.of(BUCKET, KEY))).thenThrow(new StorageException(403, "Permission denied"));

        runner.enqueue(CONTENT);
        runner.run();

        runner.assertAllFlowFilesTransferred(GetGCSObjectMetadata.REL_FAILURE, 1);
        final MockFlowFile flowFile = runner.getFlowFilesForRelationship(GetGCSObjectMetadata.REL_FAILURE).getFirst();
        flowFile.assertAttributeEquals(GetGCSObjectMetadata.ERROR_CODE_ATTR, "403");
        flowFile.assertAttributeEquals(GetGCSObjectMetadata.ERROR_MESSAGE_ATTR, "Permission denied");
        flowFile.assertContentEquals(CONTENT);
        assertTrue(flowFile.isPenalized());
    }

    @Test
    void testFailureWithUnexpectedException() throws Exception {
        final TestRunner runner = buildRunner();
        when(storage.get(BlobId.of(BUCKET, KEY))).thenThrow(new IllegalStateException("Client closed"));

        runner.enqueue(CONTENT);
        runner.run();

        runner.assertAllFlowFilesTransferred(GetGCSObjectMetadata.REL_FAILURE, 1);
        final MockFlowFile flowFile = runner.getFlowFilesForRelationship(GetGCSObjectMetadata.REL_FAILURE).getFirst();
        flowFile.assertAttributeEquals(GetGCSObjectMetadata.ERROR_MESSAGE_ATTR, "Client closed");
        flowFile.assertAttributeNotExists(GetGCSObjectMetadata.ERROR_CODE_ATTR);
        assertTrue(flowFile.isPenalized());
    }

    @Test
    void testFailureWithoutMessageUsesExceptionClassName() throws Exception {
        final TestRunner runner = buildRunner();
        when(storage.get(BlobId.of(BUCKET, KEY))).thenThrow(new IllegalStateException());

        runner.enqueue(CONTENT);
        runner.run();

        runner.assertAllFlowFilesTransferred(GetGCSObjectMetadata.REL_FAILURE, 1);
        runner.getFlowFilesForRelationship(GetGCSObjectMetadata.REL_FAILURE).getFirst()
                .assertAttributeEquals(GetGCSObjectMetadata.ERROR_MESSAGE_ATTR, IllegalStateException.class.getName());
    }

    @Test
    void testBucketAndKeyFromFlowFileAttributes() throws Exception {
        reset(storage);
        final TestRunner runner = buildNewRunner(getProcessor());
        // default values: ${gcs.bucket} and ${filename}
        runner.assertValid();

        final String bucket1 = BUCKET + "_1";
        final String bucket2 = BUCKET + "_2";
        when(storage.get(BlobId.of(bucket1, "first.txt"))).thenReturn(null);
        when(storage.get(BlobId.of(bucket2, "second.txt"))).thenReturn(null);

        runner.enqueue(CONTENT, Map.of(StorageAttributes.BUCKET_ATTR, bucket1, CoreAttributes.FILENAME.key(), "first.txt"));
        runner.enqueue(CONTENT, Map.of(StorageAttributes.BUCKET_ATTR, bucket2, CoreAttributes.FILENAME.key(), "second.txt"));
        runner.run(2);

        verify(storage).get(BlobId.of(bucket1, "first.txt"));
        verify(storage).get(BlobId.of(bucket2, "second.txt"));
        runner.assertAllFlowFilesTransferred(GetGCSObjectMetadata.REL_NOT_FOUND, 2);
    }

    @ParameterizedTest
    @CsvSource({
            "bucket, ${missing.attribute}",
            "${missing.attribute}, key",
            "${missing.attribute}, ${missing.attribute}"
    })
    void testEmptyBucketOrKeyRoutesToFailure(final String bucket, final String key) throws Exception {
        reset(storage);
        final TestRunner runner = buildNewRunner(getProcessor());
        runner.setProperty(GetGCSObjectMetadata.BUCKET, bucket);
        runner.setProperty(GetGCSObjectMetadata.KEY, key);

        runner.enqueue(CONTENT);
        runner.run();

        runner.assertAllFlowFilesTransferred(GetGCSObjectMetadata.REL_FAILURE, 1);
        final MockFlowFile flowFile = runner.getFlowFilesForRelationship(GetGCSObjectMetadata.REL_FAILURE).getFirst();
        flowFile.assertAttributeEquals(GetGCSObjectMetadata.ERROR_MESSAGE_ATTR, "Bucket and Key must not be empty");
        assertTrue(flowFile.isPenalized());
        verifyNoInteractions(storage);
    }
}
