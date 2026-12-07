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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.StorageException;
import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.SeeAlso;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.DescribedValue;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.flowfile.attributes.CoreAttributes;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;

import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

import static org.apache.nifi.processors.gcp.storage.StorageAttributes.ACL_OWNER_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.ACL_OWNER_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.ACL_READER_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.ACL_READER_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.ACL_WRITER_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.ACL_WRITER_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.BUCKET_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.BUCKET_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.CACHE_CONTROL_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.CACHE_CONTROL_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.COMPONENT_COUNT_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.COMPONENT_COUNT_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.CONTENT_DISPOSITION_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.CONTENT_DISPOSITION_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.CONTENT_ENCODING_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.CONTENT_ENCODING_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.CONTENT_LANGUAGE_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.CONTENT_LANGUAGE_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.CRC32C_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.CRC32C_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.CREATE_TIME_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.CREATE_TIME_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.ENCRYPTION_ALGORITHM_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.ENCRYPTION_ALGORITHM_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.ENCRYPTION_SHA256_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.ENCRYPTION_SHA256_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.ETAG_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.ETAG_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.GENERATED_ID_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.GENERATED_ID_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.GENERATION_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.GENERATION_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.KEY_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.KEY_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.MD5_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.MD5_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.MEDIA_LINK_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.MEDIA_LINK_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.METAGENERATION_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.METAGENERATION_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.OWNER_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.OWNER_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.OWNER_TYPE_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.OWNER_TYPE_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.SIZE_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.SIZE_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.UPDATE_TIME_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.UPDATE_TIME_DESC;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.URI_ATTR;
import static org.apache.nifi.processors.gcp.storage.StorageAttributes.URI_DESC;

@Tags({"google cloud", "google", "storage", "gcs", "metadata", "exists"})
@InputRequirement(InputRequirement.Requirement.INPUT_REQUIRED)
@CapabilityDescription("Checks for the existence of an Object in a Google Cloud Storage Bucket and retrieves its Metadata without downloading "
        + "the Object content. The Metadata is written either to FlowFile attributes or to the FlowFile content as JSON, "
        + "replacing the original content. This Processor can be used as a router for flows that need to check on an Object "
        + "in Google Cloud Storage before proceeding.")
@SeeAlso({PutGCSObject.class, FetchGCSObject.class, DeleteGCSObject.class, ListGCSBucket.class})
@WritesAttributes({
        @WritesAttribute(attribute = BUCKET_ATTR, description = BUCKET_DESC + " Written on 'found' with any Metadata Target."),
        @WritesAttribute(attribute = KEY_ATTR, description = KEY_DESC + " Written on 'found' with any Metadata Target."),
        @WritesAttribute(attribute = "mime.type", description = "Set to 'application/json; charset=UTF-8' when Metadata Target is FlowFile Body, "
                + "since the FlowFile content is replaced with the JSON Metadata. Not changed when Metadata Target is FlowFile Attributes."),
        @WritesAttribute(attribute = GetGCSObjectMetadata.CONTENT_TYPE_ATTR, description = "The Content-Type of the Object. Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = SIZE_ATTR, description = SIZE_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = CACHE_CONTROL_ATTR, description = CACHE_CONTROL_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = COMPONENT_COUNT_ATTR, description = COMPONENT_COUNT_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = CONTENT_DISPOSITION_ATTR, description = CONTENT_DISPOSITION_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = CONTENT_ENCODING_ATTR, description = CONTENT_ENCODING_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = CONTENT_LANGUAGE_ATTR, description = CONTENT_LANGUAGE_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = CRC32C_ATTR, description = CRC32C_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = CREATE_TIME_ATTR, description = CREATE_TIME_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = UPDATE_TIME_ATTR, description = UPDATE_TIME_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = ENCRYPTION_ALGORITHM_ATTR, description = ENCRYPTION_ALGORITHM_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = ENCRYPTION_SHA256_ATTR, description = ENCRYPTION_SHA256_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = ETAG_ATTR, description = ETAG_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = GENERATED_ID_ATTR, description = GENERATED_ID_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = GENERATION_ATTR, description = GENERATION_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = MD5_ATTR, description = MD5_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = MEDIA_LINK_ATTR, description = MEDIA_LINK_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = METAGENERATION_ATTR, description = METAGENERATION_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = OWNER_ATTR, description = OWNER_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = OWNER_TYPE_ATTR, description = OWNER_TYPE_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = ACL_OWNER_ATTR, description = ACL_OWNER_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = ACL_WRITER_ATTR, description = ACL_WRITER_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = ACL_READER_ATTR, description = ACL_READER_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = URI_ATTR, description = URI_DESC + " Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = GetGCSObjectMetadata.USER_METADATA_ATTR_PREFIX + "<key>", description = "One attribute for each custom (user) "
                + "Metadata entry of the Object. Entries with a null value are skipped. Metadata Target FlowFile Attributes only."),
        @WritesAttribute(attribute = GetGCSObjectMetadata.ERROR_CODE_ATTR, description = "The HTTP status code returned by Google Cloud Storage, "
                + "when available. Written on 'failure', and on 'not found' when Google Cloud Storage returned HTTP 404."),
        @WritesAttribute(attribute = GetGCSObjectMetadata.ERROR_MESSAGE_ATTR, description = "The error message, or the exception class name "
                + "when the error has no message. Written on 'failure', and on 'not found' when Google Cloud Storage returned HTTP 404.")
})
public class GetGCSObjectMetadata extends AbstractGCSProcessor {

    static final String CONTENT_TYPE_ATTR = "gcs.content.type";
    static final String USER_METADATA_ATTR_PREFIX = "gcs.metadata.";
    static final String ERROR_CODE_ATTR = "gcs.error.code";
    static final String ERROR_MESSAGE_ATTR = "gcs.error.message";

    static final String JSON_MIME_TYPE = "application/json; charset=UTF-8";

    private static final int HTTP_NOT_FOUND = 404;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    enum MetadataTarget implements DescribedValue {
        ATTRIBUTES("FlowFile Attributes", "The Metadata is written to FlowFile attributes: the standard fields with the 'gcs.' prefix, "
                + "as written by FetchGCSObject, and the custom Metadata with the '" + USER_METADATA_ATTR_PREFIX + "' prefix. "
                + "The FlowFile content is not changed."),
        FLOWFILE_BODY("FlowFile Body", "The Metadata is written to the FlowFile content as one JSON object, replacing the original content. "
                + "Standard fields use header-style names, as in GetS3ObjectMetadata: Content-Length, Content-Type, Content-Disposition, "
                + "Content-Encoding, Content-Language, Cache-Control, ETag, Last-Modified (epoch milliseconds), Storage-Class, CRC32C, MD5, "
                + "Generation and Metageneration. Fields without a value are omitted. Custom Metadata entries are top-level fields of the "
                + "same object; a custom entry with the same name as a standard field replaces it.");

        private final String displayName;
        private final String description;

        MetadataTarget(final String displayName, final String description) {
            this.displayName = displayName;
            this.description = description;
        }

        @Override
        public String getValue() {
            return name();
        }

        @Override
        public String getDisplayName() {
            return displayName;
        }

        @Override
        public String getDescription() {
            return description;
        }
    }

    public static final PropertyDescriptor BUCKET = new PropertyDescriptor.Builder()
            .fromPropertyDescriptor(AbstractGCSProcessor.BUCKET)
            .defaultValue("${" + BUCKET_ATTR + "}")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .build();

    public static final PropertyDescriptor KEY = new PropertyDescriptor.Builder()
            .name("Key")
            .description(KEY_DESC)
            .required(true)
            .defaultValue("${filename}")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final PropertyDescriptor METADATA_TARGET = new PropertyDescriptor.Builder()
            .name("Metadata Target")
            .description("Where the Metadata is written when the Object is found.")
            .required(true)
            .allowableValues(MetadataTarget.class)
            .defaultValue(MetadataTarget.ATTRIBUTES)
            .build();

    public static final PropertyDescriptor ATTRIBUTE_INCLUDE_PATTERN = new PropertyDescriptor.Builder()
            .name("Metadata Attribute Include Pattern")
            .description("""
                    A regular expression that selects which Metadata attributes are written to the FlowFile. An attribute is written
                    when the pattern is found in its full name, such as 'gcs.etag' or 'gcs.metadata.source'. The '%s' and '%s'
                    attributes are always written. The pattern is applied only to the 'found' relationship and does not filter the
                    error attributes.
                    """.formatted(BUCKET_ATTR, KEY_ATTR))
            .required(true)
            .defaultValue(".*")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.REGULAR_EXPRESSION_WITH_EL_VALIDATOR)
            .dependsOn(METADATA_TARGET, MetadataTarget.ATTRIBUTES)
            .build();

    public static final Relationship REL_FOUND = new Relationship.Builder()
            .name("found")
            .description("The Object was found in the Bucket at the supplied Key")
            .build();

    public static final Relationship REL_NOT_FOUND = new Relationship.Builder()
            .name("not found")
            .description("No Object was found in the Bucket at the supplied Key (HTTP 404)")
            .build();

    private static final Set<Relationship> RELATIONSHIPS = Set.of(REL_FOUND, REL_NOT_FOUND, REL_FAILURE);

    private static final List<PropertyDescriptor> DESCRIPTORS = List.of(
            GCP_CREDENTIALS_PROVIDER_SERVICE,
            PROJECT_ID,
            BUCKET,
            KEY,
            METADATA_TARGET,
            ATTRIBUTE_INCLUDE_PATTERN,
            RETRY_COUNT,
            STORAGE_API_URL,
            PROXY_CONFIGURATION_SERVICE
    );

    @Override
    public Set<Relationship> getRelationships() {
        return RELATIONSHIPS;
    }

    @Override
    public List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return DESCRIPTORS;
    }

    @Override
    protected List<String> getRequiredPermissions() {
        return List.of("storage.objects.get");
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        final String bucket = context.getProperty(BUCKET).evaluateAttributeExpressions(flowFile).getValue();
        final String key = context.getProperty(KEY).evaluateAttributeExpressions(flowFile).getValue();
        final MetadataTarget metadataTarget = context.getProperty(METADATA_TARGET).asAllowableValue(MetadataTarget.class);

        final Blob blob;
        final Pattern attributePattern;
        try {
            if (bucket == null || bucket.isBlank() || key == null || key.isBlank()) {
                throw new IllegalArgumentException("Bucket and Key must not be empty");
            }
            attributePattern = metadataTarget == MetadataTarget.ATTRIBUTES
                    ? Pattern.compile(context.getProperty(ATTRIBUTE_INCLUDE_PATTERN).evaluateAttributeExpressions(flowFile).getValue())
                    : null;
            blob = getCloudService().get(BlobId.of(bucket, key));
        } catch (final RuntimeException e) {
            if (e instanceof final StorageException storageException && storageException.getCode() == HTTP_NOT_FOUND) {
                getLogger().debug("GCS Object not found in Bucket [{}] Key [{}] for {}", bucket, key, flowFile);
                session.transfer(session.putAllAttributes(flowFile, errorAttributes(e)), REL_NOT_FOUND);
                return;
            }
            getLogger().error("Failed to get GCS Object Metadata from Bucket [{}] Key [{}] for {}", bucket, key, flowFile, e);
            flowFile = session.putAllAttributes(flowFile, errorAttributes(e));
            session.transfer(session.penalize(flowFile), REL_FAILURE);
            return;
        }

        if (blob == null) {
            getLogger().debug("GCS Object not found in Bucket [{}] Key [{}] for {}", bucket, key, flowFile);
            session.transfer(flowFile, REL_NOT_FOUND);
            return;
        }

        final Map<String, String> attributes = new HashMap<>();
        if (metadataTarget == MetadataTarget.ATTRIBUTES) {
            attributes.putAll(StorageAttributes.createAttributes(blob));
            // the FlowFile is not the Object: keep its filename and mime.type
            attributes.remove(CoreAttributes.FILENAME.key());
            attributes.remove(CoreAttributes.MIME_TYPE.key());
            if (blob.getContentType() != null) {
                attributes.put(CONTENT_TYPE_ATTR, blob.getContentType());
            }
            userMetadata(blob).forEach((name, value) -> attributes.put(USER_METADATA_ATTR_PREFIX + name, value));
            attributes.keySet().removeIf(name -> !attributePattern.matcher(name).find());
        } else {
            final Map<String, Object> json = toJson(blob);
            flowFile = session.write(flowFile, out -> MAPPER.writeValue(out, json));
            attributes.put(CoreAttributes.MIME_TYPE.key(), JSON_MIME_TYPE);
        }
        attributes.put(BUCKET_ATTR, blob.getBucket());
        attributes.put(KEY_ATTR, blob.getName());

        flowFile = session.putAllAttributes(flowFile, attributes);
        session.transfer(flowFile, REL_FOUND);
    }

    private static Map<String, String> errorAttributes(final RuntimeException e) {
        final String message = Objects.toString(e.getMessage(), e.getClass().getName());
        if (e instanceof final StorageException storageException) {
            return Map.of(ERROR_CODE_ATTR, String.valueOf(storageException.getCode()), ERROR_MESSAGE_ATTR, message);
        }
        return Map.of(ERROR_MESSAGE_ATTR, message);
    }

    private static Map<String, String> userMetadata(final Blob blob) {
        final Map<String, String> metadata = new LinkedHashMap<>();
        if (blob.getMetadata() != null) {
            blob.getMetadata().forEach((name, value) -> {
                if (name != null && value != null) {
                    metadata.put(name, value);
                }
            });
        }
        return metadata;
    }

    private static Map<String, Object> toJson(final Blob blob) {
        final Map<String, Object> json = new LinkedHashMap<>();
        putIfNotNull(json, "Content-Length", blob.getSize());
        putIfNotNull(json, "Content-Type", blob.getContentType());
        putIfNotNull(json, "Content-Disposition", blob.getContentDisposition());
        putIfNotNull(json, "Content-Encoding", blob.getContentEncoding());
        putIfNotNull(json, "Content-Language", blob.getContentLanguage());
        putIfNotNull(json, "Cache-Control", blob.getCacheControl());
        putIfNotNull(json, "ETag", blob.getEtag());
        final OffsetDateTime updateTime = blob.getUpdateTimeOffsetDateTime();
        putIfNotNull(json, "Last-Modified", updateTime == null ? null : updateTime.toInstant().toEpochMilli());
        putIfNotNull(json, "Storage-Class", blob.getStorageClass() == null ? null : blob.getStorageClass().name());
        putIfNotNull(json, "CRC32C", blob.getCrc32c());
        putIfNotNull(json, "MD5", blob.getMd5());
        putIfNotNull(json, "Generation", blob.getGeneration());
        putIfNotNull(json, "Metageneration", blob.getMetageneration());
        json.putAll(userMetadata(blob));
        return json;
    }

    private static void putIfNotNull(final Map<String, Object> json, final String name, final Object value) {
        if (value != null) {
            json.put(name, value);
        }
    }
}
