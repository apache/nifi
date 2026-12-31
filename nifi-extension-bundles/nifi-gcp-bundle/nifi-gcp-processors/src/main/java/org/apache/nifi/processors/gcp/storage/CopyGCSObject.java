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

import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.SupportsBatching;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.SeeAlso;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.util.StandardValidators;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.apache.nifi.processors.gcp.storage.StorageAttributes.BUCKET_ATTR;

@SupportsBatching
@Tags({"google cloud", "gcs", "google", "storage", "copy", "archive"})
@CapabilityDescription("Copies an object within or between Google Cloud Storage buckets using a server-side copy, "
        + "without downloading its contents to NiFi. The source object and FlowFile content are not modified. "
        + "Existing destination objects are not overwritten by default.")
@SeeAlso({FetchGCSObject.class, PutGCSObject.class, DeleteGCSObject.class, ListGCSBucket.class})
@InputRequirement(InputRequirement.Requirement.INPUT_REQUIRED)
@WritesAttributes({
        @WritesAttribute(attribute = CopyGCSObject.DESTINATION_BUCKET_ATTR, description = "The bucket containing the copied object."),
        @WritesAttribute(attribute = CopyGCSObject.DESTINATION_KEY_ATTR, description = "The name of the copied object."),
        @WritesAttribute(attribute = CopyGCSObject.DESTINATION_GENERATION_ATTR, description = "The generation of the copied object, if available."),
        @WritesAttribute(attribute = CopyGCSObject.DESTINATION_SIZE_ATTR, description = "The size of the copied object in bytes, if available."),
        @WritesAttribute(attribute = CopyGCSObject.ERROR_CODE_ATTR, description = "The Cloud Storage error code on failure, if available."),
        @WritesAttribute(attribute = CopyGCSObject.ERROR_MESSAGE_ATTR, description = "The error message on failure, if available.")
})
public class CopyGCSObject extends AbstractGCSProcessor {

    static final String DESTINATION_BUCKET_ATTR = "gcs.copy.destination.bucket";
    static final String DESTINATION_KEY_ATTR = "gcs.copy.destination.key";
    static final String DESTINATION_GENERATION_ATTR = "gcs.copy.destination.generation";
    static final String DESTINATION_SIZE_ATTR = "gcs.copy.destination.size";
    static final String ERROR_CODE_ATTR = "gcs.copy.error.code";
    static final String ERROR_MESSAGE_ATTR = "gcs.copy.error.message";

    public static final PropertyDescriptor SOURCE_BUCKET = new PropertyDescriptor.Builder()
            .fromPropertyDescriptor(BUCKET)
            .name("Source Bucket")
            .description("The bucket containing the source object.")
            .defaultValue("${" + BUCKET_ATTR + "}")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .build();

    public static final PropertyDescriptor SOURCE_KEY = new PropertyDescriptor.Builder()
            .name("Source Key")
            .description("The name of the source object, including its prefix.")
            .required(true)
            .defaultValue("${filename}")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_EMPTY_EL_VALIDATOR)
            .build();

    public static final PropertyDescriptor SOURCE_GENERATION = new PropertyDescriptor.Builder()
            .name("Source Generation")
            .description("The generation of the source object to copy. If not set, copies the current live generation.")
            .required(false)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.POSITIVE_LONG_VALIDATOR)
            .build();

    public static final PropertyDescriptor DESTINATION_BUCKET = new PropertyDescriptor.Builder()
            .fromPropertyDescriptor(BUCKET)
            .name("Destination Bucket")
            .description("The bucket to receive the copied object.")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .build();

    public static final PropertyDescriptor DESTINATION_KEY = new PropertyDescriptor.Builder()
            .name("Destination Key")
            .description("The name of the destination object, including its prefix.")
            .required(true)
            .defaultValue("${filename}")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_EMPTY_EL_VALIDATOR)
            .build();

    public static final PropertyDescriptor OVERWRITE = new PropertyDescriptor.Builder()
            .name("Overwrite Existing Object")
            .description("If false, atomically require that no live destination object exists. "
                    + "If true, an existing destination object can be replaced.")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("false")
            .build();

    private static final List<PropertyDescriptor> DESCRIPTORS = List.of(
            GCP_CREDENTIALS_PROVIDER_SERVICE,
            PROJECT_ID,
            SOURCE_BUCKET,
            SOURCE_KEY,
            SOURCE_GENERATION,
            DESTINATION_BUCKET,
            DESTINATION_KEY,
            OVERWRITE,
            RETRY_COUNT,
            STORAGE_API_URL,
            PROXY_CONFIGURATION_SERVICE
    );

    private static final Set<String> COPY_ATTRIBUTES = Set.of(
            DESTINATION_BUCKET_ATTR, DESTINATION_KEY_ATTR, DESTINATION_GENERATION_ATTR, DESTINATION_SIZE_ATTR,
            ERROR_CODE_ATTR, ERROR_MESSAGE_ATTR);

    private static final List<String> SOURCE_PERMISSIONS = List.of("storage.objects.get");
    private static final List<String> DESTINATION_PERMISSIONS = List.of("storage.objects.create");
    private static final List<String> OVERWRITE_PERMISSIONS = List.of("storage.objects.create", "storage.objects.delete");

    @Override
    public List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return DESCRIPTORS;
    }

    @Override
    protected List<String> getRequiredPermissions() {
        return SOURCE_PERMISSIONS;
    }

    @Override
    protected String getBucketName(final ProcessContext context, final Map<String, String> attributes) {
        return context.getProperty(SOURCE_BUCKET).evaluateAttributeExpressions(attributes).getValue();
    }

    @Override
    public List<ConfigVerificationResult> verify(final ProcessContext context, final ComponentLog verificationLogger, final Map<String, String> attributes) {
        // A copy may require different permissions on each bucket. Check them independently.
        final List<ConfigVerificationResult> results = new ArrayList<>();
        final Storage storage;
        try {
            storage = getCloudService(context);
            if (storage == null) {
                return List.of(verificationResult("Configure Cloud Service", false, "Could not configure the Cloud Storage client."));
            }
            results.add(verificationResult("Configure Cloud Service", true, "Successfully configured the Cloud Storage client."));
        } catch (final RuntimeException e) {
            verificationLogger.error("Failed to configure the Cloud Storage client", e);
            return List.of(verificationResult("Configure Cloud Service", false, "Failed to configure the Cloud Storage client."));
        }

        final String sourceBucket = getBucketName(context, attributes);
        final String destinationBucket = context.getProperty(DESTINATION_BUCKET).evaluateAttributeExpressions(attributes).getValue();
        results.add(verifyPermissions(storage, sourceBucket, SOURCE_PERMISSIONS, "Test Source IAM Permissions", verificationLogger));
        final List<String> destinationPermissions = context.getProperty(OVERWRITE).asBoolean() ? OVERWRITE_PERMISSIONS : DESTINATION_PERMISSIONS;
        results.add(verifyPermissions(storage, destinationBucket, destinationPermissions, "Test Destination IAM Permissions", verificationLogger));
        return results;
    }

    private static ConfigVerificationResult verifyPermissions(final Storage storage, final String bucket, final List<String> requiredPermissions,
            final String step, final ComponentLog logger) {
        if (bucket == null || bucket.isBlank()) {
            return new ConfigVerificationResult.Builder()
                    .verificationStepName(step)
                    .outcome(ConfigVerificationResult.Outcome.SKIPPED)
                    .explanation("Bucket name is not available in the supplied attributes.")
                    .build();
        }

        try {
            final List<Boolean> granted = storage.testIamPermissions(bucket, requiredPermissions);
            final boolean permitted = granted.size() == requiredPermissions.size() && granted.stream().allMatch(Boolean.TRUE::equals);
            return verificationResult(step, permitted, permitted ? "Required permissions are granted." : "Required permissions are missing.");
        } catch (final RuntimeException e) {
            logger.error("Failed to verify permissions for bucket [{}]", bucket, e);
            return verificationResult(step, false, "Failed to verify bucket permissions.");
        }
    }

    private static ConfigVerificationResult verificationResult(final String step, final boolean success, final String explanation) {
        return new ConfigVerificationResult.Builder()
                .verificationStepName(step)
                .outcome(success ? ConfigVerificationResult.Outcome.SUCCESSFUL : ConfigVerificationResult.Outcome.FAILED)
                .explanation(explanation)
                .build();
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) {
        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        final long startNanos = System.nanoTime();
        final String sourceBucket = context.getProperty(SOURCE_BUCKET).evaluateAttributeExpressions(flowFile).getValue();
        final String sourceKey = context.getProperty(SOURCE_KEY).evaluateAttributeExpressions(flowFile).getValue();
        final String destinationBucket = context.getProperty(DESTINATION_BUCKET).evaluateAttributeExpressions(flowFile).getValue();
        final String destinationKey = context.getProperty(DESTINATION_KEY).evaluateAttributeExpressions(flowFile).getValue();
        final String sourceGeneration = context.getProperty(SOURCE_GENERATION).evaluateAttributeExpressions(flowFile).getValue();
        flowFile = session.removeAllAttributes(flowFile, COPY_ATTRIBUTES);

        final Blob copied;
        try {
            validateLocation(sourceBucket, sourceKey);
            validateLocation(destinationBucket, destinationKey);
            if (sourceBucket.equals(destinationBucket) && sourceKey.equals(destinationKey)) {
                throw new IllegalArgumentException("Source and destination must identify different objects.");
            }

            final Long generation = sourceGeneration == null || sourceGeneration.isBlank() ? null : Long.valueOf(sourceGeneration);
            if (generation != null && generation <= 0) {
                throw new IllegalArgumentException("Source generation must be positive.");
            }
            final BlobId source = BlobId.of(sourceBucket, sourceKey, generation);
            final BlobId target = BlobId.of(destinationBucket, destinationKey);
            final Storage.CopyRequest.Builder copy = Storage.CopyRequest.newBuilder().setSource(source);

            // The precondition is part of the server-side request, not a separate existence check.
            if (context.getProperty(OVERWRITE).asBoolean()) {
                copy.setTarget(target);
            } else {
                copy.setTarget(target, Storage.BlobTargetOption.doesNotExist());
            }

            copied = getCloudService().copy(copy.build()).getResult();
        } catch (final RuntimeException e) {
            getLogger().error("Failed to copy GCS object from [{}/{}] to [{}/{}]", sourceBucket, sourceKey, destinationBucket, destinationKey, e);
            final Map<String, String> attributes = new HashMap<>();
            attributes.put(ERROR_MESSAGE_ATTR, e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
            if (e instanceof final StorageException storageException) {
                attributes.put(ERROR_CODE_ATTR, Integer.toString(storageException.getCode()));
            }
            flowFile = session.putAllAttributes(flowFile, attributes);
            session.transfer(session.penalize(flowFile), REL_FAILURE);
            return;
        }

        final Map<String, String> attributes = new HashMap<>();
        attributes.put(DESTINATION_BUCKET_ATTR, destinationBucket);
        attributes.put(DESTINATION_KEY_ATTR, destinationKey);

        if (copied.getGeneration() != null) {
            attributes.put(DESTINATION_GENERATION_ATTR, copied.getGeneration().toString());
        }
        if (copied.getSize() != null) {
            attributes.put(DESTINATION_SIZE_ATTR, copied.getSize().toString());
        }
        flowFile = session.putAllAttributes(flowFile, attributes);
        final long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        final String transitUri = getTransitUri(getCloudService().getOptions().getHost(), destinationBucket, destinationKey);
        session.getProvenanceReporter().send(flowFile, transitUri, millis);
        session.transfer(flowFile, REL_SUCCESS);
    }

    private static void validateLocation(final String bucket, final String key) {
        if (bucket == null || bucket.isBlank() || key == null || key.isBlank()) {
            throw new IllegalArgumentException("Bucket and object name must not be empty.");
        }
    }
}
