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
package org.apache.nifi.kafka.processors;

import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.SeeAlso;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.annotation.lifecycle.OnStopped;
import org.apache.nifi.components.AllowableValue;
import org.apache.nifi.components.Backlog;
import org.apache.nifi.components.BacklogReportingException;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.ConfigVerificationResult.Outcome;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.PropertyValue;
import org.apache.nifi.components.Validator;
import org.apache.nifi.components.connector.components.ConnectorMethod;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.kafka.processors.common.HeaderValueConverter;
import org.apache.nifi.kafka.processors.common.KafkaUtils;
import org.apache.nifi.kafka.processors.consumer.KafkaMetricName;
import org.apache.nifi.kafka.processors.consumer.OffsetTracker;
import org.apache.nifi.kafka.processors.consumer.ProcessingStrategy;
import org.apache.nifi.kafka.processors.consumer.bundle.ByteRecordBundler;
import org.apache.nifi.kafka.processors.consumer.convert.CreateNewFlowFileGrouping;
import org.apache.nifi.kafka.processors.consumer.convert.FlowFileStreamKafkaMessageConverter;
import org.apache.nifi.kafka.processors.consumer.convert.InjectOffsetRecordStreamKafkaMessageConverter;
import org.apache.nifi.kafka.processors.consumer.convert.KafkaMessageConverter;
import org.apache.nifi.kafka.processors.consumer.convert.MergeSchemaGrouping;
import org.apache.nifi.kafka.processors.consumer.convert.RecordGroupingStrategy;
import org.apache.nifi.kafka.processors.consumer.convert.RecordStreamKafkaMessageConverter;
import org.apache.nifi.kafka.processors.consumer.convert.WrapperRecordStreamKafkaMessageConverter;
import org.apache.nifi.kafka.service.api.KafkaConnectionService;
import org.apache.nifi.kafka.service.api.common.PartitionState;
import org.apache.nifi.kafka.service.api.common.TopicPartitionSummary;
import org.apache.nifi.kafka.service.api.consumer.AutoOffsetReset;
import org.apache.nifi.kafka.service.api.consumer.KafkaConsumerService;
import org.apache.nifi.kafka.service.api.consumer.PollingContext;
import org.apache.nifi.kafka.service.api.consumer.RebalanceCallback;
import org.apache.nifi.kafka.service.api.consumer.SessionContext;
import org.apache.nifi.kafka.service.api.record.ByteRecord;
import org.apache.nifi.kafka.shared.attribute.KafkaFlowFileAttribute;
import org.apache.nifi.kafka.shared.property.HeaderFormat;
import org.apache.nifi.kafka.shared.property.KeyEncoding;
import org.apache.nifi.kafka.shared.property.KeyFormat;
import org.apache.nifi.kafka.shared.property.OutputStrategy;
import org.apache.nifi.kafka.shared.property.SchemaConflictResolution;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.BacklogReportingProcessor;
import org.apache.nifi.processor.DataUnit;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.VerifiableProcessor;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.metrics.CommitTiming;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.serialization.RecordReader;
import org.apache.nifi.serialization.RecordReaderFactory;
import org.apache.nifi.serialization.RecordSetWriterFactory;
import org.apache.nifi.util.StringUtils;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import static org.apache.nifi.expression.ExpressionLanguageScope.NONE;

@CapabilityDescription("Consumes messages using the Apache Kafka Consumer API. "
        + "The complementary NiFi processor for sending messages is PublishKafka. The Processor supports consumption of Kafka messages, optionally interpreted as NiFi records. "
        + "If any of the Kafka messages are pulled but cannot be parsed or written with the "
        + "configured Record Reader or Record Writer, the contents of the message will be written to a separate FlowFile, and that FlowFile will be transferred to the "
        + "'parse.failure' relationship. Otherwise, each FlowFile is sent to the 'success' relationship and may contain many individual messages within the single FlowFile. "
        + "A 'record.count' attribute is added to indicate how many messages are contained in the FlowFile. "
        + "Records are grouped into FlowFiles by topic, partition, and values of headers included by the <Headers to Add as Attributes> property. "
        + "Behavior for conflicting schemas can be configured with the <Schema Conflict Resolution> property. "
        + "Kafka Record Header values selected for output are represented according to the Header Format property: as text decoded with the configured Header Encoding "
        + "character set, or as a lowercase hexadecimal string for binary-safe output.")
@Tags({"Kafka", "Get", "Record", "csv", "avro", "json", "Ingest", "Ingress", "Topic", "PubSub", "Consume"})
@WritesAttributes({
        @WritesAttribute(attribute = "record.count", description = "The number of records received"),
        @WritesAttribute(attribute = "mime.type", description = "The MIME Type that is provided by the configured Record Writer"),
        @WritesAttribute(attribute = KafkaFlowFileAttribute.KAFKA_COUNT, description = "The number of records in the FlowFile for a batch of records"),
        @WritesAttribute(attribute = KafkaFlowFileAttribute.KAFKA_KEY, description = "The key of the message if present and if it is a single message. "
                + "How the key is encoded depends on the value of the 'Key Attribute Encoding' property."),
        @WritesAttribute(attribute = KafkaFlowFileAttribute.KAFKA_OFFSET, description = "The offset of the record in the partition or the minimum value of the offset in a batch of records"),
        @WritesAttribute(attribute = KafkaFlowFileAttribute.KAFKA_TIMESTAMP, description = "The timestamp of the message consumed from the topic or the minimum value of the timestamp "
                + "in a batch of messages. The value of this timestamp depends on the 'log.message.timestamp.type' Kafka broker configuration (LOG_APPEND_TIME, CREATE_TIME, NO_TIMESTAMP_TYPE)"),
        @WritesAttribute(attribute = KafkaFlowFileAttribute.KAFKA_PARTITION, description = "The partition of the topic for a record or batch of records"),
        @WritesAttribute(attribute = KafkaFlowFileAttribute.KAFKA_TOPIC, description = "The topic for a record or batch of records"),
        @WritesAttribute(attribute = KafkaFlowFileAttribute.KAFKA_TOMBSTONE, description = "Set to true if the consumed message is a tombstone message"),
        @WritesAttribute(attribute = KafkaFlowFileAttribute.KAFKA_MAX_OFFSET, description = "The maximum value of the Kafka offset in a batch of records")
})
@InputRequirement(InputRequirement.Requirement.INPUT_FORBIDDEN)
@SeeAlso({PublishKafka.class})
public class ConsumeKafka extends AbstractProcessor implements VerifiableProcessor, BacklogReportingProcessor {

    static final AllowableValue TOPIC_NAME = new AllowableValue("names", "names", "Topic is a full topic name or comma separated list of names");
    static final AllowableValue TOPIC_PATTERN = new AllowableValue("pattern", "pattern", "Topic is a regular expression according to the Java Pattern syntax");

    static final PropertyDescriptor CONNECTION_SERVICE = new PropertyDescriptor.Builder()
            .name("Kafka Connection Service")
            .description("Provides connections to Kafka Broker for publishing Kafka Records")
            .identifiesControllerService(KafkaConnectionService.class)
            .expressionLanguageSupported(NONE)
            .required(true)
            .build();

    static final PropertyDescriptor GROUP_ID = new PropertyDescriptor.Builder()
            .name("Group ID")
            .description("Kafka Consumer Group Identifier corresponding to Kafka group.id property")
            .required(true)
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .expressionLanguageSupported(NONE)
            .build();

    static final PropertyDescriptor TOPIC_FORMAT = new PropertyDescriptor.Builder()
            .name("Topic Format")
            .description("Specifies whether the Topics provided are a comma separated list of names or a single regular expression")
            .required(true)
            .allowableValues(TOPIC_NAME, TOPIC_PATTERN)
            .defaultValue(TOPIC_NAME)
            .build();

    static final PropertyDescriptor TOPICS = new PropertyDescriptor.Builder()
            .name("Topics")
            .description("The name or pattern of the Kafka Topics from which the Processor consumes Kafka Records. More than one can be supplied if comma separated.")
            .required(true)
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    static final PropertyDescriptor AUTO_OFFSET_RESET = new PropertyDescriptor.Builder()
            .name("auto.offset.reset")
            .displayName("Auto Offset Reset")
            .description("Automatic offset configuration applied when no previous consumer offset found corresponding to Kafka auto.offset.reset property")
            .required(true)
            .allowableValues(AutoOffsetReset.class)
            .defaultValue(AutoOffsetReset.LATEST)
            .expressionLanguageSupported(NONE)
            .build();

    static final PropertyDescriptor COMMIT_OFFSETS = new PropertyDescriptor.Builder()
            .name("Commit Offsets")
            .description("Specifies whether this Processor should commit the offsets to Kafka after receiving messages. Typically, this value should be set to true " +
                    "so that messages that are received are not duplicated. However, in certain scenarios, we may want to avoid committing the offsets, that the data can be " +
                    "processed and later acknowledged by PublishKafka in order to provide Exactly Once semantics.")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("true")
            .build();

    static final PropertyDescriptor MAX_UNCOMMITTED_SIZE = new PropertyDescriptor.Builder()
            .name("Max Uncommitted Size")
            .description("""
                    Maximum total size of records to consume from Kafka before transferring FlowFiles to an output
                    relationship. Evaluated when specified based on the size of serialized keys and values from each
                    Kafka record, before reaching the [Max Uncommitted Time].
                    """
            )
            .required(false)
            .addValidator(StandardValidators.DATA_SIZE_VALIDATOR)
            .build();

    static final PropertyDescriptor MAX_UNCOMMITTED_TIME = new PropertyDescriptor.Builder()
            .name("Max Uncommitted Time")
            .description("""
                    Maximum amount of time to spend consuming records from Kafka before transferring FlowFiles to an
                    output relationship. Longer amounts of time may produce larger FlowFiles and increase processing
                    latency for individual records.
                    """
            )
            .required(true)
            .defaultValue("100 millis")
            .addValidator(StandardValidators.TIME_PERIOD_VALIDATOR)
            .build();

    static final PropertyDescriptor HEADER_FORMAT = new PropertyDescriptor.Builder()
            .name("Header Format")
            .description("Specifies how Kafka Record Header values are represented when written as FlowFile attributes or record fields")
            .required(true)
            .defaultValue(HeaderFormat.STRING)
            .allowableValues(HeaderFormat.class)
            .build();

    static final PropertyDescriptor HEADER_ENCODING = new PropertyDescriptor.Builder()
            .name("Header Encoding")
            .description("Character encoding applied when reading Kafka Record Header values and writing FlowFile attributes")
            .addValidator(StandardValidators.CHARACTER_SET_VALIDATOR)
            .defaultValue(StandardCharsets.UTF_8.name())
            .required(true)
            .dependsOn(HEADER_FORMAT, HeaderFormat.STRING)
            .build();

    static final PropertyDescriptor HEADER_NAME_PATTERN = new PropertyDescriptor.Builder()
            .name("Header Name Pattern")
            .description("Regular Expression Pattern applied to Kafka Record Header Names for selecting Header Values to be written as FlowFile attributes")
            .addValidator(StandardValidators.REGULAR_EXPRESSION_VALIDATOR)
            .required(false)
            .build();

    static final PropertyDescriptor PROCESSING_STRATEGY = new PropertyDescriptor.Builder()
            .name("Processing Strategy")
            .description("Strategy for processing Kafka Records and writing serialized output to FlowFiles")
            .required(true)
            .allowableValues(ProcessingStrategy.class)
            .defaultValue(ProcessingStrategy.FLOW_FILE)
            .expressionLanguageSupported(NONE)
            .build();

    static final PropertyDescriptor HEADER_NAME_PREFIX = new PropertyDescriptor.Builder()
            .name("Header Name Prefix")
            .description("""
                    A prefix to apply to the FlowFile attribute name when writing Kafka Record Header values.
                    This is useful to avoid conflicts with reserved FlowFile attribute names such as 'uuid'.
                    For example, if set to 'kafka.header.', a Kafka header named 'uuid' would be written as 'kafka.header.uuid'.
                    """)
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .required(false)
            .dependsOn(PROCESSING_STRATEGY, ProcessingStrategy.FLOW_FILE)
            .build();

    static final PropertyDescriptor RECORD_READER = new PropertyDescriptor.Builder()
            .name("Record Reader")
            .description("The Record Reader to use for incoming Kafka messages")
            .identifiesControllerService(RecordReaderFactory.class)
            .required(true)
            .dependsOn(PROCESSING_STRATEGY, ProcessingStrategy.RECORD)
            .build();

    static final PropertyDescriptor RECORD_WRITER = new PropertyDescriptor.Builder()
            .name("Record Writer")
            .description("The Record Writer to use in order to serialize the outgoing FlowFiles")
            .identifiesControllerService(RecordSetWriterFactory.class)
            .required(true)
            .dependsOn(PROCESSING_STRATEGY, ProcessingStrategy.RECORD)
            .build();

    static final PropertyDescriptor OUTPUT_STRATEGY = new PropertyDescriptor.Builder()
            .name("Output Strategy")
            .description("The format used to output the Kafka Record into a FlowFile Record.")
            .required(true)
            .defaultValue(OutputStrategy.USE_VALUE)
            .allowableValues(OutputStrategy.class)
            .dependsOn(PROCESSING_STRATEGY, ProcessingStrategy.RECORD)
            .build();

    static final PropertyDescriptor SCHEMA_CONFLICT_RESOLUTION = new PropertyDescriptor.Builder()
            .name("Schema Conflict Resolution")
            .description("Specifies how records with different schemas are grouped into FlowFiles.")
            .required(true)
            .defaultValue(SchemaConflictResolution.CREATE_NEW_FLOWFILE)
            .allowableValues(SchemaConflictResolution.class)
            .dependsOn(PROCESSING_STRATEGY, ProcessingStrategy.RECORD)
            .build();

    static final PropertyDescriptor KEY_ATTRIBUTE_ENCODING = new PropertyDescriptor.Builder()
            .name("Key Attribute Encoding")
            .description("Encoding for value of configured FlowFile attribute containing Kafka Record Key.")
            .required(true)
            .defaultValue(KeyEncoding.UTF8)
            .allowableValues(KeyEncoding.class)
            .build();

    static final PropertyDescriptor KEY_FORMAT = new PropertyDescriptor.Builder()
            .name("Key Format")
            .description("Specifies how to represent the Kafka Record Key in the output FlowFile")
            .required(true)
            .defaultValue(KeyFormat.BYTE_ARRAY)
            .allowableValues(KeyFormat.class)
            .dependsOn(OUTPUT_STRATEGY, OutputStrategy.USE_WRAPPER, OutputStrategy.INJECT_METADATA)
            .build();

    static final PropertyDescriptor KEY_RECORD_READER = new PropertyDescriptor.Builder()
            .name("Key Record Reader")
            .description("The Record Reader to use for parsing the Kafka Record Key into a Record")
            .identifiesControllerService(RecordReaderFactory.class)
            .expressionLanguageSupported(NONE)
            .required(true)
            .dependsOn(KEY_FORMAT, KeyFormat.RECORD)
            .build();

    static final PropertyDescriptor MESSAGE_DEMARCATOR = new PropertyDescriptor.Builder()
            .name("Message Demarcator")
            .required(true)
            .addValidator(Validator.VALID)
            .description("Since KafkaConsumer receives messages in batches, this Processor has an option to output FlowFiles which contains "
                    + "all Kafka messages in a single batch for a given topic and partition and this property allows you to provide a string (interpreted as UTF-8) to use "
                    + "for demarcating apart multiple Kafka messages. This is an optional property and if not provided each Kafka message received "
                    + "will result in a single FlowFile which  "
                    + "time it is triggered. To enter special character such as 'new line' use CTRL+Enter or Shift+Enter depending on the OS")
            .dependsOn(PROCESSING_STRATEGY, ProcessingStrategy.DEMARCATOR)
            .build();

    static final PropertyDescriptor SEPARATE_BY_KEY = new PropertyDescriptor.Builder()
            .name("Separate By Key")
            .description("When this property is enabled, two messages will only be added to the same FlowFile if both of the Kafka Messages have identical keys.")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("false")
            .dependsOn(MESSAGE_DEMARCATOR)
            .build();

    public static final Relationship SUCCESS = new Relationship.Builder()
            .name("success")
            .description("FlowFiles containing one or more serialized Kafka Records")
            .build();

    public static final Relationship PARSE_FAILURE = new Relationship.Builder()
            .name("parse failure")
            .description("If configured to use a Record Reader, a Kafka message that cannot be parsed using the configured Record Reader will be routed to this relationship")
            .build();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(
            CONNECTION_SERVICE,
            GROUP_ID,
            TOPIC_FORMAT,
            TOPICS,
            AUTO_OFFSET_RESET,
            COMMIT_OFFSETS,
            MAX_UNCOMMITTED_SIZE,
            MAX_UNCOMMITTED_TIME,
            HEADER_NAME_PATTERN,
            HEADER_FORMAT,
            HEADER_ENCODING,
            PROCESSING_STRATEGY,
            HEADER_NAME_PREFIX,
            RECORD_READER,
            RECORD_WRITER,
            OUTPUT_STRATEGY,
            SCHEMA_CONFLICT_RESOLUTION,
            KEY_ATTRIBUTE_ENCODING,
            KEY_FORMAT,
            KEY_RECORD_READER,
            MESSAGE_DEMARCATOR,
            SEPARATE_BY_KEY
    );

    private static final Set<Relationship> SUCCESS_RELATIONSHIP = Set.of(SUCCESS);
    private static final Set<Relationship> SUCCESS_FAILURE_RELATIONSHIPS = Set.of(SUCCESS, PARSE_FAILURE);

    private volatile HeaderValueConverter headerValueConverter;
    private volatile Pattern headerNamePattern;
    private volatile String headerNamePrefix;
    private volatile ProcessingStrategy processingStrategy;
    private volatile KeyEncoding keyEncoding;
    private volatile OutputStrategy outputStrategy;
    private volatile SchemaConflictResolution schemaConflictResolution;
    private volatile KeyFormat keyFormat;
    private volatile boolean commitOffsets;
    private volatile boolean useReader;
    private volatile String brokerUri;
    private volatile PollingContext pollingContext;
    private volatile int maxConsumerCount;
    private volatile boolean maxUncommittedSizeConfigured;
    private volatile long maxUncommittedSize;

    /**
     * Most recent {@link Instant} at which {@link #getBacklog(ProcessContext)} observed the processor caught up.
     * Stamped to {@code Instant.now()} when {@code getBacklog} computes a total lag of zero with
     * {@link Backlog.Precision#EXACT} precision. Preserved across lifecycle stop so a stopped Processor still
     * surfaces "Last caught up" in the UI. {@code null} when the Processor has never observed a caught up state.
     */
    private volatile Instant lastCaughtUpTimestamp;

    private final Queue<KafkaConsumerService> consumerServices = new LinkedBlockingQueue<>();
    private final AtomicInteger activeConsumerCount = new AtomicInteger();

    @Override
    public List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @Override
    public Set<Relationship> getRelationships() {
        return useReader ? SUCCESS_FAILURE_RELATIONSHIPS : SUCCESS_RELATIONSHIP;
    }

    @Override
    public void onPropertyModified(final PropertyDescriptor descriptor, final String oldValue, final String newValue) {
        if (descriptor.equals(RECORD_READER)) {
            useReader = newValue != null;
        }
    }

    private static HeaderValueConverter createHeaderValueConverter(final ProcessContext context) {
        final HeaderFormat headerFormat = context.getProperty(HEADER_FORMAT).asAllowableValue(HeaderFormat.class);
        return switch (headerFormat) {
            case STRING -> {
                final Charset charset = Charset.forName(context.getProperty(HEADER_ENCODING).getValue());
                yield value -> new String(value, charset);
            }
            case HEX -> value -> HexFormat.of().formatHex(value);
        };
    }

    @OnScheduled
    public void onScheduled(final ProcessContext context) {
        pollingContext = createPollingContext(context);
        headerValueConverter = createHeaderValueConverter(context);

        final String headerNamePatternProperty = context.getProperty(HEADER_NAME_PATTERN).getValue();
        if (StringUtils.isNotBlank(headerNamePatternProperty)) {
            headerNamePattern = Pattern.compile(headerNamePatternProperty);
        } else {
            headerNamePattern = null;
        }

        keyEncoding = context.getProperty(KEY_ATTRIBUTE_ENCODING).asAllowableValue(KeyEncoding.class);
        commitOffsets = context.getProperty(COMMIT_OFFSETS).asBoolean();
        processingStrategy = context.getProperty(PROCESSING_STRATEGY).asAllowableValue(ProcessingStrategy.class);

        // Only read HEADER_NAME_PREFIX when PROCESSING_STRATEGY is FLOW_FILE (property dependency)
        headerNamePrefix = processingStrategy == ProcessingStrategy.FLOW_FILE
                ? context.getProperty(HEADER_NAME_PREFIX).getValue()
                : null;
        outputStrategy = processingStrategy == ProcessingStrategy.RECORD ? context.getProperty(OUTPUT_STRATEGY).asAllowableValue(OutputStrategy.class) : null;
        schemaConflictResolution = processingStrategy == ProcessingStrategy.RECORD
                ? context.getProperty(SCHEMA_CONFLICT_RESOLUTION).asAllowableValue(SchemaConflictResolution.class)
                : null;
        keyFormat = (outputStrategy == OutputStrategy.USE_WRAPPER || outputStrategy == OutputStrategy.INJECT_METADATA)
                ? context.getProperty(KEY_FORMAT).asAllowableValue(KeyFormat.class)
                : KeyFormat.BYTE_ARRAY;
        brokerUri = context.getProperty(CONNECTION_SERVICE).asControllerService(KafkaConnectionService.class).getBrokerUri();
        maxConsumerCount = context.getMaxConcurrentTasks();
        activeConsumerCount.set(0);

        final PropertyValue maxUncommittedSizeProperty = context.getProperty(MAX_UNCOMMITTED_SIZE);
        maxUncommittedSizeConfigured = maxUncommittedSizeProperty.isSet();
        if (maxUncommittedSizeConfigured) {
            maxUncommittedSize = maxUncommittedSizeProperty.asDataSize(DataUnit.B).longValue();
        }
    }

    @OnStopped
    public void onStopped() {
        // Ensure that we close all Producer services when stopped
        KafkaConsumerService service;

        while ((service = consumerServices.poll()) != null) {
            close(service, "Processor stopped");
        }
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) {
        final KafkaConsumerService consumerService = getConsumerService(context);
        if (consumerService == null) {
            getLogger().debug("No Kafka Consumer Service available; will yield and return immediately");
            context.yield();
            return;
        }

        final long maxUncommittedMillis = context.getProperty(MAX_UNCOMMITTED_TIME).asTimePeriod(TimeUnit.MILLISECONDS);
        final long stopTime = System.currentTimeMillis() + maxUncommittedMillis;
        final OffsetTracker offsetTracker = new OffsetTracker();
        boolean recordsReceived = false;

        final RebalanceSessionHolder sessionHolder = new RebalanceSessionHolder(session, offsetTracker);
        consumerService.setSessionContext(sessionHolder);

        try {
            while (System.currentTimeMillis() < stopTime) {
                try {
                    final Duration maxWaitDuration = Duration.ofMillis(stopTime - System.currentTimeMillis());
                    if (maxWaitDuration.toMillis() <= 0) {
                        break;
                    }

                    final TopicPartitionScanningIterator consumerRecords = new TopicPartitionScanningIterator(
                            consumerService.poll(maxWaitDuration).iterator(), offsetTracker
                    );
                    if (!consumerRecords.hasNext()) {
                        getLogger().trace("No Kafka Records consumed: {}", pollingContext);
                        // Check if a rebalance occurred during poll - if so, break to commit what we have
                        if (consumerService.hasRevokedPartitions()) {
                            getLogger().debug("Rebalance detected with revoked partitions, breaking to commit session");
                            break;
                        }

                        continue;
                    }

                    recordsReceived = true;
                    processConsumerRecords(context, session, offsetTracker, consumerRecords);
                    recordLag(session, consumerService, consumerRecords.getTopicPartitionSummaries());

                    // Check if a rebalance occurred during poll - if so, break to commit what we have
                    if (consumerService.hasRevokedPartitions()) {
                        getLogger().debug("Rebalance detected with revoked partitions, breaking to commit session");
                        break;
                    }

                    if (maxUncommittedSizeConfigured) {
                        // Stop consuming before reaching Max Uncommitted Time when exceeding Max Uncommitted Size
                        final long totalRecordSize = offsetTracker.getTotalRecordSize();
                        if (totalRecordSize > maxUncommittedSize) {
                            break;
                        }
                    }
                } catch (final Exception e) {
                    getLogger().error("Failed to consume Kafka Records", e);
                    // Metrics recorded based on Processor behavior regardless of exceptions
                    recordConsumption(session, offsetTracker);
                    consumerService.rollback();
                    close(consumerService, "Encountered Exception while consuming or writing out Kafka Records");
                    context.yield();
                    // If there are any FlowFiles already created and transferred, roll them back because we're rolling back offsets and
                    // because we will consume the data again, we don't want to transfer out the FlowFiles.
                    session.rollback();
                    return;
                }
            }

            if (recordsReceived) {
                recordConsumption(session, offsetTracker);
            }

            if (!recordsReceived && !consumerService.hasRevokedPartitions()) {
                getLogger().trace("No Kafka Records consumed, re-queuing consumer");
                consumerServices.offer(consumerService);
                context.yield();
                return;
            }

            // If no records received but we have revoked partitions, we still need to commit their offsets.
            // Note: When a rebalance callback is registered (which is the case in this processor), offsets for
            // revoked partitions are committed synchronously during onPartitionsRevoked(), so hasRevokedPartitions()
            // will return false. This code path exists for backward compatibility when no callback is registered.
            if (!recordsReceived && consumerService.hasRevokedPartitions()) {
                getLogger().debug("No records received but rebalance occurred, committing offsets for revoked partitions");
                try {
                    consumerService.commitOffsetsForRevokedPartitions();
                } catch (final Exception e) {
                    getLogger().warn("Failed to commit offsets for revoked partitions", e);
                }

                consumerServices.offer(consumerService);
                return;
            }

            session.commitAsync(
                () -> commitOffsets(consumerService, offsetTracker, pollingContext, session),
                throwable -> {
                    getLogger().error("Failed to commit session; will roll back any uncommitted records", throwable);
                    rollback(consumerService, offsetTracker, session);
                    context.yield();
                });
        } finally {
            consumerService.setSessionContext(null);
        }
    }

    // Lag recorded for polled partitions that return records
    private void recordLag(final ProcessSession session, final KafkaConsumerService consumerService,
            final Collection<TopicPartitionSummary> topicPartitions) {
        for (final TopicPartitionSummary topicPartition : topicPartitions) {
            final OptionalLong lag = consumerService.currentLag(topicPartition);
            if (lag.isPresent()) {
                session.recordGauge(KafkaMetricName.RECORDS_CONSUMER_LAG.getMetricName(), lag.getAsLong(),
                        topicPartitionAttributes(topicPartition.getTopic(), topicPartition.getPartition()), CommitTiming.NOW);
            }
        }
    }

    private void recordConsumption(final ProcessSession session, final OffsetTracker offsetTracker) {
        for (final Map.Entry<TopicPartitionSummary, Long> entry : offsetTracker.getPartitionRecords().entrySet()) {
            final TopicPartitionSummary topicPartition = entry.getKey();
            session.adjustCounter(KafkaMetricName.RECORDS_CONSUMED.getMetricName(), entry.getValue(),
                    topicPartitionAttributes(topicPartition.getTopic(), topicPartition.getPartition()), CommitTiming.NOW);
        }

        for (final Map.Entry<TopicPartitionSummary, Long> entry : offsetTracker.getPartitionBytes().entrySet()) {
            final TopicPartitionSummary topicPartition = entry.getKey();
            session.adjustCounter(KafkaMetricName.BYTES_CONSUMED.getMetricName(), entry.getValue(),
                    topicPartitionAttributes(topicPartition.getTopic(), topicPartition.getPartition()), CommitTiming.NOW);
        }
    }

    private static Map<String, String> topicPartitionAttributes(final String topic, final int partition) {
        return Map.of(
                KafkaFlowFileAttribute.KAFKA_TOPIC, topic,
                KafkaFlowFileAttribute.KAFKA_PARTITION, Integer.toString(partition)
        );
    }

    /**
     * Reports backlog by querying committed and end offsets for the Processor's consumer group via the
     * connection service's Admin client. The Admin-client path is used regardless of whether any
     * consumers are pooled in {@link #consumerServices} or checked out by a running {@code onTrigger}
     * task: the broker is the source of truth for the consumer group's committed offsets across all
     * assigned partitions, so the reported lag covers the entire group rather than only the partitions
     * owned by whichever consumer instances happen to be idle in this Processor at this moment. This
     * also avoids any per-partition undercount that would occur if some assigned partitions were owned
     * by checked-out consumers and others by pooled consumers. The Admin client does not join the
     * consumer group, so reporting backlog does not trigger a rebalance against running consumers.
     */
    @Override
    public Optional<Backlog> getBacklog(final ProcessContext context) throws BacklogReportingException {
        final KafkaConnectionService connectionService = context.getProperty(CONNECTION_SERVICE).asControllerService(KafkaConnectionService.class);
        if (connectionService == null) {
            // Defensive: the Kafka Connection Service property is required, so the validator
            // would normally have rejected the configuration before reaching this code path.
            return Optional.empty();
        }

        final PollingContext backlogPollingContext = createPollingContext(context);
        try {
            final long totalLag = connectionService.getCommittedOffsetLag(backlogPollingContext);
            return Optional.of(buildBacklog(totalLag));
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BacklogReportingException("Interrupted while determining Kafka backlog", e);
        } catch (final Exception e) {
            throw new BacklogReportingException("Failed to determine Kafka backlog", e);
        }
    }

    private Backlog buildBacklog(final long total) {
        final Backlog.Builder builder = Backlog.builder().precision(Backlog.Precision.EXACT);
        // Always populate the records dimension, including the known-zero case. A populated zero is
        // a positive statement ("the lag is exactly 0 records") that clients can render as "0";
        // omitting the dimension would force clients to render the value as "unknown" alongside the
        // lastCaughtUp timestamp, which is a misleading mixed signal for a caught-up consumer group.
        builder.records(total);
        if (total == 0L) {
            final Instant caughtUpInstant = Instant.now();
            lastCaughtUpTimestamp = caughtUpInstant;
            builder.lastCaughtUp(caughtUpInstant);
        } else {
            final Instant priorCaughtUp = lastCaughtUpTimestamp;
            if (priorCaughtUp != null) {
                builder.lastCaughtUp(priorCaughtUp);
            }
        }

        final Backlog backlog = builder.build();
        getLogger().debug("Computed Kafka backlog records [{}] precision [{}] lastCaughtUp [{}]",
                backlog.getRecordCount(), backlog.getPrecision(), backlog.getLastCaughtUp());
        return backlog;
    }

    private void commitOffsets(final KafkaConsumerService consumerService, final OffsetTracker offsetTracker, final PollingContext pollingContext, final ProcessSession session) {
        try {
            if (commitOffsets) {
                consumerService.commit(offsetTracker.getPollingSummary(pollingContext));

                offsetTracker.getRecordCounts().forEach((topic, count) -> {
                    session.adjustCounter("Records Acknowledged for " + topic, count, true);
                });
            }

            // After successful session commit, also commit offsets for any partitions that were revoked during rebalance.
            // Note: When a rebalance callback is registered, this check will always be false since offsets are
            // committed synchronously during onPartitionsRevoked(). This code path is for backward compatibility.
            if (consumerService.hasRevokedPartitions()) {
                getLogger().debug("Committing offsets for partitions revoked during rebalance");
                consumerService.commitOffsetsForRevokedPartitions();
            }

            consumerServices.offer(consumerService);
            getLogger().debug("Committed offsets for Kafka Consumer Service");
        } catch (final Exception e) {
            getLogger().error("Failed to commit offsets for Kafka Consumer Service; will attempt to rollback to latest committed offsets", e);
            rollback(consumerService, offsetTracker, session);
        }
    }

    private void rollback(final KafkaConsumerService consumerService, final OffsetTracker offsetTracker, final ProcessSession session) {
        if (!consumerService.isClosed()) {
            try {
                // Clear any pending revoked partitions since we're rolling back
                consumerService.clearRevokedPartitions();
                consumerService.rollback();
                consumerServices.offer(consumerService);
                getLogger().debug("Rolled back offsets for Kafka Consumer Service");
            } catch (final Exception e) {
                getLogger().warn("Failed to rollback offsets for Kafka Consumer", e);
                close(consumerService, "Failed to rollback offsets");
            }

            offsetTracker.getRecordCounts().forEach((topic, count) -> {
                session.adjustCounter("Records Rolled Back for " + topic, count, true);
            });
        }
    }

    private void close(final KafkaConsumerService consumerService, final String reason) {
        if (consumerService.isClosed()) {
            getLogger().debug("Asked to close Kafka Consumer Service but consumer already closed");
            return;
        }

        getLogger().info("Closing Kafka Consumer due to: {}", reason);

        try {
            consumerService.close();
            activeConsumerCount.decrementAndGet();
        } catch (final IOException ioe) {
            getLogger().warn("Failed to close Kafka Consumer Service", ioe);
        }
    }

    @Override
    public List<ConfigVerificationResult> verify(final ProcessContext context, final ComponentLog verificationLogger, final Map<String, String> attributes) {
        final List<ConfigVerificationResult> verificationResults = new ArrayList<>();

        final KafkaConnectionService connectionService = context.getProperty(CONNECTION_SERVICE).asControllerService(KafkaConnectionService.class);
        final PollingContext pollingContext = createPollingContext(context, null, AutoOffsetReset.EARLIEST);
        try (final KafkaConsumerService consumerService = connectionService.getConsumerService(pollingContext)) {
            final ConfigVerificationResult partitionVerification = verifyPartitions(consumerService, pollingContext);
            verificationResults.add(partitionVerification);

            final ConfigVerificationResult parsingResult = verifyCanParse(context, consumerService, verificationLogger);
            verificationResults.add(parsingResult);
        } catch (final IOException e) {
            verificationResults.add(new ConfigVerificationResult.Builder()
                .verificationStepName("Communicate with Kafka Broker")
                .outcome(Outcome.FAILED)
                .explanation("There was an I/O failure when communicating with Kafka: " + e)
                .build());
        }

        return verificationResults;
    }

    private ConfigVerificationResult verifyPartitions(final KafkaConsumerService consumerService, final PollingContext pollingContext) {
        final ConfigVerificationResult.Builder partitionVerification = new ConfigVerificationResult.Builder()
            .verificationStepName("Verify Topic Partitions");

        try {
            final List<PartitionState> partitionStates = consumerService.getPartitionStates();
            partitionVerification
                .outcome(ConfigVerificationResult.Outcome.SUCCESSFUL)
                .explanation(String.format("Found [%d] partitions for Topics %s", partitionStates.size(), pollingContext.getTopics()));
        } catch (final Exception e) {
            getLogger().error("Topics {} Partition verification failed", pollingContext.getTopics(), e);
            partitionVerification
                .outcome(ConfigVerificationResult.Outcome.FAILED)
                .explanation(String.format("Topics %s Partition access failed: %s", pollingContext.getTopics(), e));
        }

        return partitionVerification.build();
    }

    private ConfigVerificationResult verifyCanParse(final ProcessContext context, final KafkaConsumerService consumerService, final ComponentLog verificationLogger) {
        final Iterable<ByteRecord> records = consumerService.poll(Duration.ofSeconds(60));
        final ProcessingStrategy processingStrategy = context.getProperty(PROCESSING_STRATEGY).asAllowableValue(ProcessingStrategy.class);
        if (processingStrategy != ProcessingStrategy.RECORD) {
            return new ConfigVerificationResult.Builder()
                .verificationStepName("Parse Records")
                .outcome(Outcome.SKIPPED)
                .explanation("Processing Strategy is set to " + processingStrategy.getValue() + " so skipping record parsing verification")
                .build();
        }

        final RecordReaderFactory readerFactory = context.getProperty(RECORD_READER).asControllerService(RecordReaderFactory.class);
        int recordIndex = 0;
        int parsedRecords = 0;
        int skippedTombstones = 0;
        for (final ByteRecord byteRecord : records) {
            recordIndex++;
            if (byteRecord.isTombstone()) {
                skippedTombstones++;
                continue;
            }

            final Map<String, String> recordAttributes = KafkaUtils.toAttributes(
                byteRecord, keyEncoding, headerNamePattern, headerValueConverter, commitOffsets);

            try (final InputStream inputStream = new ByteArrayInputStream(byteRecord.getValue());
                 final RecordReader reader = readerFactory.createRecordReader(recordAttributes, inputStream, byteRecord.getValue().length, verificationLogger)) {

                while (reader.nextRecord() != null) {
                }
            } catch (final Exception e) {
                return new ConfigVerificationResult.Builder()
                    .verificationStepName("Parse Records")
                    .outcome(Outcome.FAILED)
                    .explanation("Failed to parse Record number " + recordIndex + ": " + e)
                    .build();
            }

            parsedRecords++;
        }

        if (parsedRecords == 0) {
            final String explanation = skippedTombstones == 0
                    ? "No records were received to parse"
                    : "No records were parsed (skipped " + skippedTombstones + " tombstones)";
            return new ConfigVerificationResult.Builder()
                .verificationStepName("Parse Records")
                .outcome(Outcome.SKIPPED)
                .explanation(explanation)
                .build();
        }

        final String explanation = skippedTombstones == 0
                ? "Successfully parsed " + parsedRecords + " records"
                : "Successfully parsed " + parsedRecords + " records (skipped " + skippedTombstones + " tombstones)";
        return new ConfigVerificationResult.Builder()
            .verificationStepName("Parse Records")
            .outcome(Outcome.SUCCESSFUL)
            .explanation(explanation)
            .build();
    }

    @ConnectorMethod(
        name = "sampleTopics",
        description = "Returns a list of sample data from the topics that would be consumed by this processor."
    )
    public List<byte[]> sampleTopics(final ProcessContext context) throws IOException {
        final KafkaConnectionService connectionService = context.getProperty(CONNECTION_SERVICE).asControllerService(KafkaConnectionService.class);
        final PollingContext pollingContext = createPollingContext(context, "nifi-validation-" + System.currentTimeMillis(), AutoOffsetReset.EARLIEST);
        try (final KafkaConsumerService consumerService = connectionService.getConsumerService(pollingContext)) {
            final Iterable<ByteRecord> records = consumerService.poll(Duration.ofSeconds(60));
            final List<byte[]> samples = new ArrayList<>();
            for (final ByteRecord record : records) {
                samples.add(record.getValue());
                if (samples.size() >= 10) {
                    break;
                }
            }

            return samples;
        }
    }

    private KafkaConsumerService getConsumerService(final ProcessContext context) {
        final KafkaConsumerService consumerService = consumerServices.poll();
        if (consumerService != null) {
            return consumerService;
        }

        final int activeCount = activeConsumerCount.incrementAndGet();
        if (activeCount > getMaxConsumerCount()) {
            getLogger().trace("No Kafka Consumer Service available; have already reached max count of {} so will not create a new one", getMaxConsumerCount());
            activeConsumerCount.decrementAndGet();
            return null;
        }

        getLogger().info("No Kafka Consumer Service available; creating a new one. Active count: {}", activeCount);
        final KafkaConnectionService connectionService = context.getProperty(CONNECTION_SERVICE).asControllerService(KafkaConnectionService.class);
        final KafkaConsumerService newService;
        try {
            newService = connectionService.getConsumerService(pollingContext);
        } catch (final RuntimeException e) {
            getLogger().error("Failed to create Kafka Consumer Service", e);
            activeConsumerCount.decrementAndGet();
            return null;
        }

        newService.setRebalanceCallback(createRebalanceCallback());
        return newService;
    }

    private RebalanceCallback createRebalanceCallback() {
        return new RebalanceCallback() {
            @Override
            public void onPartitionsRevoked(final Collection<PartitionState> revokedPartitions, final SessionContext sessionContext) {
                if (sessionContext == null) {
                    getLogger().debug("No session context during rebalance callback, nothing to commit");
                    return;
                }

                final RebalanceSessionHolder holder = (RebalanceSessionHolder) sessionContext;
                final ProcessSession session = holder.session;
                final OffsetTracker offsetTracker = holder.offsetTracker;

                getLogger().info("Rebalance callback invoked for {} revoked partitions, committing session synchronously",
                        revokedPartitions.size());

                try {
                    session.commit();
                    getLogger().debug("Session committed successfully during rebalance callback");

                    if (offsetTracker != null) {
                        recordConsumption(session, offsetTracker);
                        offsetTracker.getRecordCounts().forEach((topic, count) -> {
                            session.adjustCounter("Records Acknowledged for " + topic, count, true);
                        });
                        offsetTracker.clear();
                    }
                } catch (final Exception e) {
                    getLogger().error("Failed to commit session during rebalance callback", e);
                    throw new RuntimeException("Failed to commit session during rebalance", e);
                }
            }
        };
    }

    private int getMaxConsumerCount() {
        return maxConsumerCount;
    }

    private void processConsumerRecords(final ProcessContext context, final ProcessSession session, final OffsetTracker offsetTracker,
            final Iterator<ByteRecord> consumerRecords) {
        switch (processingStrategy) {
            case RECORD -> processInputRecords(context, session, offsetTracker, consumerRecords);
            case FLOW_FILE -> processInputFlowFile(session, offsetTracker, consumerRecords);
            case DEMARCATOR -> {
                final Iterator<ByteRecord> demarcatedRecords = transformDemarcator(context, consumerRecords);
                processInputFlowFile(session, offsetTracker, demarcatedRecords);
            }
        }
    }

    private Iterator<ByteRecord> transformDemarcator(final ProcessContext context, final Iterator<ByteRecord> consumerRecords) {
        final String demarcatorValue = context.getProperty(MESSAGE_DEMARCATOR).getValue();
        if (demarcatorValue == null) {
            return consumerRecords;
        }

        final byte[] demarcator = demarcatorValue.getBytes(StandardCharsets.UTF_8);
        final boolean separateByKey = context.getProperty(SEPARATE_BY_KEY).asBoolean();
        return new ByteRecordBundler(demarcator, separateByKey, keyEncoding, headerNamePattern, headerValueConverter, commitOffsets).bundle(consumerRecords);
    }

    private void processInputRecords(final ProcessContext context, final ProcessSession session, final OffsetTracker offsetTracker, final Iterator<ByteRecord> consumerRecords) {
        final RecordReaderFactory readerFactory = context.getProperty(RECORD_READER).asControllerService(RecordReaderFactory.class);
        final RecordSetWriterFactory writerFactory = context.getProperty(RECORD_WRITER).asControllerService(RecordSetWriterFactory.class);

        final RecordGroupingStrategy recordGroupingStrategy = switch (schemaConflictResolution) {
            case CONTINUE_WITH_MERGED_SCHEMA -> new MergeSchemaGrouping(writerFactory, getLogger(), brokerUri, commitOffsets);
            case CREATE_NEW_FLOWFILE -> new CreateNewFlowFileGrouping(writerFactory, getLogger(), brokerUri, commitOffsets);
        };

        final KafkaMessageConverter converter;
        if (outputStrategy == OutputStrategy.USE_VALUE) {
            converter = new RecordStreamKafkaMessageConverter(readerFactory, writerFactory, headerValueConverter, headerNamePattern,
                    keyEncoding, commitOffsets, offsetTracker, getLogger(), brokerUri, recordGroupingStrategy);
        } else if (outputStrategy == OutputStrategy.INJECT_OFFSET) {
            converter = new InjectOffsetRecordStreamKafkaMessageConverter(
                    readerFactory,
                    writerFactory,
                    headerValueConverter,
                    headerNamePattern,
                    keyEncoding,
                    commitOffsets,
                    offsetTracker,
                    getLogger(),
                    brokerUri,
                    recordGroupingStrategy
            );
        } else {
            final RecordReaderFactory keyReaderFactory = keyFormat == KeyFormat.RECORD
                ? context.getProperty(KEY_RECORD_READER).asControllerService(RecordReaderFactory.class) : null;

            converter = new WrapperRecordStreamKafkaMessageConverter(readerFactory, writerFactory, keyReaderFactory,
                headerValueConverter, headerNamePattern, keyFormat, keyEncoding, commitOffsets, offsetTracker, getLogger(), brokerUri, outputStrategy,
                recordGroupingStrategy);
        }

        converter.toFlowFiles(session, consumerRecords);
    }

    private void processInputFlowFile(final ProcessSession session, final OffsetTracker offsetTracker, final Iterator<ByteRecord> consumerRecords) {
        final KafkaMessageConverter converter = new FlowFileStreamKafkaMessageConverter(
            headerValueConverter, headerNamePattern, headerNamePrefix, keyEncoding, commitOffsets, offsetTracker, brokerUri);
        converter.toFlowFiles(session, consumerRecords);
    }

    private PollingContext createPollingContext(final ProcessContext context) {
        final String groupId = context.getProperty(GROUP_ID).getValue();
        final String offsetReset = context.getProperty(AUTO_OFFSET_RESET).getValue();
        final AutoOffsetReset autoOffsetReset = AutoOffsetReset.valueOf(offsetReset.toUpperCase());
        return createPollingContext(context, groupId, autoOffsetReset);
    }

    private PollingContext createPollingContext(final ProcessContext context, final String groupId, final AutoOffsetReset autoOffsetReset) {
        final String topics = context.getProperty(TOPICS).evaluateAttributeExpressions().getValue();
        final String topicFormat = context.getProperty(TOPIC_FORMAT).getValue();

        final PollingContext pollingContext;
        if (topicFormat.equals(TOPIC_PATTERN.getValue())) {
            final Pattern topicPattern = Pattern.compile(topics.trim());
            pollingContext = new PollingContext(groupId, topicPattern, autoOffsetReset);
        } else if (topicFormat.equals(TOPIC_NAME.getValue())) {
            final Collection<String> topicList = KafkaUtils.toTopicList(topics);
            pollingContext = new PollingContext(groupId, topicList, autoOffsetReset);
        } else {
            throw new ProcessException(String.format("Topic Format [%s] not supported", topicFormat));
        }

        return pollingContext;
    }

    static class TopicPartitionScanningIterator implements Iterator<ByteRecord> {
        private final Iterator<ByteRecord> iterator;
        private final OffsetTracker offsetTracker;
        private final Set<TopicPartitionSummary> topicPartitionSummaries = new HashSet<>();
        private TopicPartitionSummary lastTopicPartition;

        TopicPartitionScanningIterator(final Iterator<ByteRecord> iterator, final OffsetTracker offsetTracker) {
            this.iterator = iterator;
            this.offsetTracker = offsetTracker;
        }

        @Override
        public boolean hasNext() {
            return iterator.hasNext();
        }

        @Override
        public ByteRecord next() {
            final ByteRecord record = iterator.next();
            final TopicPartitionSummary topicPartition = topicPartition(record);
            offsetTracker.recordConsumed(topicPartition, record.getBundledCount(), consumedBytes(record));
            return record;
        }

        public Set<TopicPartitionSummary> getTopicPartitionSummaries() {
            return topicPartitionSummaries;
        }

        private TopicPartitionSummary topicPartition(final ByteRecord record) {
            if (isNewTopicPartition(record)) {
                final TopicPartitionSummary summary = new TopicPartitionSummary(record.getTopic(), record.getPartition());
                topicPartitionSummaries.add(summary);
                lastTopicPartition = summary;
            }

            return lastTopicPartition;
        }

        private boolean isNewTopicPartition(final ByteRecord record) {
            return lastTopicPartition == null
                    || !lastTopicPartition.getTopic().equals(record.getTopic())
                    || lastTopicPartition.getPartition() != record.getPartition();
        }

        private static long consumedBytes(final ByteRecord record) {
            long recordSize = record.getValue().length;
            final Optional<byte[]> key = record.getKey();
            if (key.isPresent()) {
                recordSize += key.get().length;
            }

            return recordSize;
        }
    }

    private static class RebalanceSessionHolder implements SessionContext {
        private final ProcessSession session;
        private final OffsetTracker offsetTracker;

        RebalanceSessionHolder(final ProcessSession session, final OffsetTracker offsetTracker) {
            this.session = session;
            this.offsetTracker = offsetTracker;
        }
    }
}
