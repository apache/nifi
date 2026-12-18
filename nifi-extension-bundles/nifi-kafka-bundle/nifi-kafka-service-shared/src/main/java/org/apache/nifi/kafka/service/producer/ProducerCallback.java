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
package org.apache.nifi.kafka.service.producer;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TransactionAbortedException;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.kafka.service.api.producer.FlowFileResult;
import org.apache.nifi.kafka.service.api.producer.ProducerRecordMetadata;
import org.apache.nifi.kafka.shared.util.Notifier;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

public class ProducerCallback implements Callback {
    private final AtomicLong sentCount;
    private final AtomicLong acknowledgedCount;
    private final AtomicLong failedCount;
    private final FlowFile flowFile;
    private final List<ProducerRecordMetadata> metadatas;
    private final List<Exception> exceptions;
    private final Notifier notifier;
    private final Map<String, Long> countsPerTopic = new HashMap<>();
    private final Map<String, Callback> topicCallbacks = new HashMap<>();
    private final AtomicReference<Set<String>> failedTopics = new AtomicReference<>();

    public List<Exception> getExceptions() {
        return exceptions;
    }

    public boolean isFailure() {
        return !exceptions.isEmpty();
    }

    public ProducerCallback(final FlowFile flowFile) {
        this.sentCount = new AtomicLong(0L);
        this.acknowledgedCount = new AtomicLong(0L);
        this.failedCount = new AtomicLong(0L);
        this.flowFile = flowFile;
        this.metadatas = new ArrayList<>();
        this.exceptions = new ArrayList<>();
        this.notifier = new Notifier();
    }

    public long send(final String topic) {
        countsPerTopic.put(topic, countsPerTopic.getOrDefault(topic, 0L) + 1);
        return sentCount.incrementAndGet();
    }

    public void recordFailure(final String topic) {
        if (topic != null) {
            Set<String> topics = failedTopics.get();
            if (topics == null) {
                final Set<String> newSet = ConcurrentHashMap.newKeySet();
                topics = failedTopics.compareAndSet(null, newSet) ? newSet : failedTopics.get();
            }
            topics.add(topic);
        }
    }

    public Callback forTopic(final String topic) {
        if (topic == null) {
            return this;
        }
        return topicCallbacks.computeIfAbsent(topic, t -> (metadata, exception) -> {
            if (exception != null && !isTransactionAbortException(exception)) {
                recordFailure(t);
            }
            onCompletion(metadata, exception);
        });
    }

    private static boolean isTransactionAbortException(final Exception exception) {
        if (exception instanceof TransactionAbortedException) {
            return true;
        }
        final String message = exception.getMessage();
        return message != null && message.contains("Aborting incomplete transaction");
    }

    @Override
    public void onCompletion(final RecordMetadata metadata, final Exception exception) {
        if (exception == null) {
            acknowledgedCount.addAndGet(1L);
            metadatas.add(toProducerRecordMetadata(metadata));
        } else {
            failedCount.addAndGet(1L);
            exceptions.add(exception);
        }

        notifier.notifyWaiter();
    }

    private static ProducerRecordMetadata toProducerRecordMetadata(final RecordMetadata m) {
        return new ProducerRecordMetadata(m.topic(), m.partition(), m.offset(), m.timestamp());
    }

    public FlowFileResult waitComplete(final long maxAckWaitMillis) {
        final Supplier<Boolean> conditionComplete = () -> ((acknowledgedCount.get() + failedCount.get()) == sentCount.get());
        notifier.waitForCondition(conditionComplete, maxAckWaitMillis);
        return new FlowFileResult(flowFile, sentCount.get(), countsPerTopic, metadatas, exceptions, getFailedTopics());
    }

    public FlowFileResult toFailureResult() {
        return new FlowFileResult(flowFile, sentCount.get(), countsPerTopic, metadatas, exceptions, getFailedTopics());
    }

    private Set<String> getFailedTopics() {
        final Set<String> topics = failedTopics.get();
        return topics == null ? Collections.emptySet() : topics;
    }
}
