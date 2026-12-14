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
package org.apache.nifi.kafka.processors.consumer;

import org.apache.nifi.kafka.service.api.common.OffsetSummary;
import org.apache.nifi.kafka.service.api.common.TopicPartitionSummary;
import org.apache.nifi.kafka.service.api.consumer.PollingContext;
import org.apache.nifi.kafka.service.api.consumer.PollingSummary;
import org.apache.nifi.kafka.service.api.record.ByteRecord;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

public class OffsetTracker {
    private final Map<TopicPartitionSummary, OffsetSummary> offsets = new HashMap<>();
    private final Map<String, Long> recordCounts = new HashMap<>();
    private final Map<TopicPartitionSummary, Long> partitionRecords = new HashMap<>();
    private final Map<TopicPartitionSummary, Long> partitionBytes = new HashMap<>();
    private final AtomicLong totalRecordSize = new AtomicLong();

    public void update(final ByteRecord consumerRecord) {
        final TopicPartitionSummary topicPartitionSummary = new TopicPartitionSummary(consumerRecord.getTopic(), consumerRecord.getPartition());
        final long lastOffset = consumerRecord.getLastOffset();
        final OffsetSummary offsetSummary = offsets.computeIfAbsent(topicPartitionSummary, (summary) -> new OffsetSummary(lastOffset));
        // Bundles for the same partition can arrive in any order, so keep the highest offset
        offsetSummary.setOffset(Math.max(offsetSummary.getOffset(), lastOffset));

        final long bundledCount = consumerRecord.getBundledCount();
        recordCounts.merge(consumerRecord.getTopic(), bundledCount, Long::sum);

        long recordSize = consumerRecord.getValue().length;
        final Optional<byte[]> key = consumerRecord.getKey();
        if (key.isPresent()) {
            recordSize += key.get().length;
        }

        totalRecordSize.addAndGet(recordSize);
    }

    public void recordConsumed(final TopicPartitionSummary topicPartition, final long records, final long bytes) {
        partitionRecords.merge(topicPartition, records, Long::sum);
        partitionBytes.merge(topicPartition, bytes, Long::sum);
    }

    public long getTotalRecordSize() {
        return totalRecordSize.get();
    }

    public Map<String, Long> getRecordCounts() {
        return recordCounts;
    }

    public Map<TopicPartitionSummary, Long> getPartitionRecords() {
        return partitionRecords;
    }

    public Map<TopicPartitionSummary, Long> getPartitionBytes() {
        return partitionBytes;
    }

    public PollingSummary getPollingSummary(final PollingContext pollingContext) {
        final PollingSummary pollingSummary;
        if (pollingContext.getTopicPattern().isPresent()) {
            pollingSummary = new PollingSummary(pollingContext.getGroupId(), pollingContext.getTopicPattern().get(),
                    pollingContext.getAutoOffsetReset(), offsets);
        } else {
            pollingSummary = new PollingSummary(pollingContext.getGroupId(), pollingContext.getTopics(),
                    pollingContext.getAutoOffsetReset(), offsets);
        }
        return pollingSummary;
    }

    public void clear() {
        offsets.clear();
        recordCounts.clear();
        partitionRecords.clear();
        partitionBytes.clear();
        totalRecordSize.set(0);
    }
}
