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
package org.apache.nifi.reporting.util.metrics;

import jakarta.json.JsonBuilderFactory;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonValue;
import org.apache.nifi.controller.status.ProcessGroupStatus;
import org.apache.nifi.controller.status.ProcessorStatus;
import org.apache.nifi.metrics.jvm.JvmMetrics;
import org.apache.nifi.processor.DataUnit;
import org.apache.nifi.reporting.util.metrics.api.MetricFields;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * A service used to produce key/value metrics based on a given input.
 */
public class MetricsService {

    /**
     * Generates a Map of metrics for a ProcessGroupStatus instance.
     *
     * @param status a ProcessGroupStatus to get metrics from
     * @param appendPgId if true, the process group ID will be appended at the end of the metric name
     * @return a map of metrics for the given status
     */
    public Map<String, String> getMetrics(ProcessGroupStatus status, boolean appendPgId) {
        final Map<String, String> metrics = new HashMap<>();

        Map<String, Long> longMetrics = getLongMetrics(status, appendPgId);
        for (Map.Entry<String, Long> entry : longMetrics.entrySet()) {
            metrics.put(entry.getKey(), String.valueOf(entry.getValue()));
        }

        Map<String, Integer> integerMetrics = getIntegerMetrics(status, appendPgId);
        for (Map.Entry<String, Integer> entry: integerMetrics.entrySet()) {
            metrics.put(entry.getKey(), String.valueOf(entry.getValue()));
        }

        return metrics;
    }

    private Map<String, Integer> getIntegerMetrics(ProcessGroupStatus status, boolean appendPgId) {
        final Map<String, Integer> metrics = new HashMap<>();
        metrics.put(appendPgId(MetricNames.FLOW_FILES_RECEIVED, status, appendPgId), status.getFlowFilesReceived());
        metrics.put(appendPgId(MetricNames.FLOW_FILES_SENT, status, appendPgId), status.getFlowFilesSent());
        metrics.put(appendPgId(MetricNames.FLOW_FILES_QUEUED, status, appendPgId), status.getQueuedCount());
        metrics.put(appendPgId(MetricNames.ACTIVE_THREADS, status, appendPgId), status.getActiveThreadCount());
        return metrics;
    }

    private Map<String, Long> getLongMetrics(ProcessGroupStatus status, boolean appendPgId) {
        final Map<String, Long> metrics = new HashMap<>();
        metrics.put(appendPgId(MetricNames.BYTES_RECEIVED, status, appendPgId), status.getBytesReceived());
        metrics.put(appendPgId(MetricNames.BYTES_SENT, status, appendPgId), status.getBytesSent());
        metrics.put(appendPgId(MetricNames.BYTES_QUEUED, status, appendPgId), status.getQueuedContentSize());
        metrics.put(appendPgId(MetricNames.BYTES_READ, status, appendPgId), status.getBytesRead());
        metrics.put(appendPgId(MetricNames.BYTES_WRITTEN, status, appendPgId), status.getBytesWritten());

        final long durationNanos = calculateProcessingNanos(status);
        metrics.put(appendPgId(MetricNames.TOTAL_TASK_DURATION_NANOS, status, appendPgId), durationNanos);

        final long durationSeconds = TimeUnit.SECONDS.convert(durationNanos, TimeUnit.NANOSECONDS);
        metrics.put(appendPgId(MetricNames.TOTAL_TASK_DURATION_SECONDS, status, appendPgId), durationSeconds);

        return metrics;
    }

    /**
     * Generates a Map of metrics for VirtualMachineMetrics.
     *
     * @param virtualMachineMetrics a VirtualMachineMetrics instance to get metrics from
     * @return a map of metrics from the given VirtualMachineStatus
     */
    public Map<String, String> getMetrics(JvmMetrics virtualMachineMetrics) {
        final Map<String, String> metrics = new HashMap<>();

        Map<String, Integer> integerMetrics = getIntegerMetrics(virtualMachineMetrics);
        for (Map.Entry<String, Integer> entry : integerMetrics.entrySet()) {
            metrics.put(entry.getKey(), String.valueOf(entry.getValue()));
        }

        Map<String, Long> longMetrics = getLongMetrics(virtualMachineMetrics);
        for (Map.Entry<String, Long> entry : longMetrics.entrySet()) {
            metrics.put(entry.getKey(), String.valueOf(entry.getValue()));
        }

        Map<String, Double> doubleMetrics = getDoubleMetrics(virtualMachineMetrics);
        for (Map.Entry<String, Double> entry : doubleMetrics.entrySet()) {
            metrics.put(entry.getKey(), String.valueOf(entry.getValue()));
        }

        return metrics;
    }

    // calculates the total processing time of all processors in nanos
    protected long calculateProcessingNanos(final ProcessGroupStatus status) {
        long nanos = 0L;

        for (final ProcessorStatus procStats : status.getProcessorStatus()) {
            nanos += procStats.getProcessingNanos();
        }

        for (final ProcessGroupStatus childGroupStatus : status.getProcessGroupStatus()) {
            nanos += calculateProcessingNanos(childGroupStatus);
        }

        return nanos;
    }

    // append the process group ID if necessary
    private String appendPgId(String name, ProcessGroupStatus status, boolean appendPgId) {
        if (appendPgId) {
            return name + MetricNames.METRIC_NAME_SEPARATOR + status.getId();
        } else {
            return name;
        }
    }

    private Map<String, Double> getDoubleMetrics(JvmMetrics virtualMachineMetrics) {
        final Map<String, Double> metrics = new HashMap<>();
        metrics.put(MetricNames.JVM_HEAP_USED, virtualMachineMetrics.heapUsed(DataUnit.B));
        metrics.put(MetricNames.JVM_HEAP_USAGE, virtualMachineMetrics.heapUsage());
        metrics.put(MetricNames.JVM_NON_HEAP_USAGE, virtualMachineMetrics.nonHeapUsage());
        double fileDescriptorUsage = virtualMachineMetrics.fileDescriptorUsage();

        if (Double.isNaN(fileDescriptorUsage)) {
            fileDescriptorUsage = -1.0;
        }

        metrics.put(MetricNames.JVM_FILE_DESCRIPTOR_USAGE, fileDescriptorUsage);
        return metrics;
    }

    private Map<String, Long> getLongMetrics(JvmMetrics virtualMachineMetrics) {
        final Map<String, Long> metrics = new HashMap<>();
        metrics.put(MetricNames.JVM_UPTIME, virtualMachineMetrics.uptime());

        for (Map.Entry<String, JvmMetrics.GarbageCollectorStats> entry : virtualMachineMetrics.garbageCollectors().entrySet()) {
            final String gcName = entry.getKey().replace(" ", "");
            final long runs = entry.getValue().getRuns();
            final long timeMS = entry.getValue().getTime(TimeUnit.MILLISECONDS);
            metrics.put(MetricNames.JVM_GC_RUNS + "." + gcName, runs);
            metrics.put(MetricNames.JVM_GC_TIME + "." + gcName, timeMS);
        }

        return metrics;
    }

    private Map<String, Integer> getIntegerMetrics(JvmMetrics virtualMachineMetrics) {
        final Map<String, Integer> metrics = new HashMap<>();
        metrics.put(MetricNames.JVM_DAEMON_THREAD_COUNT, virtualMachineMetrics.daemonThreadCount());
        metrics.put(MetricNames.JVM_THREAD_COUNT, virtualMachineMetrics.threadCount());

        for (Map.Entry<Thread.State, Double> entry : virtualMachineMetrics.threadStatePercentages().entrySet()) {
            final int normalizedValue = (int) (100 * (entry.getValue() == null ? 0 : entry.getValue()));
            switch (entry.getKey()) {
                case BLOCKED:
                    metrics.put(MetricNames.JVM_THREAD_STATES_BLOCKED, normalizedValue);
                    break;
                case RUNNABLE:
                    metrics.put(MetricNames.JVM_THREAD_STATES_RUNNABLE, normalizedValue);
                    break;
                case TERMINATED:
                    metrics.put(MetricNames.JVM_THREAD_STATES_TERMINATED, normalizedValue);
                    break;
                case TIMED_WAITING:
                    metrics.put(MetricNames.JVM_THREAD_STATES_TIMED_WAITING, normalizedValue);
                    break;
                default:
                    break;
            }
        }

        return metrics;
    }

    private boolean addEmptyValue(Map<String, ?> metricsMap, String metricskey, JsonObjectBuilder objectBuilder, boolean allowNullValues) {
        if (metricsMap.get(metricskey) == null) {
            if (allowNullValues) {
                objectBuilder.add(metricskey, JsonValue.NULL);
            }
            return true;
        }
        return false;
    }

    public JsonObject getMetrics(JsonBuilderFactory factory, ProcessGroupStatus status, JvmMetrics virtualMachineMetrics,
            String applicationId, String id, String hostname, long currentTimeMillis, int availableProcessors, double systemLoad, boolean allowNullValues) {
        JsonObjectBuilder objectBuilder = factory.createObjectBuilder()
                .add(MetricFields.APP_ID, applicationId)
                .add(MetricFields.HOSTNAME, hostname)
                .add(MetricFields.INSTANCE_ID, status.getId())
                .add(MetricFields.TIMESTAMP, currentTimeMillis);

        objectBuilder
            .add(MetricNames.CORES, availableProcessors)
            .add(MetricNames.LOAD1MN, systemLoad);

        Map<String, Integer> integerMetrics = getIntegerMetrics(virtualMachineMetrics);
        for (Map.Entry<String, Integer> entry: integerMetrics.entrySet()) {
            if (!addEmptyValue(integerMetrics, entry.getKey(), objectBuilder, allowNullValues)) {
                objectBuilder.add(entry.getKey().replaceAll("\\.", ""), entry.getValue());
            }
        }

        Map<String, Long> longMetrics = getLongMetrics(virtualMachineMetrics);
        for (Map.Entry<String, Long> entry : longMetrics.entrySet()) {
            if (!addEmptyValue(longMetrics, entry.getKey(), objectBuilder, allowNullValues)) {
                objectBuilder.add(entry.getKey().replaceAll("\\.", ""), entry.getValue());
            }
        }

        Map<String, Double> doubleMetrics = getDoubleMetrics(virtualMachineMetrics);

        for (Map.Entry<String, Double> entry : doubleMetrics.entrySet()) {
            if (!addEmptyValue(doubleMetrics, entry.getKey(), objectBuilder, allowNullValues)) {
                objectBuilder.add(entry.getKey().replaceAll("\\.", ""), entry.getValue());
            }
        }

        Map<String, Long> longPgMetrics = getLongMetrics(status, false);
        for (Map.Entry<String, Long> entry : longPgMetrics.entrySet()) {
            if (!addEmptyValue(longPgMetrics, entry.getKey(), objectBuilder, allowNullValues)) {
                objectBuilder.add(entry.getKey(), entry.getValue());
            }
        }

        Map<String, Integer> integerPgMetrics = getIntegerMetrics(status, false);
        for (Map.Entry<String, Integer> entry : integerPgMetrics.entrySet()) {
            if (!addEmptyValue(integerPgMetrics, entry.getKey(), objectBuilder, allowNullValues)) {
                objectBuilder.add(entry.getKey(), entry.getValue());
            }
        }

        return objectBuilder.build();
    }

}
