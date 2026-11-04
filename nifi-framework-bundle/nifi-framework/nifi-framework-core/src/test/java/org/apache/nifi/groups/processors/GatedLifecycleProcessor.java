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

package org.apache.nifi.groups.processors;

import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.annotation.lifecycle.OnUnscheduled;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.exception.ProcessException;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Processor whose {@code @OnScheduled} and {@code @OnUnscheduled} methods can be held open by a test. A Stateless Group creates its own
 * copy of each Processor, so gates are registered by Processor identifier rather than on an instance. Each gate is consumed by the first
 * instance that reaches it, which allows a test to hold exactly one lifecycle invocation.
 */
public class GatedLifecycleProcessor extends AbstractProcessor {
    private static final long MAX_HOLD_MINUTES = 1;

    private static final Map<String, LifecycleGate> SCHEDULED_GATES = new ConcurrentHashMap<>();
    private static final Map<String, LifecycleGate> UNSCHEDULED_GATES = new ConcurrentHashMap<>();

    public static LifecycleGate holdOnScheduled(final String processorId) {
        final LifecycleGate gate = new LifecycleGate();
        SCHEDULED_GATES.put(processorId, gate);
        return gate;
    }

    public static LifecycleGate holdOnUnscheduled(final String processorId) {
        final LifecycleGate gate = new LifecycleGate();
        UNSCHEDULED_GATES.put(processorId, gate);
        return gate;
    }

    public static void releaseAll() {
        SCHEDULED_GATES.values().forEach(LifecycleGate::release);
        UNSCHEDULED_GATES.values().forEach(LifecycleGate::release);
        SCHEDULED_GATES.clear();
        UNSCHEDULED_GATES.clear();
    }

    @OnScheduled
    public void onScheduled() throws InterruptedException {
        final LifecycleGate gate = SCHEDULED_GATES.remove(getIdentifier());
        if (gate != null) {
            gate.pass();
        }
    }

    @OnUnscheduled
    public void onUnscheduled() throws InterruptedException {
        final LifecycleGate gate = UNSCHEDULED_GATES.remove(getIdentifier());
        if (gate != null) {
            gate.pass();
        }
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
    }

    public static final class LifecycleGate {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        public boolean awaitEntered(final long timeout, final TimeUnit unit) throws InterruptedException {
            return entered.await(timeout, unit);
        }

        public void release() {
            released.countDown();
        }

        private void pass() throws InterruptedException {
            entered.countDown();
            released.await(MAX_HOLD_MINUTES, TimeUnit.MINUTES);
        }
    }
}
