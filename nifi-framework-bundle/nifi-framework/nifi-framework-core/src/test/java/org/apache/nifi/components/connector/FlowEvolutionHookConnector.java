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

package org.apache.nifi.components.connector;

import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.connector.components.FlowContext;
import org.apache.nifi.flow.Bundle;
import org.apache.nifi.flow.VersionedExternalFlow;
import org.apache.nifi.flow.VersionedParameterContext;
import org.apache.nifi.flow.VersionedProcessGroup;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Connector that counts its flow evolution hook, update preparation, apply and start calls. The hook can return a future
 * that never completes, and apply and start can each fail a given number of times. The active flow can carry a parameter
 * context or fail. The pre-upgrade flow is the configured flow, or none.
 */
public class FlowEvolutionHookConnector extends AbstractConnector {

    volatile FlowEvolutionContext context;
    volatile Bundle preUpgradeBundle;
    volatile int hookCalls;
    volatile int prepareCalls;
    volatile int applyCalls;
    volatile boolean leaveFutureIncomplete;
    volatile CompletableFuture<Void> evolutionFuture;
    // When set, the hook waits for this latch after publishing its future and before returning it
    volatile CountDownLatch hookReturnAllowed;
    volatile int remainingApplyFailures;
    volatile int remainingStartFailures;
    volatile boolean failStepConfigured;
    volatile VersionedParameterContext activeFlowParameterContext;
    volatile boolean failActiveFlow;
    volatile VersionedExternalFlow preUpgradeFlow;
    volatile FlowContext preUpgradeFlowContext;
    volatile boolean failPreUpgradeFlow;
    volatile List<ConfigurationStep> configurationSteps = List.of();
    final AtomicInteger startCalls = new AtomicInteger();
    final CountDownLatch hookEntered = new CountDownLatch(1);
    final CountDownLatch evolutionFuturePublished = new CountDownLatch(1);

    @Override
    public VersionedExternalFlow getInitialFlow() {
        return null;
    }

    @Override
    public VersionedExternalFlow getActiveFlow(final FlowContext flowContext) {
        if (failActiveFlow) {
            throw new IllegalStateException("Intentional active flow failure");
        }

        final VersionedExternalFlow flow = new VersionedExternalFlow();
        flow.setFlowContents(new VersionedProcessGroup());
        if (activeFlowParameterContext != null) {
            flow.setParameterContexts(Map.of(activeFlowParameterContext.getName(), activeFlowParameterContext));
        }
        return flow;
    }

    @Override
    public void prepareForUpdate(final FlowContext workingContext, final FlowContext activeContext) throws FlowUpdateException {
        prepareCalls++;
    }

    @Override
    public List<ConfigurationStep> getConfigurationSteps() {
        return configurationSteps;
    }

    @Override
    public void applyUpdate(final FlowContext workingContext, final FlowContext activeContext) throws FlowUpdateException {
        applyCalls++;
        if (remainingApplyFailures > 0) {
            remainingApplyFailures--;
            throw new FlowUpdateException("Intentional apply failure");
        }
    }

    @Override
    public void start(final FlowContext activeContext) throws FlowUpdateException {
        startCalls.incrementAndGet();
        if (remainingStartFailures > 0) {
            remainingStartFailures--;
            throw new FlowUpdateException("Intentional start failure");
        }
    }

    @Override
    protected void onStepConfigured(final String stepName, final FlowContext workingContext) throws FlowUpdateException {
        if (failStepConfigured) {
            throw new FlowUpdateException("Intentional step configuration failure");
        }
    }

    @Override
    public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final Map<String, String> overrides, final FlowContext flowContext) {
        return List.of();
    }

    @Override
    public CompletableFuture<Void> prepareForFlowEvolution(final FlowEvolutionContext evolutionContext) throws FlowUpdateException {
        context = evolutionContext;
        preUpgradeBundle = evolutionContext.getPreUpgradeActiveFlowContext().getBundle();
        hookCalls++;
        hookEntered.countDown();

        if (leaveFutureIncomplete) {
            evolutionFuture = new CompletableFuture<>();
        } else {
            evolutionFuture = CompletableFuture.completedFuture(null);
        }
        evolutionFuturePublished.countDown();

        final CountDownLatch returnAllowed = hookReturnAllowed;
        if (returnAllowed != null) {
            try {
                returnAllowed.await(5, TimeUnit.SECONDS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        return evolutionFuture;
    }

    @Override
    public Optional<VersionedExternalFlow> getPreUpgradeFlow(final FlowContext preUpgradeFlowContext) {
        this.preUpgradeFlowContext = preUpgradeFlowContext;
        if (failPreUpgradeFlow) {
            throw new IllegalStateException("Intentional pre-upgrade flow failure");
        }
        return Optional.ofNullable(preUpgradeFlow);
    }
}
