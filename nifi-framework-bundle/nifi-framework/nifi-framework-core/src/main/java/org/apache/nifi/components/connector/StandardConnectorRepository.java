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

import org.apache.nifi.annotation.lifecycle.OnRemoved;
import org.apache.nifi.asset.Asset;
import org.apache.nifi.asset.AssetManager;
import org.apache.nifi.bundle.BundleCoordinate;
import org.apache.nifi.components.connector.secrets.SecretsManager;
import org.apache.nifi.controller.ParameterProviderNode;
import org.apache.nifi.controller.flow.FlowManager;
import org.apache.nifi.engine.FlowEngine;
import org.apache.nifi.flow.Bundle;
import org.apache.nifi.flow.VersionedConfigurationStep;
import org.apache.nifi.flow.VersionedConnector;
import org.apache.nifi.flow.VersionedConnectorState;
import org.apache.nifi.flow.VersionedConnectorValueReference;
import org.apache.nifi.nar.ExtensionManager;
import org.apache.nifi.nar.NarCloseable;
import org.apache.nifi.util.BundleUtils;
import org.apache.nifi.util.ReflectionUtils;
import org.apache.nifi.web.api.dto.BundleDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;

public class StandardConnectorRepository implements ConnectorRepository {
    private static final Logger logger = LoggerFactory.getLogger(StandardConnectorRepository.class);
    private static final Duration SYNC_POLL_INTERVAL = Duration.ofSeconds(2);
    private static final List<Duration> FLOW_EVOLUTION_POLL_INTERVALS = List.of(
            Duration.ofSeconds(2), Duration.ofSeconds(5), Duration.ofSeconds(10), Duration.ofSeconds(30));
    private static final Duration FLOW_EVOLUTION_DRAIN_WARNING_INTERVAL = Duration.ofMinutes(10);

    /**
     * Soft cardinality limit beyond which a WARN is emitted when a {@link ConnectorConfigurationProvider}
     * supplies logging attributes for a connector. Exceeding this threshold signals a potential metric/MDC
     * cardinality risk for downstream observability backends but does not reject the attributes.
     */
    private static final int CUSTOM_LOGGING_ATTRIBUTE_CARDINALITY_WARN_THRESHOLD = 5;

    private final Map<String, ConnectorNode> connectors = new ConcurrentHashMap<>();
    private final Set<String> connectorsBeingMigrated = ConcurrentHashMap.newKeySet();
    // Connectors with an applyUpdate call or update task still running, each mapped to the reservation of the apply that
    // holds it. Putting the reservation both checks for and claims the update, so two concurrent apply requests cannot
    // both start one, and removing it by value means only the apply that holds it can release it.
    private final Map<String, Object> connectorsBeingUpdated = new ConcurrentHashMap<>();
    // A sync downloads a Connector's Assets from the provider and then loads the configuration that references them;
    // cleanup deletes the Connector's Assets that no configuration references. Both hold the Connector's asset lock so
    // that cleanup cannot delete Assets a sync has downloaded but not yet loaded a configuration for.
    private final Map<String, ReentrantLock> assetLocks = new ConcurrentHashMap<>();
    private final FlowEngine lifecycleExecutor = new FlowEngine(8, "NiFi Connector Lifecycle");
    private final ExecutorService flowEvolutionCoordinatorExecutor = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("NiFi Connector Flow Evolution Coordinator-", 1).factory());
    private final Map<String, CompletableFuture<Void>> evolveThenStartFuturesByConnectorId = new ConcurrentHashMap<>();

    private volatile FlowManager flowManager;
    private volatile ExtensionManager extensionManager;
    private volatile ConnectorRequestReplicator requestReplicator;
    private volatile SecretsManager secretsManager;
    private volatile AssetManager assetManager;
    private volatile ConnectorConfigurationProvider configurationProvider;
    private volatile Duration syncTimeout;

    @Override
    public void initialize(final ConnectorRepositoryInitializationContext context) {
        logger.debug("Initializing ConnectorRepository");
        this.flowManager = context.getFlowManager();
        this.extensionManager = context.getExtensionManager();
        this.requestReplicator = context.getRequestReplicator();
        this.secretsManager = context.getSecretsManager();
        this.assetManager = context.getAssetManager();
        this.configurationProvider = context.getConnectorConfigurationProvider();
        this.syncTimeout = context.getConnectorSyncTimeout();
        logger.debug("Successfully initialized ConnectorRepository with configurationProvider={}, syncTimeout={}",
                configurationProvider != null ? configurationProvider.getClass().getSimpleName() : "null", syncTimeout);
    }

    @Override
    public void verifyCreate(final String connectorId) {
        if (connectors.containsKey(connectorId)) {
            throw new IllegalStateException("A Connector already exists with ID %s".formatted(connectorId));
        }
        if (configurationProvider != null) {
            configurationProvider.verifyCreate(connectorId);
        }
    }

    @Override
    public void addConnector(final ConnectorNode connector) {
        applyProviderLoggingAttributes(connector);
        syncFromProvider(connector);
        connectors.put(connector.getIdentifier(), connector);
    }

    @Override
    public void restoreConnector(final ConnectorNode connector) {
        applyProviderLoggingAttributes(connector);
        connectors.put(connector.getIdentifier(), connector);
        logger.debug("Successfully restored {}", connector);
    }

    @Override
    public ConnectorSyncResult syncConnector(final VersionedConnector versionedConnector) {
        final String connectorId = versionedConnector.getInstanceIdentifier();
        final VersionedConnectorState proposedScheduledState = versionedConnector.getScheduledState();
        logger.debug("syncConnector called for connector [{}]", connectorId);

        // Consult the provider for external state checks and any externally managed working configuration.
        final ConnectorSyncDirective directive;
        if (configurationProvider != null) {
            try {
                directive = configurationProvider.getSyncDirective(connectorId, proposedScheduledState);
            } catch (final Exception e) {
                logger.error("Configuration provider threw exception during getSyncDirective for connector [{}]: {}", connectorId, e.getMessage(), e);
                final ConnectorNode existingNode = ensureConnectorNodeExists(versionedConnector);
                existingNode.markInvalid("Flow Synchronization Failure",
                        "Configuration provider error during synchronization: " + e.getMessage());
                return ConnectorSyncResult.failed(existingNode);
            }
        } else {
            directive = ConnectorSyncDirective.allow();
        }

        logger.debug("Connector [{}] sync directive: {}", connectorId, directive);

        // Handle REMOVE: connector should not exist on this node
        if (directive.getAction() == ConnectorSyncDirective.Action.REMOVE) {
            final ConnectorNode existingNode = connectors.get(connectorId);
            if (existingNode != null) {
                logger.info("Removing connector [{}] (state={}) from local repository per provider REMOVE directive",
                        connectorId, existingNode.getCurrentState());
                stopConnectorAndAwait(existingNode);
                purgeConnectorAndAwait(existingNode);
                logger.debug("Connector [{}] stopped and purged (state={}); calling removeConnector", connectorId, existingNode.getCurrentState());
                removeConnector(connectorId);
                logger.info("Successfully removed connector [{}] per REMOVE directive", connectorId);
            } else {
                logger.debug("Connector [{}] not present locally; REMOVE directive is a no-op", connectorId);
            }
            return ConnectorSyncResult.removed();
        }

        // Handle REJECT: create if needed (for background repair), mark invalid
        if (directive.getAction() == ConnectorSyncDirective.Action.REJECT) {
            final ConnectorNode node = ensureConnectorNodeExists(versionedConnector);
            logger.warn("Connector [{}] rejected by provider during sync; marking invalid", connectorId);
            node.markInvalid("Flow Synchronization Failure",
                    "Configuration provider rejected synchronization for this connector");
            return ConnectorSyncResult.rejected(node);
        }

        // ALLOW: proceed with sync
        ConnectorNode connector = connectors.get(connectorId);
        final boolean isNewConnector = connector == null;
        if (isNewConnector) {
            connector = createConnectorNode(versionedConnector);
            connectors.put(connectorId, connector);
            logger.info("Created new connector node [{}] of type [{}]", connectorId, versionedConnector.getType());
        }

        // Check local ConnectorState and handle per the agreed behavior matrix
        ConnectorState currentState = connector.getCurrentState();

        if (isWaitableState(currentState)) {
            logger.info("{} is in transient state {}; waiting for stable state (timeout={})", connector, currentState, syncTimeout);
            currentState = waitForStableState(connector, currentState);
            if (isWaitableState(currentState)) {
                logger.error("{} timed out waiting for transient state {} to resolve", connector, currentState);
                connector.markInvalid("Flow Synchronization Failure",
                        "Timed out waiting for connector to leave transient state " + currentState);
                return ConnectorSyncResult.rejected(connector);
            }
        }

        if (isRejectableState(currentState)) {
            logger.warn("{} is in state {} which cannot be synchronized; marking invalid", connector, currentState);
            connector.markInvalid("Flow Synchronization Failure",
                    "Connector cannot be synchronized while in state " + currentState);
            return ConnectorSyncResult.rejected(connector);
        }

        // Determine the connector name, working configuration, and ScheduledState that should win for this sync pass.
        final ConnectorWorkingConfiguration providerConfig = directive.getWorkingConfiguration();

        // Enrich provider-sourced SECRET_REFERENCE values with providerId before they are compared
        // against the in-memory configuration or passed into inheritConfiguration.
        if (providerConfig != null) {
            resolveSecretReferencesFromProvider(providerConfig.getWorkingFlowConfiguration());
        }

        final String effectiveName = (providerConfig != null && providerConfig.getName() != null)
                ? providerConfig.getName()
                : versionedConnector.getName();

        final boolean providerWorkingConfigurationSupplied = providerConfig != null && providerConfig.getWorkingFlowConfiguration() != null;
        final List<VersionedConfigurationStep> persistedActiveConfig = versionedConnector.getActiveFlowConfiguration();
        final List<VersionedConfigurationStep> persistedWorkingConfig = providerWorkingConfigurationSupplied
                ? providerConfig.getWorkingFlowConfiguration()
                : versionedConnector.getWorkingFlowConfiguration();
        final List<VersionedConfigurationStep> effectiveActiveConfig;
        final List<VersionedConfigurationStep> effectiveWorkingConfig;
        try {
            effectiveActiveConfig = connector.migrateConfiguration(persistedActiveConfig);
            effectiveWorkingConfig = connector.migrateConfiguration(persistedWorkingConfig);
        } catch (final RuntimeException e) {
            logger.error("{} failed to migrate persisted configuration", connector, e);
            connector.markInvalid("Flow Synchronization Failure", "Failed to migrate persisted configuration: " + e.getMessage());
            return ConnectorSyncResult.failed(connector);
        }

        final VersionedConnectorState effectiveScheduledState = (directive.getScheduledStateOverride() != null)
                ? directive.getScheduledStateOverride()
                : proposedScheduledState;

        // Synchronization applies the provider-sourced name in memory without modifying the provider document.
        connector.setName(effectiveName);

        final boolean wasRunning = currentState == ConnectorState.RUNNING;
        final boolean configChanged = isNewConnector
                || currentState == ConnectorState.UPDATE_FAILED
                || isConfigurationUpdated(connector, persistedActiveConfig, effectiveActiveConfig, persistedWorkingConfig, effectiveWorkingConfig);
        final boolean restoringTroubleshooting = effectiveScheduledState == VersionedConnectorState.TROUBLESHOOTING;
        // inheritConfiguration rebuilds the managed group from the loaded bundle. After a NAR upgrade the persisted
        // group still belongs to the previous bundle and may hold the queues the evolution hook has to drain, so that
        // group has to be installed instead of rebuilt. When no group was persisted but the Connector was saved by another
        // version, the Connector may supply that version's flow, which is installed in the same way. A same-bundle sync keeps
        // the rebuilt flow and the snapshot the Connector already holds.
        final boolean evolutionPending;
        try {
            evolutionPending = connector.restorePendingFlowEvolution(versionedConnector, effectiveActiveConfig, effectiveWorkingConfig);
        } catch (final Exception e) {
            logger.error("{} failed to restore the pre-upgrade flow", connector, e);
            connector.markInvalid("Flow Synchronization Failure", e.getMessage());
            return ConnectorSyncResult.failed(connector);
        }
        if (evolutionPending) {
            if (restoringTroubleshooting) {
                connector.restoreTroubleshootingState();
            }
            return ConnectorSyncResult.synced(connector, effectiveScheduledState);
        }

        // Configuration must be inherited even when the effective state is TROUBLESHOOTING. The Connector's managed
        // Parameter Context is intentionally not registered with the global ParameterContextManager (see
        // StandardFlowManager#createConnector) and therefore is not persisted in flow.json. The framework can only
        // re-populate that Parameter Context by letting the Connector's applyUpdate run with the persisted active
        // configuration, which is exactly what inheritConfiguration does.
        //
        // For a TROUBLESHOOTING restoration, the flow inheritConfiguration produces is then replaced by the persisted
        // managed group, which holds the user's edits. That restore preserves the in-memory Parameter Context binding,
        // so the Connector-supplied parameter values remain available. The transient Connector-supplied flow shape is
        // invisible outside this synchronization cycle: flow synchronization completes before the FlowFile Repository
        // attaches FlowFiles to queues, so no FlowFile movement can observe it.
        //
        // Outside of Troubleshooting, only a Connector whose extension is missing has its persisted managed group
        // installed. Any other Connector keeps the rebuilt flow and the snapshot that applyUpdate captured.
        if (configChanged || restoringTroubleshooting) {
            logger.info("{} configuration needs synchronization", connector);
            try {
                // Inherit the persisted lists. migrateConfiguration has already produced normalized comparison
                // forms; inheriting those forms would hide a step that migration removed, and a later load could not
                // tell that step from one newly declared by this Connector version.
                inheritConfiguration(connector, persistedActiveConfig, persistedWorkingConfig, versionedConnector.getBundle());
            } catch (final Exception e) {
                logger.error("{} failed to inherit configuration", connector, e);
                if (wasRunning) {
                    try {
                        stopConnector(connector);
                    } catch (final Exception stopException) {
                        logger.error("{} also failed to stop after sync failure", connector, stopException);
                    }
                }
                return ConnectorSyncResult.failed(connector);
            }
        } else {
            logger.debug("{} configuration is up to date, no update necessary", connector);
        }

        if (restoringTroubleshooting) {
            try {
                connector.restoreTroubleshootingManagedFlow(versionedConnector);
            } catch (final FlowUpdateException e) {
                connector.markInvalid("Flow Synchronization Failure", e.getMessage());
                return ConnectorSyncResult.failed(connector);
            }
        } else if (connector.isExtensionMissing()) {
            connector.restorePersistedManagedFlow(versionedConnector);
        }

        // A reconnecting node may re-sync an existing Connector without inheriting configuration and without holding a snapshot
        connector.ensureAuthoritativeFlowSnapshot();

        if (restoringTroubleshooting) {
            if (versionedConnector.getManagedProcessGroup() == null) {
                logger.warn("{} effective scheduled state is TROUBLESHOOTING but no Managed Process Group snapshot was persisted; leaving Managed Process Group unchanged", connector);
            }

            if (connector.getCurrentState() != ConnectorState.TROUBLESHOOTING) {
                // Use restoreTroubleshootingState rather than enterTroubleshooting because the former does not stop
                // running components within the Managed Process Group. Components inside the Managed Process Group that
                // were persisted as RUNNING have just been restored; calling enterTroubleshooting here would immediately
                // stop them, violating the contract that persisted user modifications (including running processors)
                // should survive a NiFi restart while in Troubleshooting.
                connector.restoreTroubleshootingState();
            }

            // Asset cleanup is intentionally skipped while the Connector is in Troubleshooting mode. Troubleshooting is
            // a transient state in which the user may have uploaded Assets that the experimental flow does not yet
            // reference and may have temporarily removed references to the authoritative Assets. Deleting unreferenced
            // Assets here would discard Assets the user still needs. Orphaned Assets are reclaimed by the next
            // authoritative configuration change, which is only permitted once Troubleshooting mode has ended.
            return ConnectorSyncResult.syncedConfigUnchanged(connector, effectiveScheduledState);
        }

        // Clean up assets after configuration has been inherited so that the Connector's flow contexts reflect the
        // synchronized configuration; performing this before synchronization would treat still-referenced assets as
        // unreferenced because the managed flow has not yet been populated. Skip cleanup while a migration is in
        // progress for this Connector: a migration copies assets before it rebuilds the managed Process Group to
        // reference them, so reclaiming unreferenced assets during that window could delete the just-copied assets.
        if (connectorsBeingMigrated.contains(connectorId)) {
            logger.debug("Skipping asset cleanup for {} because a migration is in progress", connector);
        } else {
            cleanUpAssets(connector);
        }

        return configChanged
                ? ConnectorSyncResult.synced(connector, effectiveScheduledState)
                : ConnectorSyncResult.syncedConfigUnchanged(connector, effectiveScheduledState);
    }

    private ConnectorNode ensureConnectorNodeExists(final VersionedConnector versionedConnector) {
        final String connectorId = versionedConnector.getInstanceIdentifier();
        ConnectorNode node = connectors.get(connectorId);
        if (node == null) {
            node = createConnectorNode(versionedConnector);
            connectors.put(connectorId, node);
            logger.info("Created connector node [{}] for reject/error handling", connectorId);
        }
        return node;
    }

    private ConnectorNode createConnectorNode(final VersionedConnector versionedConnector) {
        final BundleCoordinate coordinate = resolveBundleCoordinate(versionedConnector.getBundle(), versionedConnector.getType());
        return flowManager.createConnector(versionedConnector.getType(), versionedConnector.getInstanceIdentifier(), coordinate, false, true);
    }

    private BundleCoordinate resolveBundleCoordinate(final Bundle bundle, final String componentType) {
        try {
            final BundleDTO bundleDto = new BundleDTO(bundle.getGroup(), bundle.getArtifact(), bundle.getVersion());
            return BundleUtils.getCompatibleBundle(extensionManager, componentType, bundleDto);
        } catch (final IllegalStateException e) {
            return new BundleCoordinate(bundle.getGroup(), bundle.getArtifact(), bundle.getVersion());
        }
    }

    private boolean isWaitableState(final ConnectorState state) {
        return state == ConnectorState.STARTING
                || state == ConnectorState.STOPPING
                || state == ConnectorState.PURGING;
    }

    private boolean isRejectableState(final ConnectorState state) {
        return state == ConnectorState.DRAINING
                || isUpdatingState(state);
    }

    private static boolean isUpdatingState(final ConnectorState state) {
        return state == ConnectorState.PREPARING_FOR_UPDATE
                || state == ConnectorState.UPDATING;
    }

    // An update is in progress from the moment applyUpdate reserves the Connector, which is before its state changes,
    // until the update task has restored the Connector's state.
    private boolean isUpdateInProgress(final ConnectorNode connector) {
        return isUpdatingState(connector.getCurrentState())
                || connectorsBeingUpdated.containsKey(connector.getIdentifier());
    }

    private ConnectorState waitForStableState(final ConnectorNode connector, final ConnectorState initialState) {
        final long deadlineNanos = System.nanoTime() + syncTimeout.toNanos();
        int iterations = 0;
        ConnectorState current = initialState;

        while (isWaitableState(current) && System.nanoTime() < deadlineNanos) {
            try {
                Thread.sleep(SYNC_POLL_INTERVAL.toMillis());
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.warn("{} interrupted while waiting for stable state", connector);
                return current;
            }

            current = connector.getCurrentState();
            iterations++;
            if (iterations % 10 == 0) {
                final long elapsedSeconds = Duration.ofNanos(System.nanoTime() - (deadlineNanos - syncTimeout.toNanos())).toSeconds();
                logger.info("Still waiting for {} to leave state {}; current state is {}; elapsed={}s",
                        connector, initialState, current, elapsedSeconds);
            }
        }

        return current;
    }

    private boolean isConfigurationUpdated(final ConnectorNode existingConnector,
            final List<VersionedConfigurationStep> persistedActiveConfig, final List<VersionedConfigurationStep> effectiveActiveConfig,
            final List<VersionedConfigurationStep> persistedWorkingConfig, final List<VersionedConfigurationStep> effectiveWorkingConfig) {
        final ConnectorConfiguration activeConfig = existingConnector.getActiveFlowContext().getConfigurationContext().toConnectorConfiguration();
        final boolean activeContextChanged = isPersistedConfigurationUpdated(
            activeConfig, persistedActiveConfig, effectiveActiveConfig, existingConnector.getConfigurationSteps());

        final ConnectorConfiguration workingConfig = existingConnector.getWorkingFlowContext().getConfigurationContext().toConnectorConfiguration();
        final boolean workingContextChanged = isPersistedConfigurationUpdated(
            workingConfig, persistedWorkingConfig, effectiveWorkingConfig, existingConnector.getConfigurationSteps());

        return activeContextChanged || workingContextChanged;
    }

    private boolean isPersistedConfigurationUpdated(final ConnectorConfiguration existingConfiguration,
            final List<VersionedConfigurationStep> originalConfiguration, final List<VersionedConfigurationStep> migratedConfiguration,
            final List<ConfigurationStep> configurationSteps) {
        final Map<String, StepConfiguration> originalSteps = toStepConfigurationMap(originalConfiguration);
        final Map<String, StepConfiguration> migratedSteps = toStepConfigurationMap(migratedConfiguration);
        final Map<String, Map<String, String>> requiredDefaultsByStep = new HashMap<>();
        if (configurationSteps != null) {
            for (final ConfigurationStep configurationStep : configurationSteps) {
                final Map<String, String> requiredDefaults = new HashMap<>();
                for (final ConnectorPropertyGroup propertyGroup : configurationStep.getPropertyGroups()) {
                    for (final ConnectorPropertyDescriptor descriptor : propertyGroup.getProperties()) {
                        if (descriptor.isRequired() && descriptor.getDefaultValue() != null) {
                            requiredDefaults.put(descriptor.getName(), descriptor.getDefaultValue());
                        }
                    }
                }

                requiredDefaultsByStep.put(configurationStep.getName(), requiredDefaults);
            }
        }

        final Map<String, StepConfiguration> comparableExistingSteps = new HashMap<>();
        for (final NamedStepConfiguration namedStepConfiguration : existingConfiguration.getNamedStepConfigurations()) {
            final String stepName = namedStepConfiguration.stepName();
            final StepConfiguration originalStep = originalSteps.get(stepName);
            final Map<String, ConnectorValueReference> originalProperties = originalStep == null ? Map.of() : originalStep.getPropertyValues();
            final StepConfiguration migratedStep = migratedSteps.get(stepName);
            final Map<String, ConnectorValueReference> migratedProperties = migratedStep == null ? Map.of() : migratedStep.getPropertyValues();
            final Map<String, String> requiredDefaults = requiredDefaultsByStep.getOrDefault(stepName, Map.of());
            final Map<String, ConnectorValueReference> comparableProperties = new HashMap<>();
            boolean frameworkDefaultRemoved = false;
            for (final Map.Entry<String, ConnectorValueReference> propertyEntry : namedStepConfiguration.configuration().getPropertyValues().entrySet()) {
                final String propertyName = propertyEntry.getKey();
                final ConnectorValueReference propertyValue = propertyEntry.getValue();
                final String requiredDefault = requiredDefaults.get(propertyName);
                final boolean frameworkDefault = !originalProperties.containsKey(propertyName)
                        && !migratedProperties.containsKey(propertyName)
                        && requiredDefaults.containsKey(propertyName)
                        && propertyValue instanceof final StringLiteralValue stringLiteral
                        && Objects.equals(requiredDefault, stringLiteral.getValue());
                if (!frameworkDefault) {
                    comparableProperties.put(propertyName, propertyValue);
                } else {
                    frameworkDefaultRemoved = true;
                }
            }

            if (!comparableProperties.isEmpty() || migratedSteps.containsKey(stepName) || !frameworkDefaultRemoved) {
                comparableExistingSteps.put(stepName, new StepConfiguration(comparableProperties));
            }
        }

        return !comparableExistingSteps.equals(migratedSteps);
    }

    private Map<String, StepConfiguration> toStepConfigurationMap(final List<VersionedConfigurationStep> configurationSteps) {
        final Map<String, StepConfiguration> configurationByStep = new HashMap<>();
        if (configurationSteps == null) {
            return configurationByStep;
        }

        for (final VersionedConfigurationStep configurationStep : configurationSteps) {
            configurationByStep.put(configurationStep.getName(), toStepConfiguration(configurationStep));
        }

        return configurationByStep;
    }

    @Override
    public void verifyDelete(final ConnectorNode connector) {
        connector.verifyCanDelete();
    }

    @Override
    public void removeConnector(final String connectorId) {
        logger.debug("Removing connector [{}]", connectorId);
        final ConnectorNode connectorNode = connectors.get(connectorId);
        if (connectorNode == null) {
            throw new IllegalStateException("No connector found with ID " + connectorId);
        }

        logger.debug("Verifying connector [{}] (state={}) can be deleted", connectorId, connectorNode.getCurrentState());
        verifyDelete(connectorNode);
        if (configurationProvider != null) {
            logger.debug("Notifying configuration provider of connector [{}] deletion", connectorId);
            configurationProvider.delete(connectorId);
        }
        connectors.remove(connectorId);
        assetLocks.remove(connectorId);

        final Class<?> taskClass = connectorNode.getConnector().getClass();
        try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, taskClass, connectorId)) {
            ReflectionUtils.quietlyInvokeMethodsWithAnnotation(OnRemoved.class, connectorNode.getConnector());
        }

        extensionManager.removeInstanceClassLoader(connectorId);
        logger.info("Connector [{}] removed from repository", connectorId);
    }

    private void stopConnectorAndAwait(final ConnectorNode connector) {
        final String connectorId = connector.getIdentifier();
        final ConnectorState currentState = connector.getCurrentState();
        if (currentState == ConnectorState.STOPPED || currentState == ConnectorState.UPDATE_FAILED || currentState == ConnectorState.UPDATED) {
            logger.debug("Connector [{}] is already in state {}; no stop needed", connectorId, currentState);
            return;
        }

        logger.info("Stopping connector [{}] (current state: {}) and awaiting completion", connectorId, currentState);
        try {
            final Future<Void> stopFuture = stopConnector(connector);
            stopFuture.get(syncTimeout.toMillis(), TimeUnit.MILLISECONDS);
            logger.debug("Connector [{}] stopped successfully", connectorId);
        } catch (final TimeoutException e) {
            logger.warn("Timed out waiting for connector [{}] to stop", connectorId);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.warn("Interrupted while waiting for connector [{}] to stop", connectorId);
        } catch (final Exception e) {
            logger.warn("Failed to stop connector [{}]: {}", connectorId, e.getMessage(), e);
        }
    }

    private void purgeConnectorAndAwait(final ConnectorNode connector) {
        final String connectorId = connector.getIdentifier();
        try {
            logger.debug("Purging FlowFiles for connector [{}] before removal", connectorId);
            final Future<Void> purgeFuture = connector.purgeFlowFiles("Flow Synchronization");
            purgeFuture.get(syncTimeout.toMillis(), TimeUnit.MILLISECONDS);
            logger.debug("Connector [{}] purged successfully", connectorId);
        } catch (final TimeoutException e) {
            logger.warn("Timed out waiting for connector [{}] to purge FlowFiles", connectorId);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.warn("Interrupted while waiting for connector [{}] to purge FlowFiles", connectorId);
        } catch (final Exception e) {
            logger.warn("Failed to purge FlowFiles for connector [{}]: {}", connectorId, e.getMessage(), e);
        }
    }

    @Override
    public ConnectorNode getConnector(final String identifier, final ConnectorSyncMode syncMode) {
        Objects.requireNonNull(syncMode, "syncMode is required");
        final ConnectorNode connector = connectors.get(identifier);
        if (connector != null && syncMode == ConnectorSyncMode.SYNC_WITH_PROVIDER) {
            syncFromProviderForRead(connector);
        }
        return connector;
    }

    @Override
    public List<ConnectorNode> getConnectors(final ConnectorSyncMode syncMode) {
        Objects.requireNonNull(syncMode, "syncMode is required");
        final List<ConnectorNode> connectorList = List.copyOf(connectors.values());
        if (syncMode == ConnectorSyncMode.SYNC_WITH_PROVIDER) {
            for (final ConnectorNode connector : connectorList) {
                syncFromProviderForRead(connector);
            }
        }
        return connectorList;
    }

    /**
     * Sync a connector from the provider for a read operation, tolerating a configuration synchronization failure.
     * A configuration that cannot be loaded, parsed, or normalized (e.g. a transient provider error, a corrupt
     * stored configuration left by a failed commit, or a property migration failure) must not make a connector
     * unreadable — and therefore undeletable. On failure we log and return the in-memory node without updating its
     * working configuration; the connector's own state is left untouched, so a subsequent successful read recovers
     * normally. Operational paths ({@code addConnector}, {@code applyUpdate}, verification, and migration) call
     * {@link #syncFromProvider(ConnectorNode)} directly and continue to propagate the exception so they do
     * not proceed on a configuration that could not be loaded or normalized.
     */
    private void syncFromProviderForRead(final ConnectorNode connector) {
        try {
            syncFromProvider(connector);
        } catch (final ConnectorConfigurationProviderException e) {
            logger.error("Failed to synchronize configuration from provider for connector [{}] during a read operation; "
                    + "returning the connector with its existing configuration so it remains readable and deletable",
                    connector.getIdentifier(), e);
        }
    }

    @Override
    public Future<Void> startConnector(final ConnectorNode connector, final ConnectorUpdateContext persistenceContext) {
        Objects.requireNonNull(persistenceContext, "Flow persistence context is required");

        final String connectorId = connector.getIdentifier();
        final CompletableFuture<Void> runningEvolution = evolveThenStartFuturesByConnectorId.get(connectorId);
        if (runningEvolution != null) {
            return runningEvolution;
        }
        if (!connector.isPendingFlowEvolution()) {
            return connector.start(lifecycleExecutor);
        }

        final CompletableFuture<Void> evolutionFuture = new CompletableFuture<>();
        final CompletableFuture<Void> existingEvolution = evolveThenStartFuturesByConnectorId.putIfAbsent(connectorId, evolutionFuture);
        if (existingEvolution != null) {
            return existingEvolution;
        }

        try {
            connector.prepareFlowEvolution(lifecycleExecutor);
        } catch (final Throwable failure) {
            logger.error("Failed to prepare flow evolution for {}", connector, failure);
            evolutionFuture.completeExceptionally(failure);
            evolveThenStartFuturesByConnectorId.remove(connectorId, evolutionFuture);
            if (failure instanceof final Error error) {
                throw error;
            }
            return evolutionFuture;
        }

        try {
            flowEvolutionCoordinatorExecutor.submit(() -> evolveThenStart(connector, evolutionFuture, persistenceContext));
        } catch (final Throwable failure) {
            try {
                connector.abortUpdate(failure);
            } catch (final Throwable cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            evolutionFuture.completeExceptionally(failure);
            evolveThenStartFuturesByConnectorId.remove(connectorId, evolutionFuture);
            if (failure instanceof final Error error) {
                throw error;
            }
        }

        return evolutionFuture;
    }

    private void evolveThenStart(final ConnectorNode connector, final CompletableFuture<Void> evolutionFuture, final ConnectorUpdateContext persistenceContext) {
        boolean startAttempted = false;
        try {
            final Future<Void> startFuture = runFlowEvolution(connector, persistenceContext);
            startAttempted = true;
            // The evolution is complete once its start is issued. A later START or STOP then acts on the connector directly.
            evolveThenStartFuturesByConnectorId.remove(connector.getIdentifier(), evolutionFuture);
            startFuture.get();
            evolutionFuture.complete(null);
        } catch (final Throwable failure) {
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }

            if (startAttempted) {
                logger.error("{} was evolved but did not start", connector, failure);
            } else {
                logger.error("Flow evolution failed for {}", connector, failure);
            }

            handleFlowEvolutionFailure(connector, evolutionFuture, failure, startAttempted);

            if (failure instanceof final Error error) {
                throw error;
            }
        } finally {
            evolveThenStartFuturesByConnectorId.remove(connector.getIdentifier(), evolutionFuture);
        }
    }

    /**
     * Runs the evolve-drain phase of the evolution, then applies the upgraded flow as a configuration update.
     *
     * @return the future for starting the evolved connector
     */
    private Future<Void> runFlowEvolution(final ConnectorNode connector, final ConnectorUpdateContext persistenceContext) throws Throwable {
        awaitFlowEvolutionDrain(connector, connector.evolveFlow(flowEvolutionCoordinatorExecutor));

        // No node applies the upgraded flow until every node that still has the outgoing flow has drained it.
        waitForFlowEvolutionStatus(connector);

        // Every node has drained, so as at startup the preparation is local and no cluster-wide wait for UPDATING is needed.
        // A peer that has not yet observed the drain barrier may still be DRAINING or preparing.
        connector.beginEvolvedFlowUpdate();
        connector.prepareForUpdate();
        completeUpdate(connector, persistenceContext, Set.of(ConnectorState.PREPARING_FOR_UPDATE, ConnectorState.UPDATING, ConnectorState.DRAINING));

        // The connector stayed desired RUNNING throughout the evolution, so the flow saved after the apply already records it as running.
        logger.info("{} has been successfully evolved; starting", connector);
        return connector.start(lifecycleExecutor);
    }

    private void awaitFlowEvolutionDrain(final ConnectorNode connector, final Future<Void> future) throws Throwable {
        final long drainStartNanos = System.nanoTime();
        try {
            while (true) {
                try {
                    future.get(FLOW_EVOLUTION_DRAIN_WARNING_INTERVAL.toNanos(), TimeUnit.NANOSECONDS);
                    return;
                } catch (final TimeoutException e) {
                    final long elapsedMinutes = Duration.ofNanos(System.nanoTime() - drainStartNanos).toMinutes();
                    final int queuedFlowFiles = connector.getActiveFlowContext().getManagedProcessGroup().getQueueSize().getObjectCount();
                    logger.warn("Flow evolution drain for {} is still running after {} minutes with {} FlowFiles queued; verify that nothing is blocking the drain",
                            connector, elapsedMinutes, queuedFlowFiles);
                }
            }
        } catch (final InterruptedException e) {
            connector.abortUpdate(e);
            throw e;
        } catch (final CancellationException e) {
            throw new FlowUpdateException("Flow evolution was cancelled for " + connector, e);
        } catch (final ExecutionException e) {
            final Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof final CancellationException cancelled) {
                throw new FlowUpdateException("Flow evolution was cancelled for " + connector, cancelled);
            }
            throw cause;
        }
    }

    private void handleFlowEvolutionFailure(final ConnectorNode connector, final CompletableFuture<Void> evolutionFuture,
            final Throwable failure, final boolean startAttempted) {
        // A failed evolution is not saved; the persisted flow stays as it was last saved until the connector is corrected.
        // A failed start of the evolved connector is an ordinary failed start, because the upgraded flow has already been saved.
        if (!startAttempted) {
            try {
                // While DRAINING this fails the evolution. Once preparation for the upgraded flow has begun it leaves UPDATE_FAILED.
                connector.abortUpdate(failure);
            } catch (final Throwable cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
        }

        // Removed before completing, so a START issued once the caller sees this result begins a new attempt instead of receiving this future.
        evolveThenStartFuturesByConnectorId.remove(connector.getIdentifier(), evolutionFuture);
        evolutionFuture.completeExceptionally(failure);
    }

    @Override
    public Future<Void> stopConnector(final ConnectorNode connector) {
        return connector.stop(lifecycleExecutor);
    }

    @Override
    public Future<Void> restartConnector(final ConnectorNode connector) {
        final CompletableFuture<Void> restartCompleteFuture = new CompletableFuture<>();
        restartConnector(connector, restartCompleteFuture);
        return restartCompleteFuture;
    }

    private void restartConnector(final ConnectorNode connector, final CompletableFuture<Void> restartCompleteFuture) {
        try {
            final Future<Void> stopFuture = connector.stop(lifecycleExecutor);
            stopFuture.get();

            final Future<Void> startFuture = connector.start(lifecycleExecutor);
            startFuture.get();

            logger.info("Successfully restarted connector [{}]", connector.getIdentifier());
            restartCompleteFuture.complete(null);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("Interrupted while restarting connector [{}]", connector.getIdentifier(), e);
            restartCompleteFuture.completeExceptionally(e);
        } catch (final ExecutionException e) {
            logger.error("Failed to restart connector [{}]", connector.getIdentifier(), e.getCause());
            restartCompleteFuture.completeExceptionally(e);
        }
    }

    @Override
    public void verifyApplyUpdate(final ConnectorNode connector) {
        if (isUpdateInProgress(connector)) {
            throw updateAlreadyInProgress(connector);
        }
        // When a drain finishes it sets the Connector's state to STOPPED, which would overwrite the state of an update
        // started during the drain.
        if (connector.getCurrentState() == ConnectorState.DRAINING) {
            throw new IllegalStateException("Cannot apply an update to " + connector + " while it is draining FlowFiles");
        }
    }

    private static IllegalStateException updateAlreadyInProgress(final ConnectorNode connector) {
        return new IllegalStateException("Cannot apply an update to " + connector + " because an update to it is already in progress");
    }

    @Override
    public void applyUpdate(final ConnectorNode connector, final ConnectorUpdateContext context) throws FlowUpdateException {
        logger.debug("Applying update to {}", connector);

        // Refuse the update before any provider interaction or asset sync. Once a Connector enters Troubleshooting the
        // user owns the managed flow (NIP-28) and the Connector configuration is locked. Deferring this check until
        // transitionStateForUpdating() lets a provider that returns shouldApplyUpdate()=false cause the framework to
        // silently treat the request as successful while the Connector is still in Troubleshooting, and also lets the
        // provider observe and act on an update request that should never reach it in this state.
        if (connector.getCurrentState() == ConnectorState.TROUBLESHOOTING) {
            throw new IllegalStateException("Cannot apply an update to " + connector + " while it is in Troubleshooting mode; "
                + "exit Troubleshooting mode before applying updates.");
        }
        if (connector.isPendingFlowEvolution()) {
            throw new IllegalStateException("Cannot apply an update to " + connector + " while an upgrade is pending; start the connector instead.");
        }

        // A second update applied while the first is still running races it: whichever finishes first restores the
        // Connector's state and the other then fails the update. Refuse it before the provider or assets are touched.
        verifyApplyUpdate(connector);
        final String connectorId = connector.getIdentifier();
        final Object reservation = new Object();
        if (connectorsBeingUpdated.putIfAbsent(connectorId, reservation) != null) {
            throw updateAlreadyInProgress(connector);
        }
        final Runnable releaseReservation = () -> connectorsBeingUpdated.remove(connectorId, reservation);

        boolean updateTaskSubmitted = false;
        try {
            if (configurationProvider != null && !configurationProvider.shouldApplyUpdate(connectorId)) {
                logger.info("ConnectorConfigurationProvider indicated framework should not apply update for {}; skipping framework update process", connector);
                return;
            }

            final ConnectorState initialDesiredState = connector.getDesiredState();
            logger.info("Applying update to Connector {}", connector);

            // Sync asset binaries first (provider downloads changed assets, assigns new UUIDs),
            // then load the updated configuration (which will reflect any new NiFi UUIDs).
            syncAssetsFromProvider(connector);

            // Transition the connector's state to PREPARING_FOR_UPDATE before starting the background process.
            // This allows us to ensure that if we poll and see the state in the same state it was in before that
            // we know the update has already completed (successfully or otherwise).
            logger.debug("Transitioning {} to PREPARING_FOR_UPDATE state before applying update", connector);
            connector.transitionStateForUpdating();
            logger.debug("{} is now in PREPARING_FOR_UPDATE state", connector);

            // Update connector in a background thread. This will handle transitioning the Connector state appropriately
            // so that it's clear when the update has completed.
            lifecycleExecutor.submit(() -> {
                try {
                    updateConnector(connector, initialDesiredState, context, releaseReservation);
                    cleanUpAssets(connector);
                } finally {
                    releaseReservation.run();
                }
            });
            updateTaskSubmitted = true;
        } finally {
            if (!updateTaskSubmitted) {
                releaseReservation.run();
            }
        }
    }

    /**
     * Applies the update and restores the Connector to its state before the update. The reservation is released as soon
     * as the Connector has been asked to return to that state, or has been marked as having failed the update, so that a
     * client that sees the Connector settle can apply another update without being refused while this task saves the
     * flow and cleans up assets.
     */
    private void updateConnector(final ConnectorNode connector, final ConnectorState initialDesiredState, final ConnectorUpdateContext context,
                                 final Runnable releaseReservation) {
        logger.debug("Updating {}", connector);
        try {
            // Perform whatever preparation is necessary for the update. Default implementation is to stop the connector.
            logger.debug("Preparing {} for update", connector);
            connector.prepareForUpdate();

            // Wait for Connector State to become UPDATING
            logger.debug("Waiting for {} to transition to UPDATING state", connector);
            waitForState(connector, Set.of(ConnectorState.UPDATING), Set.of(ConnectorState.PREPARING_FOR_UPDATE));

            completeUpdate(connector, context, Set.of(ConnectorState.UPDATING));

            // If the initial desired state was RUNNING, start the connector again. Otherwise, stop it.
            // We don't simply leave it be as the prepareForUpdate / update may have changed the state of some components.
            if (initialDesiredState == ConnectorState.RUNNING) {
                logger.info("{} has been successfully updated; starting to resume initial state", connector);
                connector.start(lifecycleExecutor);
            } else {
                logger.info("{} has been successfully updated; stopping to resume initial state", connector);
                connector.stop(lifecycleExecutor);
            }
            releaseReservation.run();

            // We've updated the state of the connector so save flow again
            context.saveFlow();
        } catch (final Exception e) {
            logger.error("Failed to apply update for {}", connector, e);
            connector.abortUpdate(e);
            releaseReservation.run();
        }
    }

    /**
     * Applies and saves an update for a connector that is UPDATING, then waits for every connected node to reach UPDATED.
     *
     * @param allowableWhileWaiting cluster states that may be observed while waiting for UPDATED
     */
    private void completeUpdate(final ConnectorNode connector, final ConnectorUpdateContext context, final Set<ConnectorState> allowableWhileWaiting)
            throws FlowUpdateException, IOException, InterruptedException {
        // Apply the update to the connector.
        logger.info("{} has now completed preparations for update; applying update now", connector);
        connector.applyUpdate();
        logger.info("{} has successfully applied update", connector);

        // Now that the update has been applied, save the flow so that the updated configuration is persisted.
        context.saveFlow();

        // Wait for all nodes to complete the update.
        waitForState(connector, Set.of(ConnectorState.UPDATED), allowableWhileWaiting);
        logger.info("{} has successfully completed update on all nodes", connector);
    }

    private void waitForState(final ConnectorNode connector, final Set<ConnectorState> desiredStates, final Set<ConnectorState> allowableStates)
                throws FlowUpdateException, IOException, InterruptedException {

        // Wait for Connector State to become the desired state
        int iterations = 0;
        final long startNanos = System.nanoTime();
        while (true) {
            final ConnectorState clusterState = requestReplicator == null ? connector.getCurrentState() : requestReplicator.getState(connector.getIdentifier());
            if (desiredStates.contains(clusterState)) {
                logger.info("State for {} is now {}", connector, clusterState);
                break;
            } else if (allowableStates.contains(clusterState)) {
                final long elapsedSeconds = Duration.ofNanos(System.nanoTime() - startNanos).toSeconds();
                if (++iterations % 10 == 0) {
                    logger.info("Waiting for {} to transition to one of {}. Current state is {}; elapsed time = {} secs", connector, desiredStates, clusterState, elapsedSeconds);
                } else {
                    logger.debug("Waiting for {} to transition to one of {}. Current state is {}; elapsed time = {} secs", connector, desiredStates, clusterState, elapsedSeconds);
                }

                Thread.sleep(Duration.ofSeconds(1));
                continue;
            } else if (clusterState == ConnectorState.UPDATE_FAILED) {
                throw new FlowUpdateException("State of " + connector + " transitioned to UPDATE_FAILED while waiting for state to become one of " + desiredStates);
            }

            throw new FlowUpdateException("While waiting for %s to transition to state in set %s, connector transitioned to unexpected state: %s".formatted(connector, desiredStates, clusterState));
        }
    }

    private void waitForFlowEvolutionStatus(final ConnectorNode connector) throws FlowUpdateException, IOException, InterruptedException {
        int pollIndex = 0;
        final long startNanos = System.nanoTime();
        long lastInfoLogNanos = 0L;
        while (true) {
            if (connector.getReportedFlowEvolutionStatus() == FlowEvolutionStatus.FAILED) {
                throw new FlowUpdateException("Flow evolution was cancelled for " + connector);
            }

            // A peer reports the FAILED status of an earlier attempt until the replicated START reaches it.
            if (requestReplicator != null) {
                sleepForFlowEvolutionPoll(pollIndex++);
            }

            final FlowEvolutionStatus clusterStatus;
            try {
                clusterStatus = getFlowEvolutionStatus(connector);
            } catch (final ConnectorClusterUnavailableException e) {
                final long nowNanos = System.nanoTime();
                if (shouldLogFlowEvolutionWait(lastInfoLogNanos, nowNanos)) {
                    final long elapsedSeconds = Duration.ofNanos(nowNanos - startNanos).toSeconds();
                    logger.info("Waiting for {} to join the cluster before checking flow evolution status; elapsed time = {} secs", connector, elapsedSeconds);
                    lastInfoLogNanos = nowNanos;
                }
                continue;
            }

            if (clusterStatus == FlowEvolutionStatus.FAILED) {
                throw new FlowUpdateException("Flow evolution failed on at least one cluster node for " + connector);
            }
            if (clusterStatus == FlowEvolutionStatus.EVOLVE_DRAIN_COMPLETE) {
                logger.info("Flow evolution status for {} is now {}", connector, clusterStatus);
                return;
            }

            final long nowNanos = System.nanoTime();
            final long elapsedSeconds = Duration.ofNanos(nowNanos - startNanos).toSeconds();
            if (shouldLogFlowEvolutionWait(lastInfoLogNanos, nowNanos)) {
                logger.info("Waiting for {} flow evolution status to become {}; current status is {}; elapsed time = {} secs",
                        connector, FlowEvolutionStatus.EVOLVE_DRAIN_COMPLETE, clusterStatus, elapsedSeconds);
                lastInfoLogNanos = nowNanos;
            } else {
                logger.debug("Waiting for {} flow evolution status to become {}; current status is {}",
                        connector, FlowEvolutionStatus.EVOLVE_DRAIN_COMPLETE, clusterStatus);
            }
        }
    }

    private static boolean shouldLogFlowEvolutionWait(final long lastInfoLogNanos, final long nowNanos) {
        return lastInfoLogNanos == 0L || nowNanos - lastInfoLogNanos >= Duration.ofMinutes(1).toNanos();
    }

    private void sleepForFlowEvolutionPoll(final int pollIndex) throws InterruptedException {
        Thread.sleep(FLOW_EVOLUTION_POLL_INTERVALS.get(Math.min(pollIndex, FLOW_EVOLUTION_POLL_INTERVALS.size() - 1)));
    }

    private FlowEvolutionStatus getFlowEvolutionStatus(final ConnectorNode connector) throws IOException {
        return requestReplicator == null
                ? connector.getReportedFlowEvolutionStatus()
                : requestReplicator.getFlowEvolutionStatus(connector.getIdentifier());
    }

    @Override
    public void shutdown() {
        flowEvolutionCoordinatorExecutor.shutdownNow();
        lifecycleExecutor.shutdownNow();
    }

    @Override
    public void beginMigration(final String connectorId) {
        connectorsBeingMigrated.add(connectorId);
    }

    @Override
    public void endMigration(final String connectorId) {
        connectorsBeingMigrated.remove(connectorId);
    }

    @Override
    public void verifyMigration(final String connectorId) {
        if (configurationProvider != null) {
            configurationProvider.verifyMigration(connectorId);
        }
    }

    @Override
    public void notifyMigrationComplete(final String connectorId, final String sourceProcessGroupId) {
        if (configurationProvider != null) {
            // By the time this is called, commitMigratedConfiguration(...) has already written the merged configuration
            // onto the active configuration and rebuilt the working flow context from it, so buildWorkingConfiguration(...)
            // reflects the migrated configuration. Saving it here keeps an external configurationProvider in sync with the
            // migration outcome, the same way configureConnector(...) and updateConnector(...) save every other change.
            final ConnectorNode connector = connectors.get(connectorId);
            if (connector != null) {
                configurationProvider.save(connectorId, buildWorkingConfiguration(connector));
            }

            configurationProvider.migrationComplete(connectorId, sourceProcessGroupId);
        }
    }

    private void cleanUpAssets(final ConnectorNode connector) {
        if (assetManager == null) {
            return;
        }

        final ReentrantLock assetLock = getAssetLock(connector.getIdentifier());
        assetLock.lock();
        try {
            deleteUnreferencedAssets(connector);
        } finally {
            assetLock.unlock();
        }
    }

    private void deleteUnreferencedAssets(final ConnectorNode connector) {
        final String connectorId = connector.getIdentifier();
        final Set<String> referencedAssetIds = ConnectorAssetReferences.getReferencedAssetIds(connector);

        logger.debug("Found {} assets referenced for Connector [{}]", referencedAssetIds.size(), connectorId);

        final List<Asset> allConnectorAssets = assetManager.getAssets(connectorId);
        for (final Asset asset : allConnectorAssets) {
            final String assetId = asset.getIdentifier();
            if (!referencedAssetIds.contains(assetId)) {
                try {
                    logger.info("Deleting unreferenced asset [id={},name={}] for connector [{}]", assetId, asset.getName(), connectorId);

                    if (configurationProvider != null) {
                        // Provider deletes from external store and local AssetManager
                        configurationProvider.deleteAsset(connectorId, assetId);
                    } else {
                        assetManager.deleteAsset(assetId);
                    }
                } catch (final Exception e) {
                    logger.warn("Unable to delete unreferenced asset [id={},name={}] for connector [{}]", assetId, asset.getName(), connectorId, e);
                }
            }
        }
    }

    @Override
    public void updateConnector(final ConnectorNode connector, final String name) {
        verifyConfigureConnector(connector);

        if (configurationProvider != null) {
            // Load the latest provider state so that other in-flight working changes are not overwritten by a rename.
            final Optional<ConnectorWorkingConfiguration> externalConfig = configurationProvider.load(connector.getIdentifier());
            final ConnectorWorkingConfiguration workingConfiguration = externalConfig
                .map(configuration -> normalizeProviderConfiguration(connector, configuration))
                .orElseGet(() -> buildWorkingConfiguration(connector));
            workingConfiguration.setName(name);
            configurationProvider.save(connector.getIdentifier(), workingConfiguration);
        }
        connector.setName(name);
    }

    @Override
    public void verifyConfigureConnector(final ConnectorNode connector) {
        if (connector.getCurrentState() == ConnectorState.TROUBLESHOOTING) {
            throw new IllegalStateException("Cannot modify the configuration of " + connector + " while it is in Troubleshooting mode; "
                + "exit Troubleshooting mode before modifying the Connector configuration.");
        }
        if (connector.getCurrentState() == ConnectorState.DRAINING) {
            throw new IllegalStateException("Cannot modify the configuration of " + connector + " while it is draining an upgrade.");
        }
        if (isUpdateInProgress(connector)) {
            throw new IllegalStateException("Cannot modify the configuration of " + connector + " while an update to it is in progress.");
        }
    }

    @Override
    public void configureConnector(final ConnectorNode connector, final String stepName, final StepConfiguration configuration) throws FlowUpdateException {
        verifyConfigureConnector(connector);

        if (configurationProvider != null) {
            final ConnectorWorkingConfiguration mergedConfiguration = buildMergedWorkingConfiguration(connector, stepName, configuration);
            configurationProvider.save(connector.getIdentifier(), mergedConfiguration);
        }

        connector.setConfiguration(stepName, configuration);
        logger.info("Successfully configured {} for step {}", connector, stepName);
    }

    @Override
    public void inheritConfiguration(final ConnectorNode connector, final List<VersionedConfigurationStep> activeFlowConfiguration,
                final List<VersionedConfigurationStep> workingFlowConfiguration, final Bundle flowContextBundle) throws FlowUpdateException {

        logger.debug("Inheriting configuration for {}", connector);
        connector.transitionStateForUpdating();
        connector.prepareForUpdate();

        try {
            connector.inheritConfiguration(activeFlowConfiguration, workingFlowConfiguration, flowContextBundle);
            logger.debug("Successfully inherited configuration for {}", connector);
        } catch (final Exception e) {
            logger.error("Failed to inherit configuration for {}", connector, e);
            connector.abortUpdate(e);
            connector.markInvalid("Flow Update Failure", "The flow could not be updated: " + e.getMessage());
            throw e;
        }
    }

    @Override
    public void verifyDiscardWorkingConfiguration(final ConnectorNode connector) {
        if (connector.getCurrentState() == ConnectorState.TROUBLESHOOTING) {
            throw new IllegalStateException("Cannot discard the working configuration of " + connector + " while it is in Troubleshooting mode; "
                + "exit Troubleshooting mode before modifying the Connector configuration.");
        }
        if (connector.getCurrentState() == ConnectorState.DRAINING) {
            throw new IllegalStateException("Cannot discard the working configuration of " + connector + " while it is draining an upgrade.");
        }
        if (isUpdateInProgress(connector)) {
            throw new IllegalStateException("Cannot discard the working configuration of " + connector + " while an update to it is in progress.");
        }
    }

    @Override
    public void discardWorkingConfiguration(final ConnectorNode connector) {
        verifyDiscardWorkingConfiguration(connector);

        if (configurationProvider != null) {
            configurationProvider.discard(connector.getIdentifier());
        }
        connector.discardWorkingConfiguration();
        cleanUpAssets(connector);
    }

    @Override
    public void verifyEnterTroubleshooting(final ConnectorNode connector) {
        connector.verifyCanEnterTroubleshooting();
        if (configurationProvider != null) {
            configurationProvider.verifyEnterTroubleshooting(connector.getIdentifier());
        }
    }

    @Override
    public void enterTroubleshooting(final ConnectorNode connector) {
        verifyEnterTroubleshooting(connector);
        logger.info("Transitioning Connector [{}] into Troubleshooting mode", connector.getIdentifier());
        connector.enterTroubleshooting();
    }

    @Override
    public void verifyEndTroubleshooting(final ConnectorNode connector) {
        connector.verifyCanEndTroubleshooting();
        if (configurationProvider != null) {
            configurationProvider.verifyEndTroubleshooting(connector.getIdentifier());
        }
    }

    @Override
    public void endTroubleshooting(final ConnectorNode connector) throws FlowUpdateException {
        // Consult the optional provider hook for end-of-troubleshooting symmetry with enterTroubleshooting.
        // The Connector's own pre-conditions (verifyCanEndTroubleshooting) are evaluated inside
        // connector.endTroubleshooting(), so we do not call them a second time here in order to avoid
        // double-evaluating the (relatively expensive) authoritative-flow preflight against the live managed group.
        if (configurationProvider != null) {
            configurationProvider.verifyEndTroubleshooting(connector.getIdentifier());
        }
        logger.info("Exiting Troubleshooting mode on Connector [{}]", connector.getIdentifier());
        connector.endTroubleshooting();
    }

    @Override
    public SecretsManager getSecretsManager() {
        return secretsManager;
    }

    /**
     * Sources provider-supplied logging attributes for the given connector and applies them to the node so that
     * they are merged into the MDC of the connector's {@link org.apache.nifi.logging.ComponentLog} and the loggers
     * of every component running inside its managed flow (and surfaced on connector metrics). Invoked when the
     * connector node is added or restored. The framework-managed identity keys are always present regardless of
     * what the provider supplies.
     */
    private void applyProviderLoggingAttributes(final ConnectorNode connector) {
        connector.setCustomLoggingAttributes(resolveProviderLoggingAttributes(connector.getIdentifier()));
    }

    private Map<String, String> resolveProviderLoggingAttributes(final String connectorId) {
        if (configurationProvider == null) {
            return Map.of();
        }
        try {
            final Map<String, String> attributes = configurationProvider.getLoggingAttributes(connectorId);
            if (attributes == null || attributes.isEmpty()) {
                return Map.of();
            }
            if (attributes.size() > CUSTOM_LOGGING_ATTRIBUTE_CARDINALITY_WARN_THRESHOLD) {
                logger.warn("ConnectorConfigurationProvider [{}] supplied {} logging attributes for connector [{}] which exceeds the soft threshold of {}; "
                                + "high-cardinality attributes can degrade MDC logging and OpenTelemetry metric backends",
                        configurationProvider.getClass().getSimpleName(), attributes.size(), connectorId, CUSTOM_LOGGING_ATTRIBUTE_CARDINALITY_WARN_THRESHOLD);
            }
            return attributes;
        } catch (final Exception e) {
            logger.warn("ConnectorConfigurationProvider [{}] threw while computing logging attributes for connector [{}]; using empty map: {}",
                    configurationProvider.getClass().getSimpleName(), connectorId, e.getMessage(), e);
            return Map.of();
        }
    }

    @Override
    public ConnectorStateTransition createStateTransition(final String type, final String id) {
        final String componentDescription = "StandardConnectorNode[id=" + id + ", type=" + type + "]";
        return new StandardConnectorStateTransition(componentDescription);
    }

    @Override
    public FrameworkConnectorInitializationContextBuilder createInitializationContextBuilder() {
        return new StandardConnectorInitializationContext.Builder();
    }

    @Override
    public void verifyStoreAsset(final ConnectorNode connector) {
        if (connector.getCurrentState() == ConnectorState.DRAINING) {
            throw new IllegalStateException("Cannot store an asset for " + connector + " while it is draining FlowFiles.");
        }
        if (isUpdateInProgress(connector)) {
            throw new IllegalStateException("Cannot store an asset for " + connector + " while an update to it is in progress.");
        }
    }

    @Override
    public Asset storeAsset(final String connectorId, final String assetId, final String assetName, final InputStream content) throws IOException {
        final ConnectorNode connector = connectors.get(connectorId);
        if (connector != null) {
            verifyStoreAsset(connector);
        }

        if (configurationProvider == null) {
            return assetManager.saveAsset(connectorId, assetId, assetName, content);
        }

        // When a provider is configured, delegate entirely to the provider, which should write to the AssetManager and sync to the external store.
        try {
            configurationProvider.storeAsset(connectorId, assetId, assetName, content);
        } catch (final IOException e) {
            throw e;
        } catch (final Exception e) {
            throw new IOException("Failed to store asset [" + assetName + "] to provider for connector [" + connectorId + "]", e);
        }
        logger.debug("Stored asset [nifiId={}, name={}] for connector [{}]", assetId, assetName, connectorId);

        return assetManager.getAsset(assetId)
                .orElseThrow(() -> new IOException("Asset [" + assetId + "] not found after storing for connector [" + connectorId + "]"));
    }

    @Override
    public Optional<Asset> getAsset(final String assetId) {
        return assetManager.getAsset(assetId);
    }

    @Override
    public List<Asset> getAssets(final String connectorId) {
        return assetManager.getAssets(connectorId);
    }

    @Override
    public void deleteAssets(final String connectorId) {
        final List<Asset> assets = assetManager.getAssets(connectorId);
        for (final Asset asset : assets) {
            deleteAsset(connectorId, asset.getIdentifier());
        }
    }

    @Override
    public void deleteAssets(final String connectorId, final Collection<String> assetIdentifiers) {
        if (assetIdentifiers == null || assetIdentifiers.isEmpty()) {
            return;
        }

        for (final String assetIdentifier : assetIdentifiers) {
            deleteAsset(connectorId, assetIdentifier);
        }
    }

    private void deleteAsset(final String connectorId, final String assetIdentifier) {
        try {
            if (configurationProvider != null) {
                configurationProvider.deleteAsset(connectorId, assetIdentifier);
            } else {
                assetManager.deleteAsset(assetIdentifier);
            }
        } catch (final Exception e) {
            logger.warn("Failed to delete asset [nifiUuid={}] for connector [{}]", assetIdentifier, connectorId, e);
        }
    }

    @Override
    public void syncAssetsFromProvider(final ConnectorNode connector) {
        if (configurationProvider == null) {
            return;
        }

        final String connectorId = connector.getIdentifier();

        // The update uses the Assets that were current when it started, so the provider must not replace them until the
        // update completes. applyUpdate syncs before it changes the Connector's state, so its own sync still runs.
        if (isUpdatingState(connector.getCurrentState())) {
            logger.debug("Skipping sync of assets from provider for connector [{}] while an update is in progress", connectorId);
            return;
        }

        final ReentrantLock assetLock = getAssetLock(connectorId);
        assetLock.lock();
        try {
            // Step 1: Sync Connector Assets from Provider
            logger.debug("Syncing assets from provider for connector [{}]", connectorId);
            configurationProvider.syncAssets(connectorId);

            // Step 2: Sync ConnectorNode Configuration from Provider
            syncFromProvider(connector);
        } finally {
            assetLock.unlock();
        }
    }

    private ReentrantLock getAssetLock(final String connectorId) {
        return assetLocks.computeIfAbsent(connectorId, id -> new ReentrantLock());
    }

    private void syncFromProvider(final ConnectorNode connector) {
        if (configurationProvider == null) {
            return;
        }
        // A read must not pull an external edit into the working configuration while the upgrade hook is running or
        // while an update is in progress. The hook, the update and the flow they apply have to use the configuration
        // that was current when they started. This checks the state rather than the update reservation, because
        // applyUpdate syncs while it holds the reservation, before it changes the Connector's state.
        if (isRejectableState(connector.getCurrentState())) {
            return;
        }

        final String connectorId = connector.getIdentifier();
        final Optional<ConnectorWorkingConfiguration> externalConfig = configurationProvider.load(connectorId);
        if (externalConfig.isEmpty()) {
            return;
        }

        final ConnectorWorkingConfiguration externalWorkingConfiguration = externalConfig.get();
        final String externalName = externalWorkingConfiguration.getName();
        final List<VersionedConfigurationStep> workingFlowConfiguration = externalWorkingConfiguration.getWorkingFlowConfiguration();

        if (workingFlowConfiguration == null) {
            if (externalName != null) {
                connector.setName(externalName);
            }
            return;
        }

        try {
            // Enrich provider-sourced SECRET_REFERENCE values with providerId before they are
            // converted into the in-memory ConnectorValueReference graph.
            resolveSecretReferencesFromProvider(workingFlowConfiguration);

            // Replace the complete working configuration on the connector. Routing through the connector
            // applies property migration and required defaults in memory without writing to the provider.
            connector.replaceWorkingConfiguration(workingFlowConfiguration);
        } catch (final Exception e) {
            throw new ConnectorConfigurationProviderException(
                "Failed to normalize working configuration from provider for connector [%s]".formatted(connectorId), e);
        }

        if (externalName != null) {
            connector.setName(externalName);
        }
    }

    private ConnectorWorkingConfiguration buildWorkingConfiguration(final ConnectorNode connector) {
        final ConnectorWorkingConfiguration workingConfiguration = new ConnectorWorkingConfiguration();
        workingConfiguration.setName(connector.getName());
        workingConfiguration.setWorkingFlowConfiguration(buildVersionedConfigurationSteps(connector.getWorkingFlowContext()));
        return workingConfiguration;
    }

    private List<VersionedConfigurationStep> buildVersionedConfigurationSteps(final FrameworkFlowContext flowContext) {
        if (flowContext == null) {
            return List.of();
        }

        final ConnectorConfiguration configuration = flowContext.getConfigurationContext().toConnectorConfiguration();
        final List<VersionedConfigurationStep> configurationSteps = new ArrayList<>();

        for (final NamedStepConfiguration namedStepConfiguration : configuration.getNamedStepConfigurations()) {
            final VersionedConfigurationStep versionedConfigurationStep = new VersionedConfigurationStep();
            versionedConfigurationStep.setName(namedStepConfiguration.stepName());
            versionedConfigurationStep.setProperties(toVersionedProperties(namedStepConfiguration.configuration()));
            configurationSteps.add(versionedConfigurationStep);
        }

        return configurationSteps;
    }

    private ConnectorWorkingConfiguration buildMergedWorkingConfiguration(final ConnectorNode connector, final String stepName, final StepConfiguration incomingConfiguration) {
        final ConnectorWorkingConfiguration existingConfig;
        if (configurationProvider != null) {
            final Optional<ConnectorWorkingConfiguration> externalConfig = configurationProvider.load(connector.getIdentifier());
            existingConfig = externalConfig
                .map(configuration -> normalizeProviderConfiguration(connector, configuration))
                .orElseGet(() -> buildWorkingConfiguration(connector));
        } else {
            existingConfig = buildWorkingConfiguration(connector);
        }

        final List<VersionedConfigurationStep> existingSteps = existingConfig.getWorkingFlowConfiguration() != null
            ? new ArrayList<>(existingConfig.getWorkingFlowConfiguration())
            : new ArrayList<>();

        final Map<String, Set<String>> declaredPropertiesByStep = declaredPropertiesByStep(connector);
        final List<VersionedConfigurationStep> retainedSteps = new ArrayList<>(existingSteps);

        VersionedConfigurationStep targetStep = null;
        for (final VersionedConfigurationStep step : retainedSteps) {
            if (stepName.equals(step.getName())) {
                targetStep = step;
                break;
            }
        }

        // The filter above only removes stored steps. The block below creates a missing step, so return here when the requested step is not declared.
        if (targetStep == null && !declaredPropertiesByStep.containsKey(stepName)) {
            logger.debug("Omitting configuration step [{}] from the saved configuration of {} because the current Connector does not declare it",
                stepName, connector);
            existingConfig.setWorkingFlowConfiguration(retainedSteps);
            return existingConfig;
        }

        if (targetStep == null) {
            targetStep = new VersionedConfigurationStep();
            targetStep.setName(stepName);
            targetStep.setProperties(new HashMap<>());
            retainedSteps.add(targetStep);
        }

        final Map<String, VersionedConnectorValueReference> mergedProperties = new HashMap<>(targetStep.getProperties());

        final Set<String> declaredPropertyNames = declaredPropertiesByStep.get(stepName);
        for (final Map.Entry<String, ConnectorValueReference> entry : incomingConfiguration.getPropertyValues().entrySet()) {
            if (entry.getValue() == null) {
                continue;
            }

            if (!declaredPropertyNames.contains(entry.getKey())) {
                logger.debug("Omitting property [{}] of step [{}] from the saved configuration of {} because the current Connector does not declare it",
                    entry.getKey(), stepName, connector);
                continue;
            }

            mergedProperties.put(entry.getKey(), toVersionedValueReference(entry.getValue()));
        }
        targetStep.setProperties(mergedProperties);

        existingConfig.setWorkingFlowConfiguration(retainedSteps);
        return existingConfig;
    }

    private ConnectorWorkingConfiguration normalizeProviderConfiguration(final ConnectorNode connector,
            final ConnectorWorkingConfiguration providerConfiguration) {
        final ConnectorWorkingConfiguration normalizedConfiguration = new ConnectorWorkingConfiguration();
        normalizedConfiguration.setName(providerConfiguration.getName());

        final List<VersionedConfigurationStep> migratedSteps =
            connector.migrateConfiguration(providerConfiguration.getWorkingFlowConfiguration());
        final Map<String, Set<String>> declaredPropertiesByStep = declaredPropertiesByStep(connector);
        if (declaredPropertiesByStep.isEmpty()) {
            normalizedConfiguration.setWorkingFlowConfiguration(migratedSteps);
            return normalizedConfiguration;
        }

        final List<VersionedConfigurationStep> retainedSteps = new ArrayList<>();
        for (final VersionedConfigurationStep step : migratedSteps) {
            final Set<String> declaredPropertyNames = declaredPropertiesByStep.get(step.getName());
            if (declaredPropertyNames == null) {
                logger.debug("Omitting configuration step [{}] from the saved configuration of {} because the current Connector does not declare it",
                    step.getName(), connector);
                continue;
            }

            final Map<String, VersionedConnectorValueReference> retainedProperties = new HashMap<>();
            if (step.getProperties() != null) {
                for (final Map.Entry<String, VersionedConnectorValueReference> propertyEntry : step.getProperties().entrySet()) {
                    if (declaredPropertyNames.contains(propertyEntry.getKey())) {
                        retainedProperties.put(propertyEntry.getKey(), propertyEntry.getValue());
                    } else {
                        logger.debug("Omitting property [{}] of step [{}] from the saved configuration of {} because the current Connector does not declare it",
                            propertyEntry.getKey(), step.getName(), connector);
                    }
                }
            }

            final VersionedConfigurationStep retainedStep = new VersionedConfigurationStep();
            retainedStep.setName(step.getName());
            retainedStep.setProperties(retainedProperties);
            retainedSteps.add(retainedStep);
        }

        normalizedConfiguration.setWorkingFlowConfiguration(retainedSteps);
        return normalizedConfiguration;
    }

    /**
     * Returns the property names declared by the current Connector, keyed by configuration step name.
     */
    private Map<String, Set<String>> declaredPropertiesByStep(final ConnectorNode connector) {
        final Map<String, Set<String>> declaredPropertiesByStep = new HashMap<>();
        for (final ConfigurationStep configurationStep : connector.getConfigurationSteps()) {
            final Set<String> propertyNames = new HashSet<>();
            for (final ConnectorPropertyGroup propertyGroup : configurationStep.getPropertyGroups()) {
                for (final ConnectorPropertyDescriptor descriptor : propertyGroup.getProperties()) {
                    propertyNames.add(descriptor.getName());
                }
            }

            declaredPropertiesByStep.put(configurationStep.getName(), propertyNames);
        }

        return declaredPropertiesByStep;
    }

    private Map<String, VersionedConnectorValueReference> toVersionedProperties(final StepConfiguration configuration) {
        final Map<String, VersionedConnectorValueReference> versionedProperties = new HashMap<>();
        for (final Map.Entry<String, ConnectorValueReference> entry : configuration.getPropertyValues().entrySet()) {
            final ConnectorValueReference valueReference = entry.getValue();
            if (valueReference != null) {
                versionedProperties.put(entry.getKey(), toVersionedValueReference(valueReference));
            }
        }
        return versionedProperties;
    }

    private VersionedConnectorValueReference toVersionedValueReference(final ConnectorValueReference valueReference) {
        final VersionedConnectorValueReference versionedReference = new VersionedConnectorValueReference();
        versionedReference.setValueType(valueReference.getValueType().name());

        switch (valueReference) {
            case StringLiteralValue stringLiteral -> versionedReference.setValue(stringLiteral.getValue());
            case AssetReference assetReference -> versionedReference.setAssetIds(assetReference.getAssetIdentifiers());
            case SecretReference secretReference -> {
                versionedReference.setProviderId(secretReference.getProviderId());
                versionedReference.setProviderName(secretReference.getProviderName());
                versionedReference.setSecretName(secretReference.getSecretName());
                versionedReference.setFullyQualifiedSecretName(secretReference.getFullyQualifiedName());
            }
        }

        return versionedReference;
    }

    private StepConfiguration toStepConfiguration(final VersionedConfigurationStep step) {
        final Map<String, ConnectorValueReference> propertyValues = new HashMap<>();
        final Map<String, VersionedConnectorValueReference> versionedProperties = step.getProperties();
        if (versionedProperties != null) {
            for (final Map.Entry<String, VersionedConnectorValueReference> entry : versionedProperties.entrySet()) {
                final VersionedConnectorValueReference versionedValueReference = entry.getValue();
                if (versionedValueReference != null) {
                    propertyValues.put(entry.getKey(), toConnectorValueReference(versionedValueReference));
                }
            }
        }
        return new StepConfiguration(propertyValues);
    }

    private ConnectorValueReference toConnectorValueReference(final VersionedConnectorValueReference versionedReference) {
        final ConnectorValueType valueType = ConnectorValueType.valueOf(versionedReference.getValueType());
        return switch (valueType) {
            case STRING_LITERAL -> new StringLiteralValue(versionedReference.getValue());
            case ASSET_REFERENCE -> new AssetReference(versionedReference.getAssetIds());
            case SECRET_REFERENCE -> new SecretReference(versionedReference.getProviderId(), versionedReference.getProviderName(),
                versionedReference.getSecretName(), versionedReference.getFullyQualifiedSecretName());
        };
    }

    /**
     * Resolves the {@code providerId} on SECRET_REFERENCE entries that arrive from a
     * {@link ConnectorConfigurationProvider} with only {@code providerName} populated. Provider
     * implementations may legitimately omit {@code providerId} because it is a runtime-assigned
     * UUID; the framework alone has the {@link FlowManager} state needed to map a provider name
     * back to its identifier. Other fields (such as {@code secretName}) are the responsibility of
     * the provider and pass through unchanged.
     *
     * <p>This is invoked at the two boundaries where provider-sourced configuration enters the
     * framework (the working config returned by {@link ConnectorConfigurationProvider#load(String)}
     * and the working config returned by {@link ConnectorConfigurationProvider#getSyncDirective}).</p>
     *
     * <p>Mutates the supplied references in place. References that already have a non-null
     * {@code providerId} are left alone. References whose {@code providerName} cannot be
     * unambiguously resolved are also left with a {@code null} {@code providerId} so that the UI
     * can surface the SECRET_REFERENCE as invalid; see {@link #findProviderIdByName(String)}.</p>
     *
     * @param steps the configuration steps loaded from the provider; may be {@code null} or empty
     */
    private void resolveSecretReferencesFromProvider(final List<VersionedConfigurationStep> steps) {
        if (steps == null) {
            return;
        }
        logger.debug("Resolving SECRET_REFERENCE providerIds across {} configuration step(s)", steps.size());
        for (final VersionedConfigurationStep step : steps) {
            if (step == null || step.getProperties() == null) {
                continue;
            }

            for (final VersionedConnectorValueReference valueReference : step.getProperties().values()) {
                if (valueReference == null) {
                    continue;
                }
                if (!ConnectorValueType.SECRET_REFERENCE.name().equals(valueReference.getValueType())) {
                    continue;
                }
                if (valueReference.getProviderId() != null || valueReference.getProviderName() == null) {
                    continue;
                }

                valueReference.setProviderId(findProviderIdByName(valueReference.getProviderName()));
            }
        }
    }

    /**
     * Resolves a parameter provider id by name, but only when the name unambiguously identifies a
     * single provider in the current flow. If zero or more than one parameter provider matches the
     * given name, returns {@code null} so that the SECRET_REFERENCE will be surfaced as invalid in
     * the UI and the user can re-configure it explicitly.
     *
     * <p>Package-private for testing. Production callers should access this method via
     * {@link #resolveSecretReferencesFromProvider}.</p>
     *
     * @param providerName the parameter provider name to resolve; may be {@code null}
     * @return the matching parameter provider identifier when exactly one provider has the given
     *         name; {@code null} when {@code providerName} is {@code null}, no provider matches,
     *         or multiple providers share the name
     */
    String findProviderIdByName(final String providerName) {
        if (flowManager == null || providerName == null) {
            return null;
        }
        final List<String> matches = new ArrayList<>();
        for (final ParameterProviderNode parameterProviderNode : flowManager.getAllParameterProviders()) {
            if (providerName.equals(parameterProviderNode.getName())) {
                matches.add(parameterProviderNode.getIdentifier());
            }
        }
        if (matches.isEmpty()) {
            logger.warn("No parameter provider found with name [{}]; SECRET_REFERENCE providerId will remain null", providerName);
            return null;
        }
        if (matches.size() > 1) {
            logger.warn("Multiple ({}) parameter providers found with name [{}] (ids={}); SECRET_REFERENCE providerId cannot be unambiguously resolved and will remain null",
                    matches.size(), providerName, matches);
            return null;
        }
        final String resolvedId = matches.getFirst();
        logger.debug("Resolved parameter provider name [{}] to id [{}]", providerName, resolvedId);
        return resolvedId;
    }
}
