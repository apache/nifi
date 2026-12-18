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

import org.apache.nifi.asset.Asset;
import org.apache.nifi.authorization.Resource;
import org.apache.nifi.authorization.resource.Authorizable;
import org.apache.nifi.authorization.resource.ResourceFactory;
import org.apache.nifi.authorization.resource.ResourceType;
import org.apache.nifi.bundle.BundleCoordinate;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.ConfigVerificationResult.Outcome;
import org.apache.nifi.components.DescribedValue;
import org.apache.nifi.components.ValidationResult;
import org.apache.nifi.components.connector.components.FlowContext;
import org.apache.nifi.components.connector.components.ParameterContextFacade;
import org.apache.nifi.components.connector.migration.ConnectorMigrationContext;
import org.apache.nifi.components.connector.migration.MigratableConnector;
import org.apache.nifi.components.state.Scope;
import org.apache.nifi.components.state.StateManager;
import org.apache.nifi.components.state.StateManagerProvider;
import org.apache.nifi.components.state.StateMap;
import org.apache.nifi.components.validation.DisabledServiceValidationResult;
import org.apache.nifi.components.validation.ValidationState;
import org.apache.nifi.components.validation.ValidationStatus;
import org.apache.nifi.components.validation.ValidationTrigger;
import org.apache.nifi.connectable.FlowFileActivity;
import org.apache.nifi.connectable.FlowFileTransferCounts;
import org.apache.nifi.connectable.Port;
import org.apache.nifi.controller.ProcessorNode;
import org.apache.nifi.controller.flow.FlowManager;
import org.apache.nifi.controller.queue.DropFlowFileStatus;
import org.apache.nifi.controller.queue.QueueSize;
import org.apache.nifi.controller.service.ControllerServiceNode;
import org.apache.nifi.engine.FlowEngine;
import org.apache.nifi.flow.Bundle;
import org.apache.nifi.flow.ScheduledState;
import org.apache.nifi.flow.VersionedConfigurationStep;
import org.apache.nifi.flow.VersionedConnector;
import org.apache.nifi.flow.VersionedConnectorValueReference;
import org.apache.nifi.flow.VersionedControllerService;
import org.apache.nifi.flow.VersionedExternalFlow;
import org.apache.nifi.flow.VersionedParameterContext;
import org.apache.nifi.flow.VersionedProcessGroup;
import org.apache.nifi.flow.VersionedProcessor;
import org.apache.nifi.groups.ProcessGroup;
import org.apache.nifi.groups.RemoteProcessGroup;
import org.apache.nifi.groups.ResumeComponentState;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.logging.GroupedComponent;
import org.apache.nifi.migration.StandardConnectorPropertyConfiguration;
import org.apache.nifi.nar.ExtensionManager;
import org.apache.nifi.nar.NarCloseable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.stream.Collectors;

public class StandardConnectorNode implements ConnectorNode, GroupedComponent {
    private static final Logger logger = LoggerFactory.getLogger(StandardConnectorNode.class);

    static final String FLOW_EVOLUTION_VALIDATION_SUBJECT = "Flow Evolution";
    static final String MANAGED_FLOW_RESTORE_VALIDATION_SUBJECT = "Managed Flow Restore";
    private static final String MANAGED_FLOW_RESTORE_FAILED_EXPLANATION =
        "The managed flow could not be restored; see the NiFi logs for the cause, and restart NiFi so queued FlowFiles rejoin the restored connections before starting";

    private static final Set<org.apache.nifi.controller.ScheduledState> STOPPED_STATES =
            EnumSet.of(org.apache.nifi.controller.ScheduledState.STOPPED, org.apache.nifi.controller.ScheduledState.DISABLED);

    private final String identifier;
    private final FlowManager flowManager;
    private final ExtensionManager extensionManager;
    private final StateManagerProvider stateManagerProvider;
    private final Authorizable parentAuthorizable;
    private volatile ConnectorDetails connectorDetails;
    private volatile String componentType;
    private final String componentCanonicalClass;
    private volatile BundleCoordinate bundleCoordinate;
    private final ConnectorStateTransition stateTransition;
    private final AtomicReference<String> versionedComponentId = new AtomicReference<>();
    private final FlowContextFactory flowContextFactory;
    private final ConnectorFlowSnapshotMapper snapshotMapper;
    private volatile FrameworkFlowContext activeFlowContext;
    private final ConnectorFlowEvolution flowEvolution;

    private final AtomicReference<ValidationState> validationState = new AtomicReference<>(new ValidationState(ValidationStatus.VALIDATING, Collections.emptyList()));
    private final ConnectorValidationTrigger validationTrigger;
    private volatile boolean extensionMissing;
    private volatile boolean managedFlowRestoreFailed;
    private volatile boolean triggerValidation = true;
    private final AtomicReference<CompletableFuture<Void>> drainFutureRef = new AtomicReference<>();
    private volatile ValidationResult unresolvedBundleValidationResult = null;
    private volatile Map<String, SecretReference> unresolvedParameterSecretReferences = Map.of();
    private volatile ConnectorState preUpdateDesiredState;

    private final Object workingFlowContextLock = new Object();
    private volatile WorkingFlowContextState workingFlowContextState = new WorkingFlowContextState(null);
    private boolean workingContextReplacementInProgress;

    private volatile String name;
    private volatile FrameworkConnectorInitializationContext initializationContext;

    // Serializes Connector start and stop invocations so that a stop request cannot complete before an in-flight start invocation returns.
    private final ReentrantLock componentLifecycleLock = new ReentrantLock();
    private final Object loggingAttributesLock = new Object();
    private volatile Map<String, String> customLoggingAttributes = Map.of();
    private volatile Map<String, String> mergedLoggingAttributes = Map.of();

    public StandardConnectorNode(final String identifier, final FlowManager flowManager, final ExtensionManager extensionManager,
        final StateManagerProvider stateManagerProvider, final Authorizable parentAuthorizable, final ConnectorDetails connectorDetails,
        final String componentType, final String componentCanonicalClass, final MutableConnectorConfigurationContext configurationContext,
        final ConnectorStateTransition stateTransition, final FlowContextFactory flowContextFactory, final ConnectorFlowSnapshotMapper snapshotMapper,
        final ConnectorValidationTrigger validationTrigger, final boolean extensionMissing) {
        this.identifier = identifier;
        this.flowManager = flowManager;
        this.extensionManager = extensionManager;
        this.stateManagerProvider = stateManagerProvider;
        this.parentAuthorizable = parentAuthorizable;
        this.connectorDetails = connectorDetails;
        this.componentType = componentType;
        this.componentCanonicalClass = componentCanonicalClass;
        this.bundleCoordinate = connectorDetails.getBundleCoordinate();
        this.stateTransition = stateTransition;
        this.flowContextFactory = flowContextFactory;
        this.snapshotMapper = snapshotMapper;
        this.validationTrigger = validationTrigger;
        this.extensionMissing = extensionMissing;

        this.name = connectorDetails.getConnector().getClass().getSimpleName();

        final Bundle activeFlowBundle = new Bundle(bundleCoordinate.getGroup(), bundleCoordinate.getId(), bundleCoordinate.getVersion());
        this.activeFlowContext = flowContextFactory.createActiveFlowContext(identifier, connectorDetails.getComponentLog(), activeFlowBundle);
        this.flowEvolution = new ConnectorFlowEvolution(new EvolvingConnectorAdapter(), stateTransition);

        rebuildLoggingAttributes();
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public void setName(final String name) {
        this.name = name;
        rebuildLoggingAttributes();
    }

    /**
     * Returns the {@link ProcessGroup} that holds the connector-managed flow (the connector's active
     * managed root group), or {@code null} before the active flow context has been established.
     *
     * <p>This serves two purposes:
     * <ul>
     *   <li>It satisfies the {@link GroupedComponent} contract. The connector's own {@code ComponentLog}
     *       uses a {@code StandardLoggingContext} bound to this node (see {@code ExtensionBuilder}), so the
     *       connector's own log lines source their MDC from this group's
     *       {@link ProcessGroup#getLoggingAttributes() logging attributes}.</li>
     *   <li>It is the target onto which {@link #rebuildLoggingAttributes()} pushes the merged connector
     *       logging attributes (via {@link ProcessGroup#setConnectorLoggingAttributes(Map)}); those then
     *       cascade down the managed flow so components running inside it inherit the connector MDC through
     *       their own logging contexts.</li>
     * </ul>
     *
     * @return the connector's managed root process group, or {@code null} before the active flow context
     *         has been established
     */
    @Override
    public ProcessGroup getProcessGroup() {
        final FrameworkFlowContext context = activeFlowContext;
        return context == null ? null : context.getManagedProcessGroup();
    }

    /**
     * Replaces the connector-supplied custom logging attributes. Reserved keys (those used by the
     * framework, see {@link ConnectorLoggingAttribute}) are filtered out and a WARN is logged for
     * each dropped entry.
     *
     * @param attributes the proposed custom attributes; {@code null} or empty clears the current set
     */
    @Override
    public void setCustomLoggingAttributes(final Map<String, String> attributes) {
        final Map<String, String> filtered = filterReservedKeys(attributes);

        synchronized (loggingAttributesLock) {
            this.customLoggingAttributes = filtered;
        }
        rebuildLoggingAttributes();
    }

    /**
     * Returns an immutable snapshot of the merged framework + custom logging attributes currently
     * advertised by this connector. The framework keys are populated by the framework from the
     * connector's identifier, name, component type, and bundle coordinate.
     *
     * @return an immutable map of the connector's merged framework and custom logging attributes; never {@code null}
     */
    @Override
    public Map<String, String> getLoggingAttributes() {
        return mergedLoggingAttributes;
    }

    private Map<String, String> filterReservedKeys(final Map<String, String> attributes) {
        if (attributes == null || attributes.isEmpty()) {
            return Map.of();
        }
        final Map<String, String> filtered = new HashMap<>(attributes.size());
        for (final Map.Entry<String, String> entry : attributes.entrySet()) {
            final String key = entry.getKey();
            if (key == null || key.isEmpty()) {
                continue;
            }
            if (ConnectorLoggingAttribute.isReserved(key)) {
                logger.warn("{} attempted to set reserved logging attribute [{}]; dropping the entry. Reserved keys are managed by the framework.", this, key);
                continue;
            }
            filtered.put(key, entry.getValue());
        }
        return Collections.unmodifiableMap(filtered);
    }

    private void rebuildLoggingAttributes() {
        final Map<String, String> merged;
        final Map<String, String> custom;
        synchronized (loggingAttributesLock) {
            custom = customLoggingAttributes;
            merged = new HashMap<>(custom.size() + ConnectorLoggingAttribute.values().length);
            merged.putAll(custom);
            // Framework keys are applied last so they always win against any not-yet-filtered overlap.
            merged.put(ConnectorLoggingAttribute.CONNECTOR_ID.getAttribute(), identifier);
            merged.put(ConnectorLoggingAttribute.CONNECTOR_NAME.getAttribute(), name == null ? "" : name);
            merged.put(ConnectorLoggingAttribute.CONNECTOR_COMPONENT.getAttribute(), componentCanonicalClass == null ? "" : componentCanonicalClass);
            if (bundleCoordinate != null) {
                merged.put(ConnectorLoggingAttribute.CONNECTOR_BUNDLE_GROUP.getAttribute(), bundleCoordinate.getGroup());
                merged.put(ConnectorLoggingAttribute.CONNECTOR_BUNDLE_ARTIFACT.getAttribute(), bundleCoordinate.getId());
                merged.put(ConnectorLoggingAttribute.CONNECTOR_BUNDLE_VERSION.getAttribute(), bundleCoordinate.getVersion());
            }
            this.mergedLoggingAttributes = Collections.unmodifiableMap(merged);
        }

        pushLoggingAttributesToManagedFlow(merged);
    }

    private void pushLoggingAttributesToManagedFlow(final Map<String, String> attributes) {
        final ProcessGroup managedProcessGroup = getProcessGroup();
        if (managedProcessGroup != null) {
            managedProcessGroup.setConnectorLoggingAttributes(attributes);
        }
    }

    @Override
    public void transitionStateForUpdating() {
        if (getCurrentState() == ConnectorState.TROUBLESHOOTING) {
            throw new IllegalStateException("Cannot apply an update to " + this + " while it is in Troubleshooting mode; exit Troubleshooting mode before applying updates.");
        }

        final ConnectorState initialState = getCurrentState();
        if (initialState == ConnectorState.UPDATING || initialState == ConnectorState.PREPARING_FOR_UPDATE) {
            return;
        }

        preUpdateDesiredState = getDesiredState();
        stateTransition.setDesiredState(ConnectorState.UPDATING);
        stateTransition.setCurrentState(ConnectorState.PREPARING_FOR_UPDATE);
    }

    @Override
    public void prepareForUpdate() throws FlowUpdateException {
        if (getCurrentState() != ConnectorState.PREPARING_FOR_UPDATE) {
            throw new IllegalStateException("Cannot prepare update for " + this + " because its state is currently " + getCurrentState()
                                            + "; it must be PREPARING_FOR_UPDATE.");
        }
        // An evolution is applied with the connector desired RUNNING, because only a start request begins an evolution.
        final ConnectorState desiredState = getDesiredState();
        final boolean evolving = desiredState == ConnectorState.RUNNING && flowEvolution.isApplyingEvolvedFlow();
        if (desiredState != ConnectorState.UPDATING && !evolving) {
            throw new IllegalStateException("Cannot prepare update for " + this + " because its desired state is currently " + desiredState
                                            + "; it must be UPDATING.");
        }

        logger.debug("Preparing {} for update", this);
        final WorkingFlowContextState workingContextState = acquireWorkingFlowContext();
        final FrameworkFlowContext workingContext = workingContextState.getContext();
        try {
            try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
                getConnector().prepareForUpdate(workingContext, activeFlowContext);
                stateTransition.setCurrentState(ConnectorState.UPDATING);
                logger.debug("Successfully prepared {} for update", this);
            } catch (final Throwable t) {
                logger.error("Failed to prepare update for {}", this, t);

                try {
                    abortUpdate(t);
                } catch (final Throwable abortFailure) {
                    logger.error("Failed to abort update preparation for {}", this, abortFailure);
                }

                throw t;
            }
        } finally {
            releaseWorkingFlowContext(workingContextState);
        }
    }

    @Override
    public ConnectorConfiguration applyMigratedConfiguration(final MutableConnectorConfigurationContext mergedConfiguration) throws FlowUpdateException {
        if (initializationContext == null) {
            throw new IllegalStateException("Cannot apply migrated configuration because " + this + " has not been initialized yet.");
        }
        Objects.requireNonNull(mergedConfiguration, "Merged configuration is required");

        logger.debug("Applying migrated configuration to {}", this);
        // mergedConfiguration is the working configuration the connector mutated through the migration context. It was
        // seeded with a clone of this connector's active configuration, so it already holds the fully-merged result of
        // every setProperties/replaceProperties call the connector made. The clone is the working flow context that
        // drives Connector.applyUpdate(working, active) below. The live active configuration is intentionally left
        // untouched at this point: the framework only commits the merged configuration onto the active configuration
        // after the state-migration phase has also succeeded (see commitMigratedConfiguration). This means a failure in
        // migrateState(...) or in applying the staged component states can be rolled back simply by restoring the
        // initial flow, without having to revert any active-configuration mutations.
        mergedConfiguration.resolvePropertyValues();

        final FrameworkFlowContext migrationWorkingContext = flowContextFactory.createWorkingFlowContext(
                identifier, connectorDetails.getComponentLog(), mergedConfiguration, activeFlowContext.getBundle());

        try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
            // Same applyUpdate(...) call signature the framework uses for regular working->active updates. The connector
            // calls getInitializationContext().updateFlow(activeFlowContext, ...) inside applyUpdate(...); the
            // activeFlowContext here is the real FrameworkFlowContext, so updateFlow(...) installs the rebuilt managed
            // flow normally (it is only the migration-scoped wrapper handed to migrateConfiguration/migrateState that
            // refuses updateFlow(...)).
            getConnector().applyUpdate(migrationWorkingContext, activeFlowContext);
        } catch (final FlowUpdateException e) {
            throw e;
        } catch (final Throwable t) {
            throw new FlowUpdateException("Failed to apply migrated configuration for " + this, t);
        }

        logger.info("Applied migrated configuration to {}; managed Process Group has been rebuilt and the merged"
                + " configuration is pending commit", this);
        return mergedConfiguration.toConnectorConfiguration();
    }

    @Override
    public void commitMigratedConfiguration(final ConnectorConfiguration mergedConfiguration) {
        if (initializationContext == null) {
            throw new IllegalStateException("Cannot commit migrated configuration because " + this + " has not been initialized yet.");
        }
        Objects.requireNonNull(mergedConfiguration, "Merged configuration is required");

        // Replace the active configuration with the merged configuration, including any properties the connector removed
        // during migration, then capture a fresh authoritative snapshot. Flow saves write the active configuration and the
        // managed flow from that snapshot, so this is the durability boundary of the two-phase migration: once this commit
        // runs the migration is part of the persisted flow and will be restored on every restart via inheritConfiguration(...).
        // The migration manager rolls back the managed flow if commit fails, so a failed capture restores the pre-migration
        // active configuration to match it.
        final ConnectorConfiguration preMigrationConfiguration = activeFlowContext.getConfigurationContext().toConnectorConfiguration();
        replaceActiveConfiguration(mergedConfiguration);
        try {
            captureAuthoritativeSnapshot();
        } catch (final RuntimeException e) {
            try {
                replaceActiveConfiguration(preMigrationConfiguration);
            } catch (final RuntimeException restoreFailure) {
                e.addSuppressed(restoreFailure);
            }

            throw e;
        }

        resetValidationState();
        recreateWorkingFlowContext();

        logger.info("Committed migrated configuration onto active configuration for {}", this);
    }

    /**
     * Replaces the complete active configuration, so a step that the given configuration does not contain is removed.
     */
    private void replaceActiveConfiguration(final ConnectorConfiguration configuration) {
        final Map<String, StepConfiguration> stepConfigurations = new LinkedHashMap<>();
        for (final NamedStepConfiguration stepConfig : configuration.getNamedStepConfigurations()) {
            stepConfigurations.put(stepConfig.stepName(), stepConfig.configuration());
        }

        activeFlowContext.getConfigurationContext().replaceConfiguration(stepConfigurations);
    }

    @Override
    public void inheritConfiguration(final List<VersionedConfigurationStep> activeConfig, final List<VersionedConfigurationStep> workingConfig,
                final Bundle flowContextBundle) throws FlowUpdateException {

        logger.debug("Inheriting configuration for {}", this);

        // Give the Connector a chance to evolve its persisted property/step names before we build the runtime
        // configuration contexts. Active and working configs are migrated independently because they can diverge.
        final Map<String, StepConfiguration> migratedActiveProperties = migrateProperties(activeConfig);
        final Map<String, StepConfiguration> migratedWorkingProperties = migrateProperties(workingConfig);

        final MutableConnectorConfigurationContext activeSeedContext = createConfigurationContext(migratedActiveProperties);
        final FrameworkFlowContext inheritContext = flowContextFactory.createWorkingFlowContext(identifier, connectorDetails.getComponentLog(), activeSeedContext, flowContextBundle);

        // Apply the active configuration. This restores activeFlowContext to migratedActiveProperties and internally
        // rebuilds workingFlowContext aliased to activeFlowContext's configuration; we discard that alias below and
        // construct an independent working context so active and working do not share configuration state when the
        // two lists actually diverge.
        applyUpdate(inheritContext);

        // Replace the working context that applyUpdate created aliased to active with an independent context
        // seeded from migratedWorkingProperties. Then fire onConfigurationStepConfigured for every step so
        // renamed steps trigger the flow-builder callback under their new name and any value-derived flow
        // state (resolved asset paths, secret values, etc.) is populated against the fresh working context.
        final MutableConnectorConfigurationContext workingConfigContext = createConfigurationContext(migratedWorkingProperties);
        final WorkingFlowContextState independentWorkingContextState = installReplacementWorkingFlowContext(workingConfigContext, flowContextBundle, true);
        final FrameworkFlowContext independentWorkingContext = independentWorkingContextState.getContext();

        getComponentLog().info("Working Flow Context has been rebuilt with independent configuration");

        try {
            for (final String stepName : migratedWorkingProperties.keySet()) {
                notifyStepConfigured(stepName, independentWorkingContext);
            }
        } finally {
            releaseWorkingFlowContext(independentWorkingContextState);
        }

        logger.debug("Successfully inherited configuration for {}", this);
    }

    /**
     * Loads migrated active configuration without calling {@code applyUpdate}, so a restored pre-upgrade flow is not
     * replaced by the upgraded connector's flow.
     */
    private void loadActiveConfigurationWithoutRebuildingFlow(final List<VersionedConfigurationStep> activeConfig) {
        final Map<String, StepConfiguration> migratedActiveProperties = migrateProperties(activeConfig);
        for (final Map.Entry<String, StepConfiguration> step : migratedActiveProperties.entrySet()) {
            activeFlowContext.getConfigurationContext().replaceProperties(step.getKey(), step.getValue());
        }
    }

    /**
     * Loads migrated working configuration into a new working context copied from the Active flow, without calling
     * {@code applyUpdate}.
     */
    private void loadWorkingConfigurationWithoutRebuildingFlow(final List<VersionedConfigurationStep> workingConfig) throws FlowUpdateException {
        final Map<String, StepConfiguration> migratedWorkingProperties = migrateProperties(workingConfig);
        final MutableConnectorConfigurationContext workingConfigContext = createConfigurationContext(migratedWorkingProperties);
        final WorkingFlowContextState independentWorkingContextState = installReplacementWorkingFlowContext(workingConfigContext, loadedBundle(), true);
        try {
            for (final String stepName : migratedWorkingProperties.keySet()) {
                notifyStepConfigured(stepName, independentWorkingContextState.getContext());
            }
        } finally {
            releaseWorkingFlowContext(independentWorkingContextState);
        }
        resetValidationState();
    }

    /**
     * Removes the current working process group before creating its replacement. Working-context copies reuse the same
     * connection identifiers as the active flow, and the cluster load-balance client registry allows only one
     * registration per connection ID, so the previous group must be gone before the factory copies the active group.
     * The published working context is never set to null: callers that arrive while the previous group is being
     * destroyed still see that context, and callers that arrive while the replacement is created wait on the monitor.
     */
    private WorkingFlowContextState installReplacementWorkingFlowContext(final MutableConnectorConfigurationContext configurationContext, final Bundle bundle, final boolean incrementUseCount) {
        final WorkingFlowContextState previousWorkingFlowContextState;
        final boolean destroyPrevious;
        synchronized (workingFlowContextLock) {
            while (workingContextReplacementInProgress) {
                try {
                    workingFlowContextLock.wait();
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while waiting to replace the working flow context of " + this, e);
                }
            }

            workingContextReplacementInProgress = true;
            previousWorkingFlowContextState = workingFlowContextState;
            previousWorkingFlowContextState.retire();
            destroyPrevious = previousWorkingFlowContextState.claimDestruction();
        }

        if (destroyPrevious) {
            destroyWorkingContext(previousWorkingFlowContextState.getContext());
        }

        final WorkingFlowContextState replacementWorkingFlowContextState;
        synchronized (workingFlowContextLock) {
            try {
                final FrameworkFlowContext replacementWorkingFlowContext = flowContextFactory.createWorkingFlowContext(identifier,
                    connectorDetails.getComponentLog(), configurationContext, bundle);
                replacementWorkingFlowContextState = new WorkingFlowContextState(replacementWorkingFlowContext);
                if (incrementUseCount) {
                    replacementWorkingFlowContextState.incrementUseCount();
                }
                workingFlowContextState = replacementWorkingFlowContextState;
            } finally {
                workingContextReplacementInProgress = false;
                workingFlowContextLock.notifyAll();
            }
        }

        getComponentLog().info("Working Flow Context has been set");
        return replacementWorkingFlowContextState;
    }

    private Map<String, StepConfiguration> migrateProperties(final List<VersionedConfigurationStep> flowConfiguration) {
        return migrateProperties(getConnector(), toStepConfigurations(flowConfiguration));
    }

    private Map<String, StepConfiguration> toStepConfigurations(final List<VersionedConfigurationStep> flowConfiguration) {
        // Preserve persisted step order so the notifyStepConfigured loop in inheritConfiguration fires in a
        // deterministic order matching the flow definition. A serialized flow omits a configuration list that was
        // never written, so a missing list is an empty configuration.
        final List<VersionedConfigurationStep> persistedConfiguration = flowConfiguration == null ? List.of() : flowConfiguration;
        final Map<String, StepConfiguration> stepConfigurations = new LinkedHashMap<>();
        for (final VersionedConfigurationStep versionedConfigStep : persistedConfiguration) {
            stepConfigurations.put(versionedConfigStep.getName(), new StepConfiguration(toValueReferenceMap(versionedConfigStep)));
        }

        return stepConfigurations;
    }

    private Map<String, StepConfiguration> migrateProperties(final Connector connector, final Map<String, StepConfiguration> initial) {
        final Set<String> persistedStepNames = new LinkedHashSet<>(initial.keySet());
        final Map<String, StepConfiguration> migratedProperties = migratePersistedProperties(connector, initial);
        return applyMissingRequiredPropertyDefaults(migratedProperties, persistedStepNames, connector.getConfigurationSteps());
    }

    private Map<String, StepConfiguration> migratePersistedProperties(final Connector connector, final Map<String, StepConfiguration> initial) {
        final StandardConnectorPropertyConfiguration propertyConfiguration = new StandardConnectorPropertyConfiguration(initial, this.toString());
        // During a version change the identifier is still registered to the previous version's ClassLoader, so the Connector's own ClassLoader is used
        try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(connector.getClass().getClassLoader())) {
            connector.migrateProperties(propertyConfiguration);
            return retainDeclaredProperties(propertyConfiguration.getMutatedProperties(), connector.getConfigurationSteps());
        }
    }

    /**
     * Migrates the persisted Active configuration for the flow that a previous version installed. Unlike the Active
     * configuration, it keeps the properties that the current version no longer declares, because that flow may still
     * need them. The caller sets the Connector's NAR ClassLoader.
     */
    private MutableConnectorConfigurationContext createPreUpgradeConfigurationContext(final List<VersionedConfigurationStep> persistedActiveConfiguration) {
        final Map<String, StepConfiguration> initial = toStepConfigurations(persistedActiveConfiguration);
        final Set<String> persistedStepNames = new LinkedHashSet<>(initial.keySet());
        final StandardConnectorPropertyConfiguration propertyConfiguration = new StandardConnectorPropertyConfiguration(initial, this.toString());
        getConnector().migrateProperties(propertyConfiguration);
        final Map<String, StepConfiguration> migratedProperties = applyMissingRequiredPropertyDefaults(propertyConfiguration.getMutatedProperties(),
            persistedStepNames, getConnector().getConfigurationSteps());
        return createConfigurationContext(migratedProperties);
    }

    @Override
    public List<VersionedConfigurationStep> migrateConfiguration(final List<VersionedConfigurationStep> flowConfiguration) {
        return toVersionedConfigurationSteps(migratePersistedProperties(getConnector(), toStepConfigurations(flowConfiguration)));
    }

    /**
     * Fills in the default value for any required property that has no value in the migrated configuration, so a NAR
     * upgrade that adds a required property with a default does not make the Connector invalid. A step the Connector
     * removes during migration is not re-created. A declared step that is absent from both the persisted and migrated
     * configurations is newly added by this version and is created, but only if at least one required default applies.
     */
    private Map<String, StepConfiguration> applyMissingRequiredPropertyDefaults(final Map<String, StepConfiguration> migratedProperties,
            final Set<String> persistedStepNames, final List<ConfigurationStep> configurationSteps) {
        if (configurationSteps == null || configurationSteps.isEmpty()) {
            return migratedProperties;
        }

        final Map<String, StepConfiguration> propertiesWithDefaults = new LinkedHashMap<>(migratedProperties);
        for (final ConfigurationStep configurationStep : configurationSteps) {
            final String stepName = configurationStep.getName();
            final StepConfiguration existingConfiguration = propertiesWithDefaults.get(stepName);
            if (existingConfiguration == null && persistedStepNames.contains(stepName)) {
                continue;
            }

            final Map<String, ConnectorValueReference> existingValues = existingConfiguration == null ? null : existingConfiguration.getPropertyValues();
            final Map<String, ConnectorValueReference> propertyValues = existingValues == null ? new LinkedHashMap<>() : new LinkedHashMap<>(existingValues);
            boolean appliedMissingDefault = false;
            for (final ConnectorPropertyGroup propertyGroup : configurationStep.getPropertyGroups()) {
                for (final ConnectorPropertyDescriptor descriptor : propertyGroup.getProperties()) {
                    if (!descriptor.isRequired() || descriptor.getDefaultValue() == null || propertyValues.containsKey(descriptor.getName())) {
                        continue;
                    }

                    propertyValues.put(descriptor.getName(), new StringLiteralValue(descriptor.getDefaultValue()));
                    appliedMissingDefault = true;
                    logger.debug("Applied default value for required property [{}] of configuration step [{}] on {}", descriptor.getName(), stepName, this);
                }
            }

            if (appliedMissingDefault) {
                propertiesWithDefaults.put(stepName, new StepConfiguration(propertyValues));
            }
        }

        return propertiesWithDefaults;
    }

    /**
     * Drops stored configuration that the current Connector version no longer declares, so a version change that removes
     * a property or configuration step does not leave leftover values that fail validation.
     */
    private Map<String, StepConfiguration> retainDeclaredProperties(final Map<String, StepConfiguration> migratedProperties,
            final List<ConfigurationStep> configurationSteps) {
        if (configurationSteps == null || configurationSteps.isEmpty()) {
            return migratedProperties;
        }

        final Map<String, Set<String>> declaredPropertyNamesByStep = new LinkedHashMap<>();
        for (final ConfigurationStep configurationStep : configurationSteps) {
            final Set<String> declaredPropertyNames = new HashSet<>();
            for (final ConnectorPropertyGroup propertyGroup : configurationStep.getPropertyGroups()) {
                for (final ConnectorPropertyDescriptor descriptor : propertyGroup.getProperties()) {
                    declaredPropertyNames.add(descriptor.getName());
                }
            }

            declaredPropertyNamesByStep.put(configurationStep.getName(), declaredPropertyNames);
        }

        final Map<String, StepConfiguration> retainedProperties = new LinkedHashMap<>();
        for (final Map.Entry<String, StepConfiguration> entry : migratedProperties.entrySet()) {
            final String stepName = entry.getKey();
            final Set<String> declaredPropertyNames = declaredPropertyNamesByStep.get(stepName);
            if (declaredPropertyNames == null) {
                logger.debug("Omitting configuration step [{}] from {} because the current Connector does not declare it", stepName, this);
                continue;
            }

            final StepConfiguration stepConfiguration = entry.getValue();
            final Map<String, ConnectorValueReference> existingValues = stepConfiguration.getPropertyValues();
            final Map<String, ConnectorValueReference> retainedValues = new LinkedHashMap<>();
            for (final Map.Entry<String, ConnectorValueReference> propertyEntry : existingValues.entrySet()) {
                if (declaredPropertyNames.contains(propertyEntry.getKey())) {
                    retainedValues.put(propertyEntry.getKey(), propertyEntry.getValue());
                } else {
                    logger.debug("Omitting property [{}] of step [{}] from {} because the current Connector does not declare it",
                        propertyEntry.getKey(), stepName, this);
                }
            }

            retainedProperties.put(stepName, retainedValues.size() == existingValues.size()
                ? stepConfiguration
                : new StepConfiguration(retainedValues));
        }

        return retainedProperties;
    }

    private Map<String, ConnectorValueReference> toValueReferenceMap(final VersionedConfigurationStep step) {
        final Map<String, ConnectorValueReference> convertedProperties = new HashMap<>();
        if (step.getProperties() != null) {
            for (final Map.Entry<String, VersionedConnectorValueReference> entry : step.getProperties().entrySet()) {
                convertedProperties.put(entry.getKey(), createValueReference(entry.getValue()));
            }
        }
        return convertedProperties;
    }

    private List<VersionedConfigurationStep> toVersionedConfigurationSteps(final Map<String, StepConfiguration> configuration) {
        final List<VersionedConfigurationStep> versionedSteps = new ArrayList<>();
        for (final Map.Entry<String, StepConfiguration> entry : configuration.entrySet()) {
            final Map<String, VersionedConnectorValueReference> versionedProperties = new LinkedHashMap<>();
            for (final Map.Entry<String, ConnectorValueReference> propertyEntry : entry.getValue().getPropertyValues().entrySet()) {
                versionedProperties.put(propertyEntry.getKey(), createVersionedValueReference(propertyEntry.getValue()));
            }

            final VersionedConfigurationStep versionedStep = new VersionedConfigurationStep();
            versionedStep.setName(entry.getKey());
            versionedStep.setProperties(versionedProperties);
            versionedSteps.add(versionedStep);
        }

        return versionedSteps;
    }

    private MutableConnectorConfigurationContext createConfigurationContext(final Map<String, StepConfiguration> migratedConfiguration) {
        final StandardConnectorConfigurationContext configurationContext = new StandardConnectorConfigurationContext(
            initializationContext.getAssetManager(), initializationContext.getSecretsManager());

        for (final Map.Entry<String, StepConfiguration> entry : migratedConfiguration.entrySet()) {
            configurationContext.setProperties(entry.getKey(), entry.getValue());
        }

        return configurationContext;
    }

    private ConnectorValueReference createValueReference(final VersionedConnectorValueReference versionedReference) {
        final ConnectorValueType valueType = ConnectorValueType.valueOf(versionedReference.getValueType());
        return switch (valueType) {
            case STRING_LITERAL -> new StringLiteralValue(versionedReference.getValue());
            case ASSET_REFERENCE -> new AssetReference(versionedReference.getAssetIds());
            case SECRET_REFERENCE -> new SecretReference(versionedReference.getProviderId(), versionedReference.getProviderName(),
                versionedReference.getSecretName(), versionedReference.getFullyQualifiedSecretName());
        };
    }

    private VersionedConnectorValueReference createVersionedValueReference(final ConnectorValueReference valueReference) {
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

    @Override
    public void applyUpdate() throws FlowUpdateException {
        final WorkingFlowContextState workingContextState = acquireWorkingFlowContext();
        final FrameworkFlowContext contextToInherit = workingContextState.getContext();
        try {
            applyUpdate(contextToInherit);
        } catch (final FlowUpdateException e) {
            // Since we failed to update, make sure that we stop the Connector. Note that we do not do this for all
            // throwables because IllegalStateException for example indicates that we did not even attempt to perform the update.
            try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, connectorDetails.getConnector().getClass(), getIdentifier())) {
                connectorDetails.getConnector().stop(activeFlowContext);
            } catch (final Throwable stopThrowable) {
                e.addSuppressed(stopThrowable);
            }

            throw e;
        } finally {
            releaseWorkingFlowContext(workingContextState);
        }
    }

    private void applyUpdate(final FrameworkFlowContext contextToInherit) throws FlowUpdateException {
        final ConnectorState currentState = getCurrentState();
        if (currentState != ConnectorState.UPDATING) {
            throw new IllegalStateException("Cannot finish update for " + this + " because its state is currently " + currentState
                                            + "; it must be UPDATING.");
        }

        // Read before the snapshot is captured, because capturing it ends the evolution.
        final boolean evolving = flowEvolution.isApplyingEvolvedFlow();

        try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
            getConnector().applyUpdate(contextToInherit, activeFlowContext);

            // Update the active flow context based on the properties of the provided context, as the connector has now been updated.
            // The supplied context is the complete configuration, so a step it does not contain has been removed.
            replaceActiveConfiguration(contextToInherit.getConfigurationContext().toConnectorConfiguration());

            getComponentLog().info("Working Context has been applied to Active Context");
            captureAuthoritativeSnapshot();

            // The update has been completed. Tear down and recreate the working flow context to ensure it is in a clean state.
            resetValidationState();
            replaceWorkingFlowContextFromActive();
        } catch (final Throwable t) {
            logger.error("Failed to finish update for {}", this, t);
            stateTransition.setCurrentState(ConnectorState.UPDATE_FAILED);
            stateTransition.setDesiredState(ConnectorState.UPDATE_FAILED);

            throw new FlowUpdateException("Failed to finish update for " + this, t);
        }

        stateTransition.setCurrentState(ConnectorState.UPDATED);
        // An evolved connector stays desired RUNNING so that the flow saved after the apply records it as running.
        if (!evolving) {
            stateTransition.setDesiredState(ConnectorState.UPDATED);
        }

        logger.info("Successfully applied update for {}", this);
    }

    private void destroyWorkingContext(final FrameworkFlowContext context) {
        if (context == null) {
            return;
        }

        try {
            context.getManagedProcessGroup().purge().get(1, TimeUnit.MINUTES);
        } catch (final Exception e) {
            logger.warn("Failed to purge working flow context for {}", this, e);
        }

        flowManager.onProcessGroupRemoved(context.getManagedProcessGroup());
    }

    private WorkingFlowContextState acquireWorkingFlowContext() {
        synchronized (workingFlowContextLock) {
            workingFlowContextState.incrementUseCount();
            return workingFlowContextState;
        }
    }

    private void releaseWorkingFlowContext(final WorkingFlowContextState workingContextState) {
        final boolean destroyNow;
        synchronized (workingFlowContextLock) {
            destroyNow = workingContextState.decrementUseCount();
        }

        if (destroyNow) {
            destroyWorkingContext(workingContextState.getContext());
        }
    }

    @Override
    public void abortUpdate(final Throwable cause) {
        if (flowEvolution.isInProgress() || flowEvolution.hasFailed()) {
            failFlowEvolution(cause == null ? null : cause.getMessage(), cause);
            return;
        }

        stateTransition.setCurrentState(ConnectorState.UPDATE_FAILED);
        stateTransition.setDesiredState(ConnectorState.UPDATE_FAILED);

        final WorkingFlowContextState workingContextState = acquireWorkingFlowContext();
        final FrameworkFlowContext workingContext = workingContextState.getContext();
        try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
            getConnector().abortUpdate(workingContext, cause);
        } finally {
            releaseWorkingFlowContext(workingContextState);
        }

        logger.debug("Aborted update for {}", this);
    }

    @Override
    public void markInvalid(final String subject, final String explanation) {
        validationState.set(new ValidationState(ValidationStatus.INVALID, List.of(new ValidationResult.Builder()
                .subject(subject)
                .valid(false)
                .explanation(explanation)
                .build())));
    }

    @Override
    public void setConfiguration(final String stepName, final StepConfiguration configuration) throws FlowUpdateException {
        if (getCurrentState() == ConnectorState.TROUBLESHOOTING) {
            throw new IllegalStateException("Cannot modify configuration step " + stepName + " for " + this
                + " while it is in Troubleshooting mode; exit Troubleshooting mode before modifying Connector configuration.");
        }

        final FrameworkFlowContext workingContext;
        final WorkingFlowContextState workingContextState;
        synchronized (workingFlowContextLock) {
            workingContextState = this.workingFlowContextState;
            workingContext = workingContextState.getContext();
            final ConfigurationUpdateResult updateResult = workingContext.getConfigurationContext().setProperties(stepName, configuration);
            if (updateResult == ConfigurationUpdateResult.NO_CHANGES) {
                return;
            }

            workingContextState.incrementUseCount();
        }

        try {
            notifyStepConfigured(stepName, workingContext);
        } finally {
            releaseWorkingFlowContext(workingContextState);
        }
    }

    @Override
    public void replaceWorkingConfiguration(final List<VersionedConfigurationStep> workingFlowConfiguration) throws FlowUpdateException {
        final Map<String, StepConfiguration> migratedConfiguration = migrateProperties(workingFlowConfiguration);
        final Set<String> stepsToNotify = new LinkedHashSet<>(migratedConfiguration.keySet());
        final Set<String> removedStepNames = new LinkedHashSet<>();
        final FrameworkFlowContext workingContext;
        final WorkingFlowContextState workingContextState;
        synchronized (workingFlowContextLock) {
            workingContextState = this.workingFlowContextState;
            workingContext = workingContextState.getContext();
            final MutableConnectorConfigurationContext configurationContext = workingContext.getConfigurationContext();
            final ConnectorConfiguration existingConfiguration = configurationContext.toConnectorConfiguration();
            for (final NamedStepConfiguration existingStep : existingConfiguration.getNamedStepConfigurations()) {
                if (!migratedConfiguration.containsKey(existingStep.stepName())) {
                    removedStepNames.add(existingStep.stepName());
                }
            }

            final ConfigurationUpdateResult updateResult = configurationContext.replaceConfiguration(migratedConfiguration);
            final boolean configurationChanged = updateResult == ConfigurationUpdateResult.CHANGES_MADE;

            if (!configurationChanged) {
                return;
            }

            if (stepsToNotify.isEmpty()) {
                final List<ConfigurationStep> configurationSteps = getConnector().getConfigurationSteps();
                if (configurationSteps != null) {
                    for (final ConfigurationStep configurationStep : configurationSteps) {
                        stepsToNotify.add(configurationStep.getName());
                    }
                }

                if (stepsToNotify.isEmpty()) {
                    stepsToNotify.addAll(removedStepNames);
                }
            }

            workingContextState.incrementUseCount();
        }

        FlowUpdateException flowUpdateFailure = null;
        RuntimeException runtimeFailure = null;
        try {
            for (final String stepName : stepsToNotify) {
                try {
                    notifyStepConfigured(stepName, workingContext);
                } catch (final FlowUpdateException e) {
                    if (flowUpdateFailure == null) {
                        flowUpdateFailure = e;
                    } else {
                        flowUpdateFailure.addSuppressed(e);
                    }
                } catch (final RuntimeException e) {
                    if (runtimeFailure == null) {
                        runtimeFailure = e;
                    } else {
                        runtimeFailure.addSuppressed(e);
                    }
                }
            }
        } finally {
            releaseWorkingFlowContext(workingContextState);
        }

        if (flowUpdateFailure != null) {
            if (runtimeFailure != null) {
                flowUpdateFailure.addSuppressed(runtimeFailure);
            }

            throw flowUpdateFailure;
        }

        if (runtimeFailure != null) {
            throw runtimeFailure;
        }
    }

    private void notifyStepConfigured(final String stepName, final FrameworkFlowContext workingContext) throws FlowUpdateException {
        final Connector connector = connectorDetails.getConnector();
        notifyStepConfigured(connector, stepName, workingContext);
    }

    private void notifyStepConfigured(final Connector connector, final String stepName, final FrameworkFlowContext workingContext) throws FlowUpdateException {
        try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(connector.getClass().getClassLoader())) {
            logger.debug("Notifying {} of configuration change for configuration step {}", this, stepName);
            connector.onConfigurationStepConfigured(stepName, workingContext);

            logger.debug("Successfully notified {} of configuration change for step {}", this, stepName);
        } catch (final FlowUpdateException e) {
            throw e;
        } catch (final Exception e) {
            logger.error("Failed to invoke onConfigured for {}", this, e);
            throw new RuntimeException("Failed to invoke onConfigured for " + this, e);
        }
    }

    @Override
    public ConnectorState getCurrentState() {
        return stateTransition.getCurrentState();
    }

    @Override
    public ConnectorState getDesiredState() {
        return stateTransition.getDesiredState();
    }

    @Override
    public ConnectorState getPreUpdateDesiredState() {
        return preUpdateDesiredState;
    }

    @Override
    public Optional<Duration> getIdleDuration() {
        final ProcessGroup processGroup = getActiveFlowContext().getManagedProcessGroup();
        final FlowFileActivity activity = processGroup.getFlowFileActivity();
        final OptionalLong lastActivityTimestamp = activity.getLatestActivityTime();
        if (lastActivityTimestamp.isEmpty()) {
            return Optional.empty();
        }

        if (processGroup.isDataQueued()) {
            return Optional.empty();
        }

        final Duration idleDuration = Duration.ofMillis(System.currentTimeMillis() - lastActivityTimestamp.getAsLong());
        return Optional.of(idleDuration);
    }

    @Override
    public FlowFileTransferCounts getFlowFileTransferCounts() {
        return getActiveFlowContext().getManagedProcessGroup().getFlowFileActivity().getTransferCounts();
    }

    @Override
    public Future<Void> start(final FlowEngine scheduler) {
        final CompletableFuture<Void> startCompleteFuture = new CompletableFuture<>();
        start(scheduler, startCompleteFuture);
        return startCompleteFuture;
    }

    private void start(final FlowEngine scheduler, final CompletableFuture<Void> startCompleteFuture) {
        // Starting here would run the upgraded Connector's code against the pre-upgrade flow. The desired state is left
        // unchanged, so a refused start is not saved as RUNNING.
        if (isPendingFlowEvolution()) {
            startCompleteFuture.completeExceptionally(new IllegalStateException("Cannot start " + this
                + " directly because an upgrade is pending; start it through the Connector Repository so the upgrade is applied first"));
            return;
        }

        try {
            stateTransition.setDesiredState(ConnectorState.RUNNING);
            activeFlowContext.getConfigurationContext().resolvePropertyValues();
            verifyCanStart();

            boolean startScheduled = false;
            while (!startScheduled) {
                final ConnectorState currentState = getCurrentState();
                switch (currentState) {
                    case STARTING -> {
                        logger.debug("{} is already starting; adding future to pending start futures", this);
                        stateTransition.addPendingStartFuture(startCompleteFuture);
                        return;
                    }
                    case RUNNING -> {
                        logger.debug("{} is already {}; will not attempt to start", this, currentState);
                        startCompleteFuture.complete(null);
                        return;
                    }
                    case STOPPING -> {
                        // We have set the Desired State to RUNNING so when the Connector fully stops, it will be started again automatically
                        logger.info("{} is currently stopping so will not trigger Connector to start until it has fully stopped", this);
                        stateTransition.addPendingStartFuture(startCompleteFuture);
                        return;
                    }
                    case STOPPED, PREPARING_FOR_UPDATE, UPDATED, UPDATE_FAILED -> {
                        startScheduled = stateTransition.trySetCurrentState(currentState, ConnectorState.STARTING);
                        if (startScheduled) {
                            logger.info("Starting {}", this);
                        }
                    }
                    default -> {
                        logger.warn("{} is in state {} and cannot be started", this, currentState);
                        stateTransition.addPendingStartFuture(startCompleteFuture);
                        return;
                    }
                }
            }

            scheduler.schedule(() -> startComponent(scheduler, startCompleteFuture), 0, TimeUnit.SECONDS);
        } catch (final Exception e) {
            logger.error("Failed to start {}", this, e);
            startCompleteFuture.completeExceptionally(e);
        }
    }

    @Override
    public Future<Void> stop(final FlowEngine scheduler) {
        if (getCurrentState() == ConnectorState.TROUBLESHOOTING) {
            throw new IllegalStateException("Cannot stop " + this + " while it is in Troubleshooting mode; exit Troubleshooting mode to resume normal lifecycle control.");
        }

        logger.info("Stopping {}", this);
        final CompletableFuture<Void> stopCompleteFuture = new CompletableFuture<>();
        stateTransition.setDesiredState(ConnectorState.STOPPED);

        if (flowEvolution.cancelInProgress(() -> stateTransition.addPendingStopFuture(stopCompleteFuture))) {
            return stopCompleteFuture;
        }

        boolean stateUpdated = false;
        while (!stateUpdated) {
            final ConnectorState currentState = getCurrentState();
            if (currentState == ConnectorState.STOPPED) {
                logger.info("{} is already stopped.", this);
                stopCompleteFuture.complete(null);
                return stopCompleteFuture;
            }

            if (currentState == ConnectorState.STOPPING) {
                logger.debug("{} is already stopping; adding future to pending stop futures", this);
                stateTransition.addPendingStopFuture(stopCompleteFuture);
                return stopCompleteFuture;
            }

            stateUpdated = stateTransition.trySetCurrentState(currentState, ConnectorState.STOPPING);

            // Check current state for existing start request in progress
            if (stateUpdated && currentState == ConnectorState.STARTING) {
                stateTransition.addPendingStopFuture(stopCompleteFuture);
                stopManagedProcessGroup(scheduler);
                return stopCompleteFuture;
            }
        }

        scheduler.schedule(() -> stopComponent(scheduler, stopCompleteFuture), 0, TimeUnit.SECONDS);

        return stopCompleteFuture;
    }

    private void stopManagedProcessGroup(final FlowEngine scheduler) {
        if (getCurrentState() != ConnectorState.STOPPING) {
            return;
        }

        logger.info("Stopping the managed Process Group for {} so that its startup can finish and the Connector can stop", this);
        final CompletableFuture<Void> processGroupStopFuture;
        try {
            processGroupStopFuture = activeFlowContext.getRootGroup().getLifecycle().stop();
        } catch (final Exception e) {
            logger.warn("Failed to stop the managed Process Group for {}. The Connector cannot finish stopping until its components stop, so this will be tried again in 10 seconds", this, e);
            scheduler.schedule(() -> stopManagedProcessGroup(scheduler), 10, TimeUnit.SECONDS);
            return;
        }

        processGroupStopFuture.whenComplete((result, failure) -> {
            if (failure != null) {
                logger.warn("Failed to stop the managed Process Group for {}. The Connector cannot finish stopping until its components stop, so this will be tried again in 10 seconds",
                    this, failure);
                scheduler.schedule(() -> stopManagedProcessGroup(scheduler), 10, TimeUnit.SECONDS);
                return;
            }

            scheduler.schedule(() -> completeDeferredStop(scheduler), 0, TimeUnit.SECONDS);
        });
    }

    @Override
    public Future<Void> drainFlowFiles() {
        logger.debug("Draining FlowFiles for {}", this);
        requireStopped("drain FlowFiles", ConnectorState.DRAINING);

        try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, connectorDetails.getConnector().getClass(), getIdentifier())) {
            getComponentLog().info("Draining FlowFiles from {}", this);
            final CompletableFuture<Void> drainFuture = connectorDetails.getConnector().drainFlowFiles(activeFlowContext);
            drainFutureRef.set(drainFuture);

            final CompletableFuture<Void> stateUpdateFuture = drainFuture.whenComplete((result, failureCause) -> {
                drainFutureRef.set(null);

                if (failureCause == null) {
                    logger.info("Successfully drained FlowFiles for {}", this);
                } else {
                    logger.error("Failed to drain FlowFiles for {}", this, failureCause);
                }

                try {
                    connectorDetails.getConnector().stop(activeFlowContext);
                } catch (final Exception e) {
                    logger.warn("Failed to stop {} after draining FlowFiles", this, e);
                }

                stateTransition.setCurrentState(ConnectorState.STOPPED);
                logger.info("All components of {} are now stopped after draining FlowFiles.", this);
            });

            return stateUpdateFuture;
        } catch (final Throwable t) {
            logger.error("Failed to drain FlowFiles for {}", this, t);
            stateTransition.setCurrentState(ConnectorState.STOPPED);
            throw t;
        }
    }

    @Override
    public void cancelDrainFlowFiles() {
        if (flowEvolution.cancelInProgress(() -> stateTransition.setDesiredState(ConnectorState.STOPPED))) {
            return;
        }

        final Future<Void> future = this.drainFutureRef.getAndSet(null);
        if (future == null) {
            logger.debug("No active drain to cancel for {}; drain may have already completed", this);
            return;
        }

        future.cancel(true);
        logger.info("Cancelled draining of FlowFiles for {}", this);
    }

    @Override
    public void verifyCancelDrainFlowFiles() throws IllegalStateException {
        final ConnectorState state = getCurrentState();

        // Allow if we're currently draining or if we're stopped; if stopped the cancel drain action will be a no-op
        // but we don't want to throw an IllegalStateException in that case because doing so would mean that if one
        // node in the cluster is stopped while another is draining we cannot cancel the drain.
        if (state != ConnectorState.DRAINING && state != ConnectorState.STOPPED) {
            throw new IllegalStateException("Cannot cancel draining of FlowFiles for " + this + " because its current state is " + state + "; it must be DRAINING.");
        }
    }

    @Override
    public void verifyCanPurgeFlowFiles() throws IllegalStateException {
        final ConnectorState desiredState = getDesiredState();
        if (desiredState != ConnectorState.STOPPED) {
            throw new IllegalStateException("Cannot purge FlowFiles for " + this + " because its desired state is currently " + desiredState + "; it must be STOPPED.");
        }

        final ConnectorState currentState = getCurrentState();
        if (currentState != ConnectorState.STOPPED) {
            throw new IllegalStateException("Cannot purge FlowFiles for " + this + " because its current state is " + currentState + "; it must be STOPPED.");
        }
    }

    @Override
    public Future<Void> purgeFlowFiles(final String requestor) {
        logger.debug("Purging FlowFiles for {}", this);
        requireStopped("purge FlowFiles", ConnectorState.PURGING);

        try {
            final String dropRequestId = UUID.randomUUID().toString();
            final DropFlowFileStatus status = activeFlowContext.getManagedProcessGroup().dropAllFlowFiles(dropRequestId, requestor);
            final CompletableFuture<Void> future = status.getCompletionFuture();
            final CompletableFuture<Void> stateUpdateFuture = future.whenComplete((result, failureCause) -> {
                stateTransition.setCurrentState(ConnectorState.STOPPED);

                if (failureCause == null) {
                    logger.info("Successfully purged FlowFiles for {}", this);
                } else {
                    logger.error("Failed to purge FlowFiles for {}", this, failureCause);
                }
            });
            return stateUpdateFuture;
        } catch (final Throwable t) {
            logger.error("Failed to purge FlowFiles for {}", this, t);
            stateTransition.setCurrentState(ConnectorState.STOPPED);
            throw t;
        }
    }

    private void requireStopped(final String action, final ConnectorState newState) {
        final ConnectorState desiredState = getDesiredState();
        if (desiredState != ConnectorState.STOPPED) {
            throw new IllegalStateException("Cannot " + action + " for " + this + " because its desired state is currently " + desiredState + "; it must be STOPPED.");
        }

        boolean stateUpdated = false;
        while (!stateUpdated) {
            final ConnectorState currentState = getCurrentState();
            if (currentState != ConnectorState.STOPPED) {
                throw new IllegalStateException("Cannot " + action + " for " + this + " because its current state is " + currentState + "; it must be STOPPED.");
            }

            stateUpdated = stateTransition.trySetCurrentState(ConnectorState.STOPPED, newState);
        }
    }

    private void stopComponent(final FlowEngine scheduler, final CompletableFuture<Void> stopCompleteFuture) {
        componentLifecycleLock.lock();
        try {
            final ConnectorState currentState = getCurrentState();
            if (currentState == ConnectorState.STOPPED) {
                stopCompleteFuture.complete(null);
                return;
            }

            if (currentState != ConnectorState.STOPPING) {
                stopCompleteFuture.completeExceptionally(new IllegalStateException("Stop of " + this + " did not complete because its state changed to " + currentState));
                return;
            }

            logger.debug("Stopping component for {}", this);
            try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, connectorDetails.getConnector().getClass(), getIdentifier())) {
                connectorDetails.getConnector().stop(activeFlowContext);
            } catch (final Exception e) {
                logger.error("Failed to stop {}. Will try again in 10 seconds", this, e);
                scheduler.schedule(() -> stopComponent(scheduler, stopCompleteFuture), 10, TimeUnit.SECONDS);
                return;
            }

            stateTransition.setCurrentState(ConnectorState.STOPPED);
            stopCompleteFuture.complete(null);
            logger.info("Successfully stopped {}", this);

            final ConnectorState desiredState = getDesiredState();
            if (desiredState == ConnectorState.RUNNING) {
                logger.info("{} was requested to be RUNNING while it was stopping so will attempt to start again", this);
                start(scheduler, new CompletableFuture<>());
            }
        } finally {
            componentLifecycleLock.unlock();
        }
    }

    private void startComponent(final FlowEngine scheduler, final CompletableFuture<Void> startCompleteFuture) {
        componentLifecycleLock.lock();
        try {
            logger.debug("Starting component for {}", this);
            // A retry scheduled by an earlier failed start can outlive that start: a stop, or a stop followed by a newer start, moves
            // the current state away from STARTING, and that newer start owns the Connector from then on. The superseded start
            // succeeds if the Connector is already running, and fails otherwise.
            final ConnectorState desiredState = getDesiredState();
            final ConnectorState currentState = getCurrentState();
            if (desiredState == ConnectorState.RUNNING && currentState == ConnectorState.RUNNING) {
                logger.debug("{} is already running, so this start has nothing left to do", this);
                startCompleteFuture.complete(null);
                return;
            }
            if (desiredState != ConnectorState.RUNNING || currentState != ConnectorState.STARTING) {
                logger.info("Will not start {} because its desired state is now {} and its current state is now {}", this, desiredState, currentState);
                startCompleteFuture.completeExceptionally(new IllegalStateException("Start of " + this + " was superseded by a later stop or start request"));
                completeDeferredStop(scheduler);
                return;
            }

            try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, connectorDetails.getConnector().getClass(), getIdentifier())) {
                initializationContext.getSecretsManager().invalidateCache();
                activeFlowContext.getConfigurationContext().resolvePropertyValues();
                verifyCanStart();
                connectorDetails.getConnector().start(activeFlowContext);
            } catch (final Exception e) {
                if (getCurrentState() == ConnectorState.STOPPING) {
                    logger.error("Failed to start {} and a stop has since been requested, so the Connector will be stopped instead of started", this, e);
                    final IllegalStateException superseded = new IllegalStateException("Start of " + this + " was superseded by a stop request");
                    superseded.addSuppressed(e);
                    startCompleteFuture.completeExceptionally(superseded);
                    completeDeferredStop(scheduler);
                } else {
                    logger.error("Failed to start {} retrying in 10 seconds", this, e);
                    scheduler.schedule(() -> startComponent(scheduler, startCompleteFuture), 10, TimeUnit.SECONDS);
                }

                return;
            }
        } finally {
            componentLifecycleLock.unlock();
        }

        // Reconcile the state after releasing the lock so a completed disable operation can acquire it and finish a pending stop.
        // A stop requested while the Connector was starting transitioned the current state away from STARTING, so the
        // Connector may be reported as RUNNING only if it is still STARTING. Otherwise, this thread owns the stop that
        // was deferred while the start was in flight.
        final boolean transitionedToRunning = stateTransition.trySetCurrentState(ConnectorState.STARTING, ConnectorState.RUNNING);
        startCompleteFuture.complete(null);

        if (transitionedToRunning) {
            logger.info("Successfully started {}", this);
        } else {
            logger.info("Started {} but its current state is now {} so it will not be reported as RUNNING", this, getCurrentState());
            completeDeferredStop(scheduler);
        }
    }

    private void completeDeferredStop(final FlowEngine scheduler) {
        if (!componentLifecycleLock.tryLock()) {
            logger.debug("{} has not finished its start invocation, so the Connector stop will be checked again", this);
            scheduler.schedule(() -> completeDeferredStop(scheduler), 100, TimeUnit.MILLISECONDS);
            return;
        }

        try {
            if (getCurrentState() == ConnectorState.STOPPING) {
                logger.info("{} was requested to stop while it was starting so will now be stopped", this);
                stopComponent(scheduler, new CompletableFuture<>());
            }
        } finally {
            componentLifecycleLock.unlock();
        }
    }

    @Override
    public void verifyCanDelete() {
        final QueueSize queueSize = getActiveFlowContext().getManagedProcessGroup().getQueueSize();
        if (queueSize.getObjectCount() > 0) {
            throw new IllegalStateException("Cannot delete " + this + " because its Process Group has " + queueSize.getObjectCount()
                + " FlowFiles queued; all FlowFiles must be removed before it can be deleted.");
        }

        final ConnectorState currentState = getCurrentState();
        if (currentState == ConnectorState.TROUBLESHOOTING) {
            throw new IllegalStateException("Cannot delete " + this + " because it is in Troubleshooting mode; exit Troubleshooting before deleting.");
        }
        if (currentState == ConnectorState.STOPPED || currentState == ConnectorState.UPDATE_FAILED || currentState == ConnectorState.UPDATED) {
            return;
        }

        throw new IllegalStateException("Cannot delete " + this + " because its state is currently " + currentState + "; it must be stopped before it can be deleted.");
    }

    @Override
    public void verifyCanStart() {
        if (getCurrentState() == ConnectorState.TROUBLESHOOTING) {
            throw new IllegalStateException("Cannot start " + this + " because it is in Troubleshooting mode.");
        }
        if (isExtensionMissing()) {
            throw new IllegalStateException("Cannot start " + this + " because its extension is missing.");
        }
        if (managedFlowRestoreFailed) {
            throw new IllegalStateException("Cannot start %s: %s".formatted(this, MANAGED_FLOW_RESTORE_FAILED_EXPLANATION));
        }

        // A start that would begin a new evolution needs the Connector stopped. A start that joins an evolution already draining is allowed.
        if (isPendingFlowEvolution()) {
            final ConnectorState currentState = getCurrentState();
            final boolean userRequestedDrain = currentState == ConnectorState.DRAINING && !flowEvolution.isInProgress();
            if (currentState == ConnectorState.STOPPING || currentState == ConnectorState.PURGING || userRequestedDrain) {
                throw new IllegalStateException("Cannot start " + this + " because an upgrade is pending and its state is currently " + currentState
                    + "; it must be stopped before the upgrade can begin");
            }
        }

        final ValidationState state = performValidation();
        final boolean blockingFailure = state.getValidationErrors().stream().anyMatch(StandardConnectorNode::isBlockingValidationFailure);
        if (blockingFailure) {
            throw new IllegalStateException("Cannot start " + this + " because it is not valid: " + state.getValidationErrors());
        }
    }

    void markManagedFlowRestoreFailed() {
        managedFlowRestoreFailed = true;
    }

    boolean isManagedFlowRestoreFailed() {
        return managedFlowRestoreFailed;
    }

    @Override
    public void verifyCanEnterTroubleshooting() {
        if (isExtensionMissing()) {
            throw new IllegalStateException("Cannot enter Troubleshooting mode for " + this + " because it is a Ghost Connector (its underlying extension is missing).");
        }

        final ConnectorState currentState = getCurrentState();
        switch (currentState) {
            case TROUBLESHOOTING -> throw new IllegalStateException("Cannot enter Troubleshooting mode for " + this + " because it is already in Troubleshooting mode.");
            case STARTING, STOPPING, DRAINING, PURGING, PREPARING_FOR_UPDATE, UPDATING ->
                throw new IllegalStateException("Cannot enter Troubleshooting mode for " + this + " because its state is currently "
                    + currentState + "; it must be in a stable state before entering Troubleshooting.");
            default -> {
                // STOPPED, RUNNING, UPDATED, UPDATE_FAILED are all acceptable to enter Troubleshooting from
            }
        }
    }

    @Override
    public void verifyCanEndTroubleshooting() {
        final Optional<String> reason = getReasonCannotEndTroubleshooting();
        if (reason.isPresent()) {
            throw new IllegalStateException("Cannot end Troubleshooting mode for " + this + ": " + reason.get());
        }
    }

    private Optional<String> getReasonCannotEndTroubleshooting() {
        final Optional<String> quickReason = getQuickReasonCannotEndTroubleshooting();
        if (quickReason.isPresent()) {
            return quickReason;
        }

        // A pending upgrade does not run prepareForFlowEvolution. The user owns the flow while Troubleshooting, so every
        // queue must already be empty before the upgraded flow is installed. This check comes before the flow comparison
        // so a queue that the upgraded flow would keep is still rejected.
        if (isPendingFlowEvolution()) {
            final int queuedFlowFiles = getActiveFlowContext().getManagedProcessGroup().getQueueSize().getObjectCount();
            if (queuedFlowFiles > 0) {
                return Optional.of("The managed flow holds " + queuedFlowFiles
                    + " FlowFiles; empty every queue before leaving Troubleshooting while an upgrade is pending");
            }
        }

        // After confirming all components are stopped or disabled, check if the managed flow can be safely replaced by
        // the Connector's authoritative flow. This mirrors exactly what endTroubleshooting() will do so that any problem
        // (e.g. a Connection whose contents cannot be preserved or a component that cannot be replaced) is reported
        // synchronously rather than surfacing halfway through the state change. This check is intentionally not run by
        // createEndTroubleshootingAction (which is called on every GET of the Connector entity) because it requires
        // resolving the authoritative flow from the Connector plugin and running a full flow-comparison; that work is
        // only paid by the explicit verify REST endpoint and by endTroubleshooting itself.
        final VersionedExternalFlow authoritativeFlow = resolveAuthoritativeFlow();
        try {
            initializationContext.verifyUpdateFlow(activeFlowContext, authoritativeFlow, BundleCompatibility.RESOLVE_BUNDLE);
        } catch (final FlowUpdateException e) {
            return Optional.of("The Managed Process Group cannot be reverted to the Connector's authoritative flow: " + e.getMessage());
        }

        return Optional.empty();
    }

    /**
     * Returns the cheap-to-compute portion of {@link #getReasonCannotEndTroubleshooting()}: the Connector must be in
     * Troubleshooting, and every component in the managed flow must be stopped or disabled. Suitable for callers that
     * are invoked on every REST GET of the Connector entity, where running the full flow-revert preflight on every
     * call would add significant latency for large managed flows.
     */
    private Optional<String> getQuickReasonCannotEndTroubleshooting() {
        final ConnectorState currentState = getCurrentState();
        if (currentState != ConnectorState.TROUBLESHOOTING) {
            return Optional.of("Connector is not in Troubleshooting mode; current state is " + currentState);
        }

        return findReasonComponentsNotStopped(getActiveFlowContext().getManagedProcessGroup());
    }

    private VersionedExternalFlow resolveAuthoritativeFlow() {
        final VersionedExternalFlow authoritativeFlow;
        try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
            authoritativeFlow = getConnector().getActiveFlow(activeFlowContext);
        }

        if (authoritativeFlow == null || authoritativeFlow.getFlowContents() == null) {
            logger.warn("Connector {} returned a null authoritative flow from getActiveFlow; using an empty flow.", this);
            final VersionedExternalFlow empty = new VersionedExternalFlow();
            empty.setFlowContents(new VersionedProcessGroup());
            return empty;
        }

        return authoritativeFlow;
    }

    private Optional<String> findReasonComponentsNotStopped(final ProcessGroup group) {
        for (final ProcessorNode processor : group.getProcessors()) {
            final org.apache.nifi.controller.ScheduledState scheduledState = processor.getScheduledState();
            if (!STOPPED_STATES.contains(scheduledState)) {
                return Optional.of("Processor " + processor.getIdentifier() + " is in state " + scheduledState + "; it must be STOPPED or DISABLED");
            }
        }

        for (final Port port : group.getInputPorts()) {
            final org.apache.nifi.controller.ScheduledState scheduledState = port.getScheduledState();
            if (!STOPPED_STATES.contains(scheduledState)) {
                return Optional.of("Input Port " + port.getIdentifier() + " is in state " + scheduledState + "; it must be STOPPED or DISABLED");
            }
        }

        for (final Port port : group.getOutputPorts()) {
            final org.apache.nifi.controller.ScheduledState scheduledState = port.getScheduledState();
            if (!STOPPED_STATES.contains(scheduledState)) {
                return Optional.of("Output Port " + port.getIdentifier() + " is in state " + scheduledState + "; it must be STOPPED or DISABLED");
            }
        }

        for (final RemoteProcessGroup remoteProcessGroup : group.getRemoteProcessGroups()) {
            if (remoteProcessGroup.isTransmitting()) {
                return Optional.of("Remote Process Group " + remoteProcessGroup.getIdentifier() + " is transmitting; it must be stopped");
            }
        }

        for (final ControllerServiceNode serviceNode : group.getControllerServices(false)) {
            if (serviceNode.isActive()) {
                return Optional.of("Controller Service " + serviceNode.getIdentifier() + " is active; all Controller Services within the managed flow must be disabled");
            }
        }

        for (final ProcessGroup childGroup : group.getProcessGroups()) {
            final Optional<String> childReason = findReasonComponentsNotStopped(childGroup);
            if (childReason.isPresent()) {
                return childReason;
            }
        }

        return Optional.empty();
    }

    @Override
    public void enterTroubleshooting() {
        verifyCanEnterTroubleshooting();
        logger.info("Transitioning {} into TROUBLESHOOTING state", this);

        // Deliberately do NOT stop or otherwise mutate the managed flow here. The explicit contract of Troubleshooting
        // mode (NIP-28) is that a user can "break glass" on a live, running Connector to inspect or stabilize a
        // production issue without first having to shut the flow down. The components that were running before entering
        // Troubleshooting remain running; the user may stop individual components as needed in order to edit them, and
        // they must all be stopped/disabled before the Connector can leave Troubleshooting mode (enforced in
        // verifyCanEndTroubleshooting).
        ensureAuthoritativeFlowSnapshot();
        stateTransition.setDesiredState(ConnectorState.TROUBLESHOOTING);
        stateTransition.setCurrentState(ConnectorState.TROUBLESHOOTING);
    }

    @Override
    public void restoreTroubleshootingState() {
        logger.info("Restoring {} to TROUBLESHOOTING state from persisted flow", this);
        stateTransition.setDesiredState(ConnectorState.TROUBLESHOOTING);
        stateTransition.setCurrentState(ConnectorState.TROUBLESHOOTING);
    }

    @Override
    public void endTroubleshooting() throws FlowUpdateException {
        verifyCanEndTroubleshooting();
        logger.info("Exiting TROUBLESHOOTING state for {} by restoring Connector's authoritative flow", this);

        final VersionedExternalFlow flowToApply = resolveAuthoritativeFlow();

        // Route the update through the ConnectorInitializationContext so that bundle coordinates referenced by the
        // authoritative flow are resolved against the currently-available bundles. This mirrors how the initial flow
        // is applied in initializeConnector and avoids failing validation when the Connector hard-codes a bundle
        // version that differs from the currently-installed NAR (which is common in test Connectors).
        // A pending upgrade installs this flow directly. prepareForFlowEvolution is not called: the queues were
        // required to be empty, and the loaded bundle is captured so the evolution is no longer pending.
        initializationContext.updateFlow(activeFlowContext, flowToApply, BundleCompatibility.RESOLVE_BUNDLE);
        flowEvolution.installSnapshot(createAuthoritativeSnapshot());

        stateTransition.setDesiredState(ConnectorState.STOPPED);
        stateTransition.setCurrentState(ConnectorState.STOPPED);
        logger.info("Successfully exited TROUBLESHOOTING state for {}; Connector is now STOPPED", this);
    }

    @Override
    public Connector getConnector() {
        return connectorDetails.getConnector();
    }

    @Override
    public void verifyCanReload() {
        if (!isStopped()) {
            throw new IllegalStateException("Cannot reload " + this + " because its state is " + getCurrentState());
        }
    }

    @Override
    public void verifyCanUpdateBundle(final BundleCoordinate incomingCoordinate) {
        final BundleCoordinate currentCoordinate = getBundleCoordinate();
        if (!currentCoordinate.getGroup().equals(incomingCoordinate.getGroup()) || !currentCoordinate.getId().equals(incomingCoordinate.getId())) {
            throw new IllegalArgumentException("Cannot update " + this + " from " + currentCoordinate.getCoordinate() + " to "
                + incomingCoordinate.getCoordinate() + " because the bundle group and artifact must be unchanged");
        }
    }

    @Override
    public void replaceConnector(final Connector replacement, final BundleCoordinate replacementCoordinate, final ComponentLog replacementLog) throws FlowUpdateException {
        verifyCanReload();

        final FrameworkConnectorInitializationContext replacementInitializationContext = new StandardConnectorInitializationContext.Builder()
            .identifier(identifier)
            .name(name)
            .componentLog(replacementLog)
            .secretsManager(initializationContext.getSecretsManager())
            .assetManager(initializationContext.getAssetManager())
            .componentBundleLookup(initializationContext.getComponentBundleLookup())
            .counterRepository(initializationContext.getCounterRepository())
            .componentMetricReporter(initializationContext.getComponentMetricReporter())
            .connectorNode(this)
            .build();

        try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(replacement.getClass().getClassLoader())) {
            replacement.initialize(replacementInitializationContext);
        }

        // The snapshot keeps the outgoing flow, Parameter Context and managed-flow bundle across version changes, so a
        // change to a different version leaves the flow evolution pending and a change back to the snapshot bundle clears it.
        final ConnectorFlowSnapshot outgoingSnapshot = flowEvolution.getSnapshot();
        final boolean replacementMissing = replacement instanceof GhostConnector;
        final boolean restoreSnapshotFlow = extensionMissing && !replacementMissing && outgoingSnapshot != null && outgoingSnapshot.flow() != null;

        final WorkingFlowContextState workingContextState = acquireWorkingFlowContext();
        final FrameworkFlowContext workingContext = workingContextState.getContext();
        final MutableConnectorConfigurationContext originalWorkingConfigurationContext = workingContext == null ? null : workingContext.getConfigurationContext();
        final ConnectorConfiguration outgoingActiveConfiguration = restoreSnapshotFlow && outgoingSnapshot.activeConfiguration() != null
            ? outgoingSnapshot.activeConfiguration()
            : activeFlowContext.getConfigurationContext().toConnectorConfiguration();
        final Map<String, StepConfiguration> originalActiveConfiguration = toConfigurationMap(outgoingActiveConfiguration);
        final Map<String, StepConfiguration> originalWorkingConfiguration = originalWorkingConfigurationContext == null ? originalActiveConfiguration
            : toConfigurationMap(originalWorkingConfigurationContext.toConnectorConfiguration());
        boolean workingContextReleased = false;
        boolean workingContextModified = false;
        try {
            final Map<String, StepConfiguration> activeConfiguration = migrateProperties(replacement, originalActiveConfiguration);
            final Map<String, StepConfiguration> workingConfiguration = migrateProperties(replacement, originalWorkingConfiguration);
            final MutableConnectorConfigurationContext replacementActiveConfiguration = createConfigurationContext(activeConfiguration);
            final MutableConnectorConfigurationContext replacementWorkingConfiguration = workingContext == null ? null : createConfigurationContext(workingConfiguration);
            final Bundle bundle = new Bundle(replacementCoordinate.getGroup(), replacementCoordinate.getId(), replacementCoordinate.getVersion());

            if (workingContext != null) {
                workingContext.reload(bundle, replacementLog, replacementWorkingConfiguration);
                workingContextModified = true;
                for (final String stepName : workingConfiguration.keySet()) {
                    notifyStepConfigured(replacement, stepName, workingContext);
                }
            }

            if (restoreSnapshotFlow) {
                // A missing Connector leaves the managed group empty, so the persisted flow is restored to reattach its queues
                restorePersistedFlow(outgoingSnapshot.flow(), outgoingSnapshot.parameterContext(),
                    outgoingSnapshot.parameterSecretReferences(), ResumeComponentState.RESUME_AS_PERSISTED);
            }

            activeFlowContext.reload(bundle, replacementLog, replacementActiveConfiguration);

            connectorDetails = new ConnectorDetails(replacement, replacementCoordinate, replacementLog);
            bundleCoordinate = replacementCoordinate;
            extensionMissing = replacementMissing;
            componentType = extensionMissing ? "(Missing) " + getSimpleClassName(componentCanonicalClass) : replacement.getClass().getSimpleName();
            initializationContext = replacementInitializationContext;

            // The loaded bundle and whether the extension is missing have changed, so the snapshot is installed again even when it is kept.
            flowEvolution.updateSnapshot(currentSnapshot -> outgoingSnapshot == null || replacementMissing
                ? currentSnapshot
                : new ConnectorFlowSnapshot(outgoingSnapshot.flow(), outgoingSnapshot.parameterContext(), outgoingSnapshot.parameterSecretReferences(),
                    outgoingSnapshot.bundle(), replacementActiveConfiguration.toConnectorConfiguration()));
        } catch (final Throwable failure) {
            if (workingContextModified) {
                releaseWorkingFlowContext(workingContextState);
                workingContextReleased = true;
                final Bundle originalBundle = new Bundle(bundleCoordinate.getGroup(), bundleCoordinate.getId(), bundleCoordinate.getVersion());
                restoreWorkingFlowContext(originalWorkingConfigurationContext, originalWorkingConfiguration, originalBundle, failure);
            }

            if (failure instanceof final FlowUpdateException flowUpdateException) {
                throw flowUpdateException;
            }

            if (failure instanceof final RuntimeException runtimeException) {
                throw runtimeException;
            }

            if (failure instanceof final Error error) {
                throw error;
            }

            throw new FlowUpdateException("Failed to replace " + this, failure);
        } finally {
            if (!workingContextReleased) {
                releaseWorkingFlowContext(workingContextState);
            }
        }

        rebuildLoggingAttributes();
    }

    private Map<String, StepConfiguration> toConfigurationMap(final ConnectorConfiguration configuration) {
        final Map<String, StepConfiguration> configurations = new LinkedHashMap<>();
        for (final NamedStepConfiguration namedConfiguration : configuration.getNamedStepConfigurations()) {
            configurations.put(namedConfiguration.stepName(), namedConfiguration.configuration());
        }
        return configurations;
    }

    private void restoreWorkingFlowContext(final MutableConnectorConfigurationContext originalConfiguration,
            final Map<String, StepConfiguration> originalConfigurationSteps, final Bundle originalBundle, final Throwable replacementFailure) {
        try {
            final WorkingFlowContextState restoredContextState = installReplacementWorkingFlowContext(originalConfiguration, originalBundle, true);
            final FrameworkFlowContext restoredContext = restoredContextState.getContext();
            try {
                for (final String stepName : originalConfigurationSteps.keySet()) {
                    try {
                        notifyStepConfigured(stepName, restoredContext);
                    } catch (final Exception refreshException) {
                        logger.warn("Failed to restore configuration for step [{}] of {}", stepName, this, refreshException);
                    }
                }
            } finally {
                releaseWorkingFlowContext(restoredContextState);
            }
        } catch (final Throwable restorationFailure) {
            replacementFailure.addSuppressed(restorationFailure);
        }
    }

    @Override
    public String getComponentType() {
        return componentType;
    }

    @Override
    public String getCanonicalClassName() {
        return componentCanonicalClass;
    }

    @Override
    public BundleCoordinate getBundleCoordinate() {
        return bundleCoordinate;
    }

    @Override
    public boolean isExtensionMissing() {
        return extensionMissing;
    }

    @Override
    public boolean isPendingFlowEvolution() {
        return flowEvolution.isPending();
    }

    @Override
    public FlowEvolutionStatus getReportedFlowEvolutionStatus() {
        return flowEvolution.getReportedStatus();
    }

    boolean hasFlowEvolutionFailed() {
        return flowEvolution.hasFailed();
    }

    @Override
    public ConnectorFlowSnapshot getAuthoritativeFlowSnapshot() {
        return flowEvolution.getSnapshot();
    }

    @Override
    public boolean restorePendingFlowEvolution(final VersionedConnector persisted, final List<VersionedConfigurationStep> activeConfiguration,
            final List<VersionedConfigurationStep> workingConfiguration) throws FlowUpdateException {
        if (persisted.getManagedProcessGroup() != null) {
            return restorePersistedManagedGroup(persisted, activeConfiguration, workingConfiguration);
        }

        if (extensionMissing) {
            return false;
        }

        return restoreSuppliedPreUpgradeFlow(persisted, activeConfiguration, workingConfiguration);
    }

    private boolean restorePersistedManagedGroup(final VersionedConnector persisted, final List<VersionedConfigurationStep> activeConfiguration,
            final List<VersionedConfigurationStep> workingConfiguration) throws FlowUpdateException {
        final Bundle managedFlowBundle = resolveManagedFlowBundle(persisted);
        final VersionedProcessGroup persistedManagedGroup = persisted.getManagedProcessGroup();
        final Map<String, SecretReference> parameterSecretReferences = ParameterSecretReferences.convertManagedParameterSecretReferences(persisted);

        if (extensionMissing) {
            // Adopt before inheritConfiguration. A flow save with no snapshot omits the managed group, and inherit
            // rebuilds the live group before the persisted one is installed below.
            adoptAuthoritativeSnapshot(persistedManagedGroup, persisted.getManagedParameterContext(), parameterSecretReferences, managedFlowBundle);
            return false;
        }

        // Components in the persisted group may name NAR versions that are no longer installed. A missing coordinate
        // is rewritten only when exactly one compatible bundle is installed. A ghost has no initialization context,
        // and its coordinates have to stay as persisted.
        resolvePersistedBundles(persistedManagedGroup);

        if (sameManagedBundle(managedFlowBundle)) {
            return false;
        }

        // Skip inheritConfiguration. Its applyUpdate would replace the pre-upgrade group with the new bundle's
        // flow. The restored group keeps the previous bundle, so the next start evolves it. A failed restore or a failed
        // configuration load still adopts the persisted snapshot, so the next flow save keeps the pre-upgrade flow. The
        // snapshot is adopted after the load because flow saves write the active configuration from the snapshot.
        try {
            restorePersistedFlow(persistedManagedGroup, persisted.getManagedParameterContext(), parameterSecretReferences, ResumeComponentState.RESUME_AS_PERSISTED);
        } catch (final Exception e) {
            logger.error("{} failed to restore the persisted pre-upgrade managed flow; the Connector cannot start until NiFi is restarted and the flow is restored", this, e);
            markManagedFlowRestoreFailed();
        }

        ConnectorFlowSnapshot filledParameters = null;
        try {
            loadActiveConfigurationWithoutRebuildingFlow(activeConfiguration);
            loadWorkingConfigurationWithoutRebuildingFlow(workingConfiguration);

            // A group saved without its parameter context (Troubleshooting under NiFi 2.12 or earlier) has no values to restore,
            // and its components must run to empty the queues before Troubleshooting can end while the upgrade is pending.
            if (persisted.getManagedParameterContext() == null) {
                filledParameters = fillParametersFromActiveFlow(managedFlowBundle);
            }
        } finally {
            final VersionedParameterContext parameterContext = filledParameters == null ? persisted.getManagedParameterContext() : filledParameters.parameterContext();
            final Map<String, SecretReference> secretReferences = filledParameters == null ? parameterSecretReferences : filledParameters.parameterSecretReferences();
            adoptAuthoritativeSnapshot(persistedManagedGroup, parameterContext, secretReferences, managedFlowBundle);
        }

        return true;
    }

    private boolean restoreSuppliedPreUpgradeFlow(final VersionedConnector persisted, final List<VersionedConfigurationStep> activeConfiguration,
            final List<VersionedConfigurationStep> workingConfiguration) throws FlowUpdateException {
        if (holdsManagedFlow()) {
            return false;
        }

        final Bundle managedFlowBundle = resolveManagedFlowBundle(persisted);
        final Bundle savedBundle = managedFlowBundle == null ? persisted.getBundle() : managedFlowBundle;
        if (!isOtherVersionOfConnector(savedBundle)) {
            return false;
        }

        return restorePreUpgradeFlow(savedBundle, persisted.getActiveFlowConfiguration(), activeConfiguration, workingConfiguration);
    }

    private boolean holdsManagedFlow() {
        final ConnectorFlowSnapshot snapshot = flowEvolution.getSnapshot();
        return snapshot != null && snapshot.flow() != null;
    }

    /**
     * Installs the flow that the Connector supplies for the version that saved its configuration, so that FlowFiles queued by that
     * version rejoin their connections and are drained before the current flow replaces it. When the flow cannot be installed, the
     * Connector cannot start, and the saved bundle is kept in the snapshot so that the next restart tries again.
     *
     * The persisted Active configuration is loaded only when the flow is installed or cannot be obtained. When the Connector supplies no
     * pre-upgrade flow, the Active and Working configurations are left unchanged for the subsequent inheritConfiguration.
     *
     * @param persistedActiveConfiguration the Active configuration as the saved version persisted it, before migration
     * @return false when the Connector supplies no pre-upgrade flow, true otherwise
     */
    private boolean restorePreUpgradeFlow(final Bundle savedBundle, final List<VersionedConfigurationStep> persistedActiveConfiguration,
            final List<VersionedConfigurationStep> activeConfiguration, final List<VersionedConfigurationStep> workingConfiguration) throws FlowUpdateException {

        MutableConnectorConfigurationContext preUpgradeConfiguration = null;
        final Optional<VersionedExternalFlow> preUpgradeFlow;
        try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
            preUpgradeConfiguration = createPreUpgradeConfigurationContext(persistedActiveConfiguration);
            preUpgradeFlow = getConnector().getPreUpgradeFlow(new PreUpgradeFlowContext(activeFlowContext, savedBundle, preUpgradeConfiguration));
        } catch (final Exception e) {
            loadActiveConfigurationWithoutRebuildingFlow(activeConfiguration);
            final MutableConnectorConfigurationContext failedConfiguration = preUpgradeConfiguration == null ? activeFlowContext.getConfigurationContext() : preUpgradeConfiguration;
            return completePreUpgradeFlowRestore(createFailedPreUpgradeFlowSnapshot(savedBundle, failedConfiguration, e), workingConfiguration);
        }

        if (preUpgradeFlow == null || preUpgradeFlow.isEmpty()) {
            logger.info("{} has no persisted managed flow and was saved by version {}, and the Connector supplies no pre-upgrade flow; the flow is rebuilt from version {}, "
                    + "so FlowFiles queued on connections that version {} removed are not restored to a queue", this, savedBundle.getVersion(), bundleCoordinate.getVersion(),
                    bundleCoordinate.getVersion());
            return false;
        }

        loadActiveConfigurationWithoutRebuildingFlow(activeConfiguration);

        ConnectorFlowSnapshot snapshot;
        try {
            logger.info("{} has no persisted managed flow and was saved by version {}; installing the pre-upgrade flow supplied by the Connector", this, savedBundle.getVersion());
            initializationContext.updateFlow(activeFlowContext, preUpgradeFlow.get(), BundleCompatibility.RESOLVE_BUNDLE);
            snapshot = snapshotMapper.capture(activeFlowContext, savedBundle, initializationContext.getSecretsManager());
        } catch (final Exception e) {
            snapshot = createFailedPreUpgradeFlowSnapshot(savedBundle, preUpgradeConfiguration, e);
        }

        return completePreUpgradeFlowRestore(snapshot, workingConfiguration);
    }

    /**
     * Marks the pre-upgrade flow restore as failed and creates a snapshot that keeps the saved bundle, so that the next restart tries again.
     *
     * @param configuration the configuration kept in the snapshot. The pre-upgrade configuration is used when it exists, because it keeps the
     *                      properties that only the pre-upgrade flow needs, so a flow save before the next restart does not drop them from
     *                      the persisted Active configuration that the next attempt migrates.
     */
    private ConnectorFlowSnapshot createFailedPreUpgradeFlowSnapshot(final Bundle savedBundle, final MutableConnectorConfigurationContext configuration,
            final Exception failure) {
        logger.error("{} failed to install the pre-upgrade flow for saved version {}; the Connector cannot start until NiFi is restarted and the flow is installed",
                this, savedBundle.getVersion(), failure);
        markManagedFlowRestoreFailed();
        return new ConnectorFlowSnapshot(null, null, Map.of(), savedBundle, configuration.toConnectorConfiguration());
    }

    private boolean completePreUpgradeFlowRestore(final ConnectorFlowSnapshot snapshot, final List<VersionedConfigurationStep> workingConfiguration) throws FlowUpdateException {
        try {
            loadWorkingConfigurationWithoutRebuildingFlow(workingConfiguration);
        } finally {
            flowEvolution.installSnapshot(snapshot);
        }

        return true;
    }

    /**
     * Applies the parameter values of the Connector's authoritative flow to the managed Parameter Context without changing the
     * managed flow, and captures the resulting parameter context and secret references.
     *
     * @return the captured snapshot, or {@code null} if the parameter values could not be applied
     */
    private ConnectorFlowSnapshot fillParametersFromActiveFlow(final Bundle managedFlowBundle) {
        try {
            final VersionedExternalFlow activeFlow = resolveAuthoritativeFlow();
            if (activeFlow.getParameterContexts() != null) {
                final ConnectorParameterLookup parameterLookup = new ConnectorParameterLookup(activeFlow.getParameterContexts().values(), initializationContext.getAssetManager());
                activeFlowContext.getParameterContext().updateParameters(parameterLookup.getParameterValues());
            }

            return snapshotMapper.capture(activeFlowContext, managedFlowBundle, initializationContext.getSecretsManager());
        } catch (final Exception e) {
            logger.warn("{} failed to fill the managed Parameter Context from its authoritative flow; components that reference parameters may be invalid", this, e);
            return null;
        }
    }

    @Override
    public void restorePersistedManagedFlow(final VersionedConnector persisted) {
        if (!extensionMissing) {
            throw new IllegalStateException("Cannot restore the persisted managed flow for " + this + " because its extension is not missing");
        }

        final VersionedProcessGroup persistedManagedGroup = persisted.getManagedProcessGroup();
        if (persistedManagedGroup == null) {
            return;
        }

        final Bundle managedFlowBundle = resolveManagedFlowBundle(persisted);
        final Map<String, SecretReference> parameterSecretReferences = ParameterSecretReferences.convertManagedParameterSecretReferences(persisted);

        // Install the persisted flow while ghosted so queues exist before the FlowFile repository recovers.
        // Components stay stopped: a ghost cannot start, and resuming would run them under a missing extension.
        try {
            restorePersistedFlow(persistedManagedGroup, persisted.getManagedParameterContext(), parameterSecretReferences, ResumeComponentState.LEAVE_STOPPED);
        } catch (final Exception e) {
            logger.error("{} failed to restore the persisted managed flow while ghosted; "
                    + "queued FlowFiles may not rejoin until NiFi restarts after the Connector becomes loadable again", this, e);
            markManagedFlowRestoreFailed();
        }
        adoptAuthoritativeSnapshot(persistedManagedGroup, persisted.getManagedParameterContext(), parameterSecretReferences, managedFlowBundle);
    }

    @Override
    public void restoreTroubleshootingManagedFlow(final VersionedConnector persisted) throws FlowUpdateException {
        final Bundle managedFlowBundle = resolveManagedFlowBundle(persisted);
        final VersionedProcessGroup persistedManagedGroup = persisted.getManagedProcessGroup();
        final Map<String, SecretReference> parameterSecretReferences = ParameterSecretReferences.convertManagedParameterSecretReferences(persisted);

        if (extensionMissing && persistedManagedGroup != null) {
            adoptAuthoritativeSnapshot(persistedManagedGroup, persisted.getManagedParameterContext(), parameterSecretReferences, managedFlowBundle);
            restoreTroubleshootingFlow(persistedManagedGroup, persisted.getManagedParameterContext(), parameterSecretReferences);
            return;
        }

        if (sameManagedBundle(managedFlowBundle) && persistedManagedGroup != null) {
            try {
                restorePersistedFlow(persistedManagedGroup, null, Map.of(), ResumeComponentState.RESUME_AS_PERSISTED);
                adoptAuthoritativeSnapshot(persistedManagedGroup, persisted.getManagedParameterContext(), parameterSecretReferences, managedFlowBundle);
            } catch (final Exception e) {
                logger.error("{} failed to restore the managed flow while restoring Troubleshooting", this, e);
                throw new FlowUpdateException("Failed to restore Managed Process Group from persisted flow: " + e.getMessage(), e);
            }
        }
    }

    @Override
    public void ensureAuthoritativeFlowSnapshot() {
        flowEvolution.ensureSnapshot();
    }

    private void restoreTroubleshootingFlow(final VersionedProcessGroup persistedManagedGroup, final VersionedParameterContext parameterContext,
            final Map<String, SecretReference> parameterSecretReferences) throws FlowUpdateException {
        logger.info("{} was persisted in Troubleshooting mode; restoring Managed Process Group from persisted snapshot", this);
        try {
            restorePersistedFlow(persistedManagedGroup, parameterContext, parameterSecretReferences, ResumeComponentState.LEAVE_STOPPED);
        } catch (final Exception e) {
            logger.error("{} failed to restore the managed flow while restoring Troubleshooting", this, e);
            throw new FlowUpdateException("Failed to restore Managed Process Group from persisted flow: " + e.getMessage(), e);
        }
    }

    /**
     * A group saved before managedFlowBundle existed is attributed to the connector bundle stored in the flow definition.
     */
    private static Bundle resolveManagedFlowBundle(final VersionedConnector versionedConnector) {
        if (versionedConnector.getManagedFlowBundle() != null) {
            return versionedConnector.getManagedFlowBundle();
        }
        if (versionedConnector.getManagedProcessGroup() != null) {
            return versionedConnector.getBundle();
        }
        return null;
    }

    private boolean sameManagedBundle(final Bundle managedFlowBundle) {
        if (managedFlowBundle == null || bundleCoordinate == null) {
            return true;
        }
        return sameBundle(managedFlowBundle, bundleCoordinate);
    }

    private boolean isOtherVersionOfConnector(final Bundle bundle) {
        return bundle != null && bundleCoordinate != null
                && Objects.equals(bundle.getGroup(), bundleCoordinate.getGroup())
                && Objects.equals(bundle.getArtifact(), bundleCoordinate.getId())
                && !Objects.equals(bundle.getVersion(), bundleCoordinate.getVersion());
    }

    /**
     * Rewrites processor and controller service bundles in a persisted group to the only installed alternative when
     * the exact coordinate is missing. A ghost Connector keeps the snapshot exactly as persisted.
     */
    void resolvePersistedBundles(final VersionedProcessGroup group) {
        if (extensionMissing || group == null || initializationContext == null) {
            return;
        }

        initializationContext.resolveBundles(group, BundleCompatibility.RESOLVE_BUNDLE);
    }

    void adoptAuthoritativeSnapshot(final VersionedProcessGroup flow, final VersionedParameterContext parameterContext,
            final Map<String, SecretReference> parameterSecretReferences, final Bundle managedFlowBundle) {
        flowEvolution.installSnapshot(new ConnectorFlowSnapshot(flow, parameterContext, parameterSecretReferences, managedFlowBundle,
                activeFlowContext.getConfigurationContext().toConnectorConfiguration()));
    }

    void restorePersistedFlow(final VersionedProcessGroup flow, final VersionedParameterContext parameterContext,
            final Map<String, SecretReference> parameterSecretReferences, final ResumeComponentState requestedResumeState) {
        final ParameterSecretReferences.Resolution resolution = resolvePersistedParameterSecrets(parameterContext, parameterSecretReferences);
        if (!resolution.undecryptableParameters().isEmpty()) {
            logger.warn("{} could not decrypt the persisted values of sensitive parameters {}; components are left stopped", this, resolution.undecryptableParameters());
        }

        final boolean parametersResolved = unresolvedParameterSecretReferences.isEmpty() && resolution.undecryptableParameters().isEmpty();
        final ResumeComponentState resumeState = parametersResolved ? requestedResumeState : ResumeComponentState.LEAVE_STOPPED;
        activeFlowContext.restorePersistedFlow(flow, resolution.parameterContext(), resumeState);
    }

    private ParameterSecretReferences.Resolution resolvePersistedParameterSecrets(final VersionedParameterContext parameterContext,
            final Map<String, SecretReference> parameterSecretReferences) {
        final ParameterSecretReferences.Resolution resolution = snapshotMapper.resolve(parameterContext, parameterSecretReferences, initializationContext.getSecretsManager());
        unresolvedParameterSecretReferences = Map.copyOf(resolution.unresolvedReferences());
        return resolution;
    }

    @Override
    public void prepareFlowEvolution(final FlowEngine scheduler) {
        flowEvolution.prepare(scheduler);
    }

    @Override
    public Future<Void> evolveFlow(final ExecutorService executor) throws FlowUpdateException {
        return flowEvolution.evolve(executor);
    }

    @Override
    public void beginEvolvedFlowUpdate() throws FlowUpdateException {
        flowEvolution.beginEvolvedFlowUpdate();
    }

    void failFlowEvolution(final String explanation, final Throwable cause) {
        flowEvolution.fail(explanation, cause);
    }

    private static boolean isBlockingValidationFailure(final ValidationResult result) {
        return !result.isValid() && !isFlowEvolutionFailure(result);
    }

    private static boolean isFlowEvolutionFailure(final ValidationResult result) {
        return FLOW_EVOLUTION_VALIDATION_SUBJECT.equals(result.getSubject());
    }

    private static ValidationResult createFlowEvolutionFailure(final String explanation) {
        return new ValidationResult.Builder()
            .subject(FLOW_EVOLUTION_VALIDATION_SUBJECT)
            .valid(false)
            .explanation(explanation)
            .build();
    }

    void captureAuthoritativeSnapshot() {
        flowEvolution.captureSnapshot();
    }

    private ConnectorFlowSnapshot createAuthoritativeSnapshot() {
        return snapshotMapper.capture(activeFlowContext, loadedBundle(), initializationContext.getSecretsManager());
    }

    private Bundle loadedBundle() {
        return new Bundle(bundleCoordinate.getGroup(), bundleCoordinate.getId(), bundleCoordinate.getVersion());
    }

    private static boolean sameBundle(final Bundle bundle, final BundleCoordinate coordinate) {
        return coordinate != null
                && Objects.equals(bundle.getGroup(), coordinate.getGroup())
                && Objects.equals(bundle.getArtifact(), coordinate.getId())
                && Objects.equals(bundle.getVersion(), coordinate.getVersion());
    }

    @Override
    public List<DescribedValue> fetchAllowableValues(final String stepName, final String propertyName) {
        final WorkingFlowContextState workingContextState = acquireWorkingFlowContext();
        final FrameworkFlowContext workingContext = workingContextState.getContext();
        try {
            if (workingContext == null) {
                throw new IllegalStateException("Cannot fetch Allowable Values for %s.%s because %s is not being updated.".formatted(
                    stepName, propertyName, this));
            }

            workingContext.getConfigurationContext().resolvePropertyValues();

            try (NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
                return getConnector().fetchAllowableValues(stepName, propertyName, workingContext);
            }
        } finally {
            releaseWorkingFlowContext(workingContextState);
        }
    }

    @Override
    public List<DescribedValue> fetchAllowableValues(final String stepName, final String propertyName, final String filter) {
        final WorkingFlowContextState workingContextState = acquireWorkingFlowContext();
        final FrameworkFlowContext workingContext = workingContextState.getContext();
        try {
            if (workingContext == null) {
                throw new IllegalStateException("Cannot fetch Allowable Values for %s.%s because %s is not being updated.".formatted(
                    stepName, propertyName, this));
            }

            workingContext.getConfigurationContext().resolvePropertyValues();

            try (NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
                return getConnector().fetchAllowableValues(stepName, propertyName, workingContext, filter);
            }
        } finally {
            releaseWorkingFlowContext(workingContextState);
        }
    }

    @Override
    public void initializeConnector(final FrameworkConnectorInitializationContext initializationContext) {
        logger.debug("Initializing {}", this);
        this.initializationContext = initializationContext;

        try (NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
            getConnector().initialize(initializationContext);
        }

        recreateWorkingFlowContext();
        logger.info("Successfully initialized {}", this);
    }

    @Override
    public void loadInitialFlow() throws FlowUpdateException {
        logger.debug("Loading initial flow for {}", this);
        if (initializationContext == null) {
            throw new IllegalStateException("Cannot load initial flow because " + this + " has not been initialized yet.");
        }

        final VersionedExternalFlow initialFlow;
        try (NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
            initialFlow = getConnector().getInitialFlow();
        }

        if (initialFlow == null) {
            logger.info("{} has no initial flow to load", this);
        } else {
            final ValidationResult unresolvedBundleResult = validateBundlesCanBeResolved(initialFlow.getFlowContents(), initializationContext.getComponentBundleLookup());

            if (unresolvedBundleResult != null) {
                logger.error("Cannot load initial flow for {} because some component bundles cannot be resolved: {}", this, unresolvedBundleResult.getExplanation());
                unresolvedBundleValidationResult = unresolvedBundleResult;
            } else {
                logger.info("Loading initial flow for {}", this);
                // Update all RUNNING components to ENABLED before applying the initial flow so that components
                // are not started before being configured.
                stopComponents(initialFlow.getFlowContents());
                initializationContext.updateFlow(activeFlowContext, initialFlow, BundleCompatibility.RESOLVE_BUNDLE);
            }
        }

        resetValidationState();
        recreateWorkingFlowContext();
    }

    @Override
    public boolean isMigrationSupported(final ConnectorMigrationContext context) {
        try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
            final Connector connector = getConnector();
            if (!(connector instanceof final MigratableConnector migratableConnector)) {
                return false;
            }
            return migratableConnector.isMigrationSupported(context);
        } catch (final Exception e) {
            getComponentLog().warn("Failed to evaluate whether migration is supported for {}; assuming migration is not supported", context.getSourceFlow(), e);
            return false;
        }
    }

    /**
     * Determines whether the Connector has been modified since it was created. Rather than comparing the managed flow
     * structure (which a Connector derives entirely from its configuration), this considers the Connector modified when
     * either of the following holds for the Active or Working configuration:
     * <ul>
     *   <li>any configured property differs from the property's declared default value; or</li>
     *   <li>any Processor or Controller Service in the managed flow has stored component state.</li>
     * </ul>
     * A configuration whose properties are all at their defaults produces the initial flow, so an unmodified Connector
     * can be safely migrated without discarding user changes. Any deviation in configuration, or any component state
     * accumulated by running the flow, means migration would overwrite those changes and is therefore disallowed.
     *
     * @return {@code true} if the Connector's Active or Working configuration deviates from its defaults or any managed
     *         component has stored state; {@code false} otherwise
     */
    @Override
    public boolean isModified() {
        final Map<String, ConfigurationStep> stepsByName = indexConfigurationSteps();

        synchronized (workingFlowContextLock) {
            final FrameworkFlowContext workingFlowContext = workingFlowContextState.getContext();
            if (configurationDiffersFromDefaults(activeFlowContext, stepsByName) || configurationDiffersFromDefaults(workingFlowContext, stepsByName)) {
                return true;
            }

            return hasComponentState(activeFlowContext) || hasComponentState(workingFlowContext);
        }
    }

    /**
     * Indexes the Connector's declared {@link ConfigurationStep configuration steps} by name so that per-property
     * default values can be resolved without pre-flattening every descriptor into an intermediate map.
     */
    private Map<String, ConfigurationStep> indexConfigurationSteps() {
        final Map<String, ConfigurationStep> stepsByName = new HashMap<>();

        final List<ConfigurationStep> configurationSteps = getConfigurationSteps();
        if (configurationSteps == null) {
            return stepsByName;
        }

        for (final ConfigurationStep configurationStep : configurationSteps) {
            stepsByName.put(configurationStep.getName(), configurationStep);
        }

        return stepsByName;
    }

    /**
     * Returns the declared default value of the named property within the given configuration step, or {@code null}
     * when the step is {@code null} or the property is not declared. A {@code null} return value matches an unset (or
     * explicitly {@code null}) configured value under {@link Objects#equals(Object, Object)}.
     */
    private String defaultFor(final ConfigurationStep configurationStep, final String propertyName) {
        if (configurationStep == null) {
            return null;
        }
        for (final ConnectorPropertyGroup propertyGroup : configurationStep.getPropertyGroups()) {
            for (final ConnectorPropertyDescriptor descriptor : propertyGroup.getProperties()) {
                if (Objects.equals(descriptor.getName(), propertyName)) {
                    return descriptor.getDefaultValue();
                }
            }
        }
        return null;
    }

    /**
     * Determines whether the configuration held by the given flow context deviates from the Connector's default
     * configuration. A property is treated as modified when it is configured with a String literal whose value differs
     * from the property's declared default, or with a populated Secret or Asset reference (neither of which can
     * represent a default). A structurally-empty Secret or Asset reference is a placeholder for an unset property and is
     * not treated as a modification.
     */
    private boolean configurationDiffersFromDefaults(final FrameworkFlowContext flowContext, final Map<String, ConfigurationStep> stepsByName) {
        if (flowContext == null) {
            return false;
        }

        final MutableConnectorConfigurationContext configurationContext = flowContext.getConfigurationContext();
        if (configurationContext == null) {
            return false;
        }

        final ConnectorConfiguration configuration = configurationContext.toConnectorConfiguration();
        for (final NamedStepConfiguration namedStepConfiguration : configuration.getNamedStepConfigurations()) {
            final ConfigurationStep configurationStep = stepsByName.get(namedStepConfiguration.stepName());

            for (final Map.Entry<String, ConnectorValueReference> propertyEntry : namedStepConfiguration.configuration().getPropertyValues().entrySet()) {
                final String propertyName = propertyEntry.getKey();
                final ConnectorValueReference valueReference = propertyEntry.getValue();
                if (valueReference == null) {
                    continue;
                }

                if (valueReference instanceof final StringLiteralValue stringLiteralValue) {
                    if (!Objects.equals(stringLiteralValue.getValue(), defaultFor(configurationStep, propertyName))) {
                        logger.debug("{} differs from its initial flow because property [{}] of configuration step [{}] is not set to its default value",
                            this, propertyName, namedStepConfiguration.stepName());
                        return true;
                    }
                } else if (!isStructurallyEmptyReference(valueReference)) {
                    logger.debug("{} differs from its initial flow because property [{}] of configuration step [{}] is configured with a {} reference",
                        this, propertyName, namedStepConfiguration.stepName(), valueReference.getValueType());
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * Determines whether the given non-{@code StringLiteralValue} reference is structurally empty, meaning it carries no
     * actual referenced value and acts as a placeholder for an unset property rather than a configured one. A
     * structurally-empty {@link SecretReference} has no provider or secret name; a structurally-empty
     * {@link AssetReference} has no asset identifiers.
     */
    private boolean isStructurallyEmptyReference(final ConnectorValueReference valueReference) {
        return switch (valueReference) {
            case SecretReference secretReference -> isEmptySecretReference(secretReference);
            case AssetReference assetReference -> assetReference.getAssetIdentifiers() == null || assetReference.getAssetIdentifiers().isEmpty();
            default -> false;
        };
    }

    /**
     * Determines whether any Processor or Controller Service within the given flow context's managed Process Group has
     * stored component state in either the local or cluster scope. A component with stored state has been run since the
     * Connector was created, so the managed flow no longer reflects the Connector's initial flow.
     */
    private boolean hasComponentState(final FrameworkFlowContext flowContext) {
        if (flowContext == null) {
            return false;
        }

        final ProcessGroup managedProcessGroup = flowContext.getManagedProcessGroup();
        if (managedProcessGroup == null) {
            return false;
        }

        for (final ProcessorNode processor : managedProcessGroup.findAllProcessors()) {
            if (componentHasStoredState(processor.getIdentifier())) {
                logger.debug("{} differs from its initial flow because Processor [{}] has stored component state", this, processor.getIdentifier());
                return true;
            }
        }

        for (final ControllerServiceNode controllerService : managedProcessGroup.findAllControllerServices()) {
            if (componentHasStoredState(controllerService.getIdentifier())) {
                logger.debug("{} differs from its initial flow because Controller Service [{}] has stored component state", this, controllerService.getIdentifier());
                return true;
            }
        }

        return false;
    }

    private boolean componentHasStoredState(final String componentIdentifier) {
        final StateManager stateManager = stateManagerProvider.getStateManager(componentIdentifier);
        if (stateManager == null) {
            return false;
        }

        return hasStoredState(stateManager, Scope.LOCAL) || hasStoredState(stateManager, Scope.CLUSTER);
    }

    private boolean hasStoredState(final StateManager stateManager, final Scope scope) {
        try {
            final StateMap stateMap = stateManager.getState(scope);
            return stateMap != null && !stateMap.toMap().isEmpty();
        } catch (final IOException e) {
            logger.warn("Failed to read {} state for a component of {} while checking whether it matches its initial flow; treating the component as having no state in this scope", scope, this, e);
            return false;
        }
    }

    private void stopComponents(final VersionedProcessGroup group) {
        for (final VersionedProcessor processor : group.getProcessors()) {
            if (processor.getScheduledState() == ScheduledState.RUNNING) {
                processor.setScheduledState(ScheduledState.ENABLED);
            }
        }

        for (final VersionedControllerService service : group.getControllerServices()) {
            if (service.getScheduledState() == ScheduledState.RUNNING) {
                service.setScheduledState(ScheduledState.ENABLED);
            }
        }

        for (final VersionedProcessGroup childGroup : group.getProcessGroups()) {
            stopComponents(childGroup);
        }
    }

    /**
     * Ensures that all bundles required by the given Process Group can be resolved. We do this in order to make the Connector
     * invalid if any Processor or Controller Service cannot be properly instantiated due to missing bundles. We intentionally
     * differentiate between making the Connector invalid versus Ghosting the Connector for a few reasons:
     * <ul>
     *     <li>
     *         Ghosting the Connector would prevent us from even getting the Configuration Steps, and it results in all Properties becoming sensitive. This can lead to confusion.
     *     </li>
     *     <li>
     *         The flow may change dynamically and so it's possible for a Connector to be valid given its initial flow and then become invalid
     *     based on configuration because the new configuration requires a new component that is unavailable. We would not suddenly change from
     *     a valid Connector to a Ghosted Connector, we could only become invalid. We do not want a missing component in the Initial Flow to be
     *     treated differently than a missing component from a subsequent flow update.
     *     </li>
     *     <li>
     *         Ghosting should be reserved for situations where the extension itself is missing.
     *     </li>
     * </ul>
     *
     * @param group the process group to validate
     * @param bundleLookup the bundle lookup
     * @return a ValidationResult describing the missing bundles if any are missing; null if all bundles can be resolved
     */
    private ValidationResult validateBundlesCanBeResolved(final VersionedProcessGroup group, final ComponentBundleLookup bundleLookup) {
        final Set<String> missingBundles = new HashSet<>();
        final Set<String> missingProcessorTypes = new HashSet<>();
        final Set<String> missingControllerServiceTypes = new HashSet<>();

        collectUnresolvedBundles(group, bundleLookup, missingBundles, missingProcessorTypes, missingControllerServiceTypes);

        if (missingBundles.isEmpty()) {
            return null;
        }

        final StringBuilder explanation = new StringBuilder();
        explanation.append("%d Processors and %d Controller Services unavailable from %d missing bundles".formatted(
            missingProcessorTypes.size(), missingControllerServiceTypes.size(), missingBundles.size()));
        explanation.append("\nMissing Bundles: %s".formatted(missingBundles));
        if (!missingProcessorTypes.isEmpty()) {
            explanation.append("\nMissing Processors: %s".formatted(missingProcessorTypes));
        }
        if (!missingControllerServiceTypes.isEmpty()) {
            explanation.append("\nMissing Controller Services: %s".formatted(missingControllerServiceTypes));
        }

        return new ValidationResult.Builder()
            .subject("Missing Bundles")
            .valid(false)
            .explanation(explanation.toString())
            .build();
    }

    private void collectUnresolvedBundles(final VersionedProcessGroup group, final ComponentBundleLookup bundleLookup,
                                          final Set<String> missingBundles, final Set<String> missingProcessorTypes,
                                          final Set<String> missingControllerServiceTypes) {
        if (group.getProcessors() != null) {
            for (final VersionedProcessor processor : group.getProcessors()) {
                if (!isBundleResolvable(processor.getType(), processor.getBundle(), bundleLookup)) {
                    missingBundles.add(formatBundle(processor.getBundle()));
                    missingProcessorTypes.add(processor.getType());
                }
            }
        }

        if (group.getControllerServices() != null) {
            for (final VersionedControllerService service : group.getControllerServices()) {
                if (!isBundleResolvable(service.getType(), service.getBundle(), bundleLookup)) {
                    missingBundles.add(formatBundle(service.getBundle()));
                    missingControllerServiceTypes.add(service.getType());
                }
            }
        }

        if (group.getProcessGroups() != null) {
            for (final VersionedProcessGroup childGroup : group.getProcessGroups()) {
                collectUnresolvedBundles(childGroup, bundleLookup, missingBundles, missingProcessorTypes, missingControllerServiceTypes);
            }
        }
    }

    private String formatBundle(final Bundle bundle) {
        return "%s:%s:%s".formatted(bundle.getGroup(), bundle.getArtifact(), bundle.getVersion());
    }

    private boolean isBundleResolvable(final String componentType, final Bundle currentBundle, final ComponentBundleLookup bundleLookup) {
        final List<Bundle> availableBundles = bundleLookup.getAvailableBundles(componentType);

        if (availableBundles.contains(currentBundle)) {
            return true;
        }

        // With RESOLVE_BUNDLE, a bundle can be resolved only if exactly one alternative bundle is available
        return availableBundles.size() == 1;
    }

    @Override
    public void recreateWorkingFlowContext() {
        replaceWorkingFlowContextFromActive();
    }

    private void replaceWorkingFlowContextFromActive() {
        final boolean notifyReplacementSteps = initializationContext != null;
        final WorkingFlowContextState replacementWorkingFlowContextState = installReplacementWorkingFlowContext(
            activeFlowContext.getConfigurationContext(), activeFlowContext.getBundle(), notifyReplacementSteps);
        final FrameworkFlowContext replacementWorkingFlowContext = replacementWorkingFlowContextState.getContext();

        try {
            // Re-fire onConfigurationStepConfigured for every step so flow parameters derived from the
            // configuration (e.g., resolved asset paths, secret values) are refreshed against the new
            // working context. Step failures are logged so the remaining steps can still be refreshed.
            // Skipped before the connector has been initialized because there is no flow to update yet.
            // Configuration values are already present on the replacement; this loop only notifies.
            if (notifyReplacementSteps) {
                final ConnectorConfiguration config = replacementWorkingFlowContext.getConfigurationContext().toConnectorConfiguration();
                for (final NamedStepConfiguration stepConfig : config.getNamedStepConfigurations()) {
                    try {
                        notifyStepConfigured(stepConfig.stepName(), replacementWorkingFlowContext);
                    } catch (final Exception e) {
                        logger.warn("Failed to refresh resolved configuration for step [{}] of {}",
                            stepConfig.stepName(), this, e);
                    }
                }

                getComponentLog().info("Working Flow Context configuration has been refreshed");
            }
        } finally {
            if (notifyReplacementSteps) {
                releaseWorkingFlowContext(replacementWorkingFlowContextState);
            }
        }
    }

    @Override
    public void pauseValidationTrigger() {
        triggerValidation = false;
    }

    @Override
    public void resumeValidationTrigger() {
        triggerValidation = true;
        logger.debug("Resuming Triggering of Validation State for {}; Resetting validation state", this);
        resetValidationState();
    }

    @Override
    public boolean isValidationPaused() {
        return !triggerValidation;
    }

    @Override
    public List<ConfigVerificationResult> verifyConfigurationStep(final String stepName, final StepConfiguration configurationOverrides) {
        if (getCurrentState() == ConnectorState.TROUBLESHOOTING) {
            throw new IllegalStateException("Cannot verify configuration step " + stepName + " for " + this
                + " while it is in Troubleshooting mode; exit Troubleshooting mode before running configuration verification.");
        }

        logger.debug("Verifying configuration step {} for {}", stepName, this);
        final WorkingFlowContextState workingContextState = acquireWorkingFlowContext();
        final FrameworkFlowContext workingContext = workingContextState.getContext();
        try {
            final List<ConfigVerificationResult> results = new ArrayList<>();
            try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {

                final Optional<ConfigurationStep> optionalStep = getConfigurationStep(stepName);
                if (optionalStep.isEmpty()) {
                    results.add(new ConfigVerificationResult.Builder()
                        .verificationStepName("Property Validation")
                        .outcome(Outcome.FAILED)
                        .explanation("Configuration step with name '" + stepName + "' does not exist.")
                        .build());
                    return results;
                }

                final ConfigurationStep configurationStep = optionalStep.get();
                final Map<String, SecretReference> missingSecretsByProperty = new LinkedHashMap<>();
                final Map<String, Set<String>> missingAssetIdsByProperty = new LinkedHashMap<>();

                // Bypass the Secret value cache during verification so the user sees results based on the current
                // Secret values rather than potentially stale cached values awaiting TTL expiration. References are checked
                // in the working configuration merged with the overrides, so that a step is verified as it would be applied.
                final StepConfiguration effectiveConfiguration = createEffectiveStepConfiguration(workingContext, stepName, configurationOverrides);
                final Map<String, String> resolvedPropertyOverrides = resolvePropertyReferences(configurationStep, configurationOverrides, effectiveConfiguration, true,
                    missingSecretsByProperty, missingAssetIdsByProperty, false);

                final DescribedValueProvider allowableValueProvider = (step, propertyName) -> fetchAllowableValues(step, propertyName, workingContext);

                final MutableConnectorConfigurationContext configContext = workingContext.getConfigurationContext().createWithOverrides(stepName, resolvedPropertyOverrides);
                final ConnectorConfiguration connectorConfig = configContext.toConnectorConfiguration();
                final ParameterContextFacade paramContext = workingContext.getParameterContext();
                final ConnectorValidationContext validationContext = new StandardConnectorValidationContext(connectorConfig, allowableValueProvider, paramContext);

                final List<ValidationResult> validationResults = new ArrayList<>();
                validatePropertyReferences(configurationStep, effectiveConfiguration, validationResults);

                // If there are any invalid secrets or assets referenced, add Validation Results for them.
                addInvalidReferenceResults(validationResults, stepName, missingSecretsByProperty, missingAssetIdsByProperty);

                // If there are any framework-level validation failures, we do not run the Connector-specific validation because
                // doing so would mean that we must provide weak guarantees about the state of the configuration when the Connector's
                // validation is invoked. But if there are no framework-level validation failures, we can proceed to invoke the
                // Connector's validation logic.
                if (validationResults.isEmpty()) {
                    final List<ValidationResult> implValidationResults = getConnector().validateConfigurationStep(configurationStep, configContext, validationContext);
                    validationResults.addAll(implValidationResults);
                }

                final List<ConfigVerificationResult> invalidConfigResults = validationResults.stream()
                    .filter(result -> !result.isValid())
                    .map(this::createConfigVerificationResult)
                    .toList();

                if (invalidConfigResults.isEmpty()) {
                    results.add(new ConfigVerificationResult.Builder()
                        .verificationStepName("Property Validation")
                        .outcome(Outcome.SUCCESSFUL)
                        .build());

                    results.addAll(getConnector().verifyConfigurationStep(stepName, resolvedPropertyOverrides, workingContext));
                } else {
                    results.addAll(invalidConfigResults);
                }

                logger.debug("Completed verification of configuration step {} for {}", stepName, this);
                return results;
            }
        } finally {
            releaseWorkingFlowContext(workingContextState);
        }
    }

    private ConfigVerificationResult createConfigVerificationResult(final ValidationResult validationResult) {
        return new ConfigVerificationResult.Builder()
            .verificationStepName("Property Validation - " + validationResult.getSubject())
            .outcome(validationResult.isValid() ? Outcome.SUCCESSFUL : Outcome.FAILED)
            .subject(validationResult.getSubject())
            .explanation(validationResult.getExplanation())
            .build();
    }

    /**
     * Resolves the given overrides to String values and records any Secret or Asset references that cannot be resolved.
     *
     * @param configurationStep the configuration step that the overrides belong to
     * @param configurationOverrides the property values to resolve
     * @param effectiveConfiguration the working configuration of the step merged with the overrides, used to decide which properties apply
     * @param checkEffectiveReferences {@code true} to check the references of the effective configuration and to also resolve the
     *     Secret references of the effective configuration that are not overridden, {@code false} to check only the references of the overrides
     * @param missingSecretsByProperty receives, for each property name, the referenced Secret that could not be found
     * @param missingAssetIdsByProperty receives, for each property name, the identifiers of referenced Assets that are unknown or whose file does not exist
     * @param useCache {@code true} to use cached Secret values, {@code false} to fetch the current values from the Secret Providers
     * @return the resolved value of each overridden property, of each Secret reference resolved from the effective configuration,
     *     and of each applicable property that is not configured but has a default value
     */
    private Map<String, String> resolvePropertyReferences(final ConfigurationStep configurationStep, final StepConfiguration configurationOverrides,
                                                          final StepConfiguration effectiveConfiguration, final boolean checkEffectiveReferences,
                                                          final Map<String, SecretReference> missingSecretsByProperty, final Map<String, Set<String>> missingAssetIdsByProperty,
                                                          final boolean useCache) {

        final Map<String, String> resolvedProperties = new HashMap<>();
        final Map<String, ConnectorPropertyDescriptor> descriptorLookup = buildPropertyDescriptorLookup(configurationStep);
        final StepConfiguration checkedConfiguration = checkEffectiveReferences ? effectiveConfiguration : configurationOverrides;

        try {
            // Secret References can be expensive to lookup so we don't want to call getSecret() for each one. Instead, we
            // want to find all Secrets by Provider and then call fetchSecrets() once per Provider.
            // Structurally-empty SECRET_REFERENCE entries (a typed reference with no FQN/secretName) are skipped here so the
            // connector's own required-property validation produces "<name> is required" instead of "[null] could not be found".
            final Map<String, SecretReference> secretReferencesByProperty = new LinkedHashMap<>();
            for (final Map.Entry<String, ConnectorValueReference> entry : checkedConfiguration.getPropertyValues().entrySet()) {
                if (entry.getValue() instanceof final SecretReference secretReference && !isEmptySecretReference(secretReference)
                        && isPropertyApplicable(entry.getKey(), descriptorLookup, effectiveConfiguration)) {
                    secretReferencesByProperty.put(entry.getKey(), secretReference);
                }
            }

            final Set<SecretReference> secretReferences = new HashSet<>(secretReferencesByProperty.values());
            final Map<SecretReference, Secret> secretsByReference = secretReferences.isEmpty()
                ? Map.of()
                : initializationContext.getSecretsManager().getSecrets(secretReferences, useCache);
            secretReferencesByProperty.forEach((propertyName, secretReference) -> {
                if (secretsByReference.containsKey(secretReference) && secretsByReference.get(secretReference) == null) {
                    missingSecretsByProperty.put(propertyName, secretReference);
                }
            });

            for (final Map.Entry<String, ConnectorValueReference> entry : configurationOverrides.getPropertyValues().entrySet()) {
                final String propertyName = entry.getKey();
                final ConnectorValueReference valueReference = entry.getValue();

                if (valueReference == null) {
                    continue;
                }

                final ConnectorPropertyDescriptor descriptor = descriptorLookup.get(propertyName);
                if (descriptor != null && !isPropertyDependencySatisfied(descriptor, descriptorLookup::get, effectiveConfiguration)) {
                    // Omit values for properties that are not applicable so merged configuration does not retain stale overrides
                    // (createWithOverrides removes keys when the override value is null).
                    resolvedProperties.put(propertyName, null);
                    continue;
                }

                // We've already looked up secrets above, so use the cached value here.
                if (valueReference.getValueType() == ConnectorValueType.SECRET_REFERENCE) {
                    final SecretReference secretReference = (SecretReference) valueReference;
                    if (isEmptySecretReference(secretReference)) {
                        // A typed-but-empty SECRET_REFERENCE acts like an unset property. The connector's own
                        // validateConfigurationStep emits "<name> is required" for required properties, which is a more
                        // actionable message than "[null] could not be found" from secret resolution.
                        resolvedProperties.put(propertyName, null);
                        continue;
                    }
                    final Secret secret = secretsByReference.get(secretReference);
                    final String resolvedValue = (secret == null) ? null : secret.getValue();
                    resolvedProperties.put(propertyName, resolvedValue);
                    continue;
                }

                final String resolvedValue = resolvePropertyReference(valueReference);
                resolvedProperties.put(propertyName, resolvedValue);
            }

            // Secret references of the working configuration that are not overridden are resolved from the Secret values
            // fetched above, so that they reflect the same Secret values that were checked rather than the cached values.
            if (checkEffectiveReferences) {
                for (final Map.Entry<String, ConnectorValueReference> entry : effectiveConfiguration.getPropertyValues().entrySet()) {
                    final String propertyName = entry.getKey();
                    if (configurationOverrides.getPropertyValues().containsKey(propertyName)) {
                        continue;
                    }

                    if (entry.getValue() instanceof final SecretReference secretReference && !isEmptySecretReference(secretReference)
                            && isPropertyApplicable(propertyName, descriptorLookup, effectiveConfiguration)) {
                        final Secret secret = secretsByReference.get(secretReference);
                        resolvedProperties.put(propertyName, secret == null ? null : secret.getValue());
                    }
                }
            }

            for (final Map.Entry<String, ConnectorValueReference> entry : checkedConfiguration.getPropertyValues().entrySet()) {
                if (entry.getValue() instanceof final AssetReference assetReference && isPropertyApplicable(entry.getKey(), descriptorLookup, effectiveConfiguration)) {
                    addMissingAssetIds(entry.getKey(), assetReference, missingAssetIdsByProperty);
                }
            }

            for (final ConnectorPropertyDescriptor descriptor : descriptorLookup.values()) {
                if (descriptor.getDefaultValue() != null
                        && !effectiveConfiguration.getPropertyValues().containsKey(descriptor.getName())
                        && isPropertyDependencySatisfied(descriptor, descriptorLookup::get, effectiveConfiguration)) {
                    resolvedProperties.put(descriptor.getName(), descriptor.getDefaultValue());
                }
            }
        } catch (final IOException ioe) {
            throw new UncheckedIOException("Failed to resolve Secret references for " + this, ioe);
        }

        return resolvedProperties;
    }

    private static boolean isPropertyApplicable(final String propertyName, final Map<String, ConnectorPropertyDescriptor> descriptorLookup, final StepConfiguration stepConfig) {
        final ConnectorPropertyDescriptor descriptor = descriptorLookup.get(propertyName);
        return descriptor == null || isPropertyDependencySatisfied(descriptor, descriptorLookup::get, stepConfig);
    }

    private void addMissingAssetIds(final String propertyName, final AssetReference assetReference, final Map<String, Set<String>> missingAssetIdsByProperty) {
        final Set<String> assetIds = assetReference.getAssetIdentifiers();
        if (assetIds == null) {
            return;
        }

        for (final String assetId : assetIds) {
            final boolean fileExists = initializationContext.getAssetManager().getAsset(assetId)
                .map(Asset::getFile)
                .filter(File::exists)
                .isPresent();

            if (!fileExists) {
                missingAssetIdsByProperty.computeIfAbsent(propertyName, key -> new LinkedHashSet<>()).add(assetId);
            }
        }
    }

    private StepConfiguration createEffectiveStepConfiguration(final FrameworkFlowContext workingContext, final String stepName, final StepConfiguration configurationOverrides) {
        final Map<String, ConnectorValueReference> effectiveProperties = new HashMap<>();
        final NamedStepConfiguration workingStepConfiguration = workingContext.getConfigurationContext()
            .toConnectorConfiguration()
            .getNamedStepConfiguration(stepName);
        if (workingStepConfiguration != null) {
            effectiveProperties.putAll(workingStepConfiguration.configuration().getPropertyValues());
        }

        for (final Map.Entry<String, ConnectorValueReference> entry : configurationOverrides.getPropertyValues().entrySet()) {
            final ConnectorValueReference valueReference = entry.getValue();
            if (valueReference == null || valueReference instanceof final StringLiteralValue stringLiteralValue && stringLiteralValue.getValue() == null) {
                effectiveProperties.remove(entry.getKey());
            } else {
                effectiveProperties.put(entry.getKey(), valueReference);
            }
        }

        return new StepConfiguration(effectiveProperties);
    }

    private static Map<String, ConnectorPropertyDescriptor> buildPropertyDescriptorLookup(final ConfigurationStep configurationStep) {
        final Map<String, ConnectorPropertyDescriptor> lookup = new HashMap<>();
        for (final ConnectorPropertyGroup propertyGroup : configurationStep.getPropertyGroups()) {
            for (final ConnectorPropertyDescriptor descriptor : propertyGroup.getProperties()) {
                lookup.put(descriptor.getName(), descriptor);
            }
        }
        return lookup;
    }

    /**
     * Returns the configured String value of a controlling property for the purposes of evaluating a
     * {@link ConnectorPropertyDependency} against a raw {@link StepConfiguration} payload.
     *
     * <p>This is an approximation of the value lookup performed inside
     * {@code AbstractConnector.isDependencySatisfied(...)}, scoped to the framework's pre-resolution data model. It
     * intentionally diverges from the connector-side implementation in two cases:
     * <ul>
     *   <li>A {@link StringLiteralValue} whose {@link StringLiteralValue#getValue() value} is {@code null} falls back to
     *       {@link ConnectorPropertyDescriptor#getDefaultValue() the descriptor default}, whereas the connector-side
     *       implementation treats a null literal value as no value (and would mark the dependency unsatisfied).</li>
     *   <li>{@link AssetReference} and {@link SecretReference} controlling properties are treated as having no
     *       String value (returns {@code null}, which renders the dependency unsatisfied), whereas the connector-side
     *       implementation works against a {@code ConnectorPropertyValue} whose value has already been resolved.</li>
     * </ul>
     * Both divergences are acceptable because controlling properties (the property a dependency points at) are, in
     * practice, {@code STRING_LITERAL} values drawn from a fixed set of allowable values — typically an enum of strategies
     * or modes. They are not asset or secret references, and a typed-but-null literal can only occur when the controlling
     * property has been explicitly cleared, in which case treating it as the descriptor default matches the user's intent
     * for the typical "switch back to the default mode" UX.
     */
    private static String getConfiguredValueForDependency(final StepConfiguration stepConfig, final ConnectorPropertyDescriptor descriptor) {
        final ConnectorValueReference ref = stepConfig.getPropertyValue(descriptor.getName());
        if (ref == null) {
            return descriptor.getDefaultValue();
        }
        if (ref instanceof final StringLiteralValue stringLiteralValue) {
            final String value = stringLiteralValue.getValue();
            return value != null ? value : descriptor.getDefaultValue();
        }
        return null;
    }

    private static boolean isPropertyDependencySatisfied(final ConnectorPropertyDescriptor propertyDescriptor,
            final Function<String, ConnectorPropertyDescriptor> propertyDescriptorLookup, final StepConfiguration stepConfig) {
        return isPropertyDependencySatisfied(propertyDescriptor, propertyDescriptorLookup, stepConfig, new HashSet<>());
    }

    /**
     * A {@link SecretReference} is structurally empty when neither the fully qualified name nor the simple secret name is
     * populated. Such references cannot be resolved against any {@link org.apache.nifi.components.connector.secrets.SecretsManager}
     * and represent an unset property — typically a placeholder emitted by an external configuration provider before the user
     * has filled in the value. Treating these the same as a missing value lets connector-level validation surface the more
     * actionable "is required" message instead of a "[null] could not be found" failure.
     */
    private static boolean isEmptySecretReference(final SecretReference secretReference) {
        return secretReference.getFullyQualifiedName() == null && secretReference.getSecretName() == null;
    }

    // TODO: consider extracting to a utility class in nifi-api that can be shared with AbstractConnector.isDependencySatisfied()
    private static boolean isPropertyDependencySatisfied(final ConnectorPropertyDescriptor propertyDescriptor,
            final Function<String, ConnectorPropertyDescriptor> propertyDescriptorLookup, final StepConfiguration stepConfig, final Set<String> propertiesSeen) {

        final Set<ConnectorPropertyDependency> dependencies = propertyDescriptor.getDependencies();
        if (dependencies.isEmpty()) {
            return true;
        }

        final boolean added = propertiesSeen.add(propertyDescriptor.getName());
        if (!added) {
            return false;
        }

        try {
            for (final ConnectorPropertyDependency dependency : dependencies) {
                final String dependencyName = dependency.getPropertyName();

                final ConnectorPropertyDescriptor dependencyDescriptor = propertyDescriptorLookup.apply(dependencyName);
                if (dependencyDescriptor == null) {
                    return false;
                }

                final String dependencyValue = getConfiguredValueForDependency(stepConfig, dependencyDescriptor);
                if (dependencyValue == null) {
                    return false;
                }

                if (!isPropertyDependencySatisfied(dependencyDescriptor, propertyDescriptorLookup, stepConfig, propertiesSeen)) {
                    return false;
                }

                final Set<String> dependentValues = dependency.getDependentValues();
                if (dependentValues != null && !dependentValues.contains(dependencyValue)) {
                    return false;
                }
            }

            return true;
        } finally {
            propertiesSeen.remove(propertyDescriptor.getName());
        }
    }

    private String resolvePropertyReference(final ConnectorValueReference valueReference) throws IOException {
        if (valueReference == null) {
            return null;
        }

        return switch (valueReference) {
            case StringLiteralValue stringLiteralValue -> stringLiteralValue.getValue();
            case AssetReference assetReference -> resolveAssetReferences(assetReference);
            case SecretReference secretReference -> initializationContext.getSecretsManager()
                .getSecret(secretReference)
                .map(Secret::getValue)
                .orElse(null);
        };
    }

    private String resolveAssetReferences(final AssetReference assetReference) {
        final Set<String> resolvedAssetValues = new HashSet<>();
        for (final String assetId : assetReference.getAssetIdentifiers()) {
            initializationContext.getAssetManager().getAsset(assetId)
                .map(Asset::getFile)
                .map(File::getAbsolutePath)
                .ifPresent(resolvedAssetValues::add);
        }

        logger.debug("Resolved {} to {} for {}", assetReference, resolvedAssetValues, this);
        return String.join(",", resolvedAssetValues);
    }

    private Optional<ConfigurationStep> getConfigurationStep(final String stepName) {
        for (final ConfigurationStep step : getConfigurationSteps()) {
            if (Objects.equals(step.getName(), stepName)) {
                return Optional.of(step);
            }
        }

        return Optional.empty();
    }

    @Override
    public List<ConfigVerificationResult> verify() {
        logger.debug("Verifying {}", this);
        final List<ConfigVerificationResult> results = new ArrayList<>();

        final ValidationState state = performValidation();
        if (state.getStatus() == ValidationStatus.INVALID) {
            final List<String> validationFailureExplanations = state.getValidationErrors().stream()
                .map(ValidationResult::getExplanation)
                .toList();

            results.add(new ConfigVerificationResult.Builder()
                .verificationStepName("Property Validation")
                .outcome(Outcome.FAILED)
                .explanation("There are " + validationFailureExplanations.size() + " validation failures: " + validationFailureExplanations)
                .build());

            logger.debug("Completed verification for {} with validation failures", this);
            return results;
        }

        final WorkingFlowContextState workingContextState = acquireWorkingFlowContext();
        final FrameworkFlowContext workingContext = workingContextState.getContext();
        try {
            workingContext.getConfigurationContext().resolvePropertyValues();

            try (NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
                results.addAll(getConnector().verify(workingContext));
            }
        } finally {
            releaseWorkingFlowContext(workingContextState);
        }

        logger.debug("Completed verification for {}", this);
        return results;
    }


    @Override
    public String getIdentifier() {
        return identifier;
    }

    @Override
    public String getProcessGroupIdentifier() {
        return null;
    }

    @Override
    public ComponentLog getComponentLog() {
        return connectorDetails.getComponentLog();
    }

    @Override
    public List<ConfigurationStep> getConfigurationSteps() {
        try (NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
            return getConnector().getConfigurationSteps();
        }
    }

    @Override
    public FrameworkFlowContext getActiveFlowContext() {
        return activeFlowContext;
    }

    @Override
    public FrameworkFlowContext getWorkingFlowContext() {
        synchronized (workingFlowContextLock) {
            return workingFlowContextState.getContext();
        }
    }

    @Override
    public void discardWorkingConfiguration() {
        if (getCurrentState() == ConnectorState.TROUBLESHOOTING) {
            throw new IllegalStateException("Cannot discard the working configuration for " + this + " while it is in Troubleshooting mode; "
                + "exit Troubleshooting mode before discarding configuration changes.");
        }

        recreateWorkingFlowContext();
        logger.debug("Discarded working configuration for {}", this);
    }

    @Override
    public List<ConnectorAction> getAvailableActions() {
        final List<ConnectorAction> actions = new ArrayList<>();
        final ConnectorState currentState = getCurrentState();
        final boolean dataQueued = activeFlowContext.getManagedProcessGroup().isDataQueued();
        final boolean stopped = isStopped();
        final boolean troubleshooting = currentState == ConnectorState.TROUBLESHOOTING;

        actions.add(createStartAction(stopped && !troubleshooting, troubleshooting));
        actions.add(createStopAction(currentState));
        actions.add(createConfigureAction(troubleshooting));
        actions.add(createDiscardWorkingConfigAction(troubleshooting));
        actions.add(createPurgeFlowFilesAction(stopped && !troubleshooting, dataQueued));
        actions.add(createDrainFlowFilesAction(stopped && !troubleshooting, dataQueued));
        actions.add(createCancelDrainFlowFilesAction(currentState == ConnectorState.DRAINING));
        actions.add(createApplyUpdatesAction(currentState, troubleshooting));
        actions.add(createMigrateAction(stopped && !troubleshooting));
        actions.add(createChangeVersionAction(stopped));
        actions.add(createDeleteAction(stopped && !troubleshooting, dataQueued));
        actions.add(createEnterTroubleshootingAction(currentState));
        actions.add(createEndTroubleshootingAction());

        return actions;
    }

    private ConnectorAction createMigrateAction(final boolean stopped) {
        final boolean allowed;
        final String reason;

        if (!stopped) {
            allowed = false;
            reason = "Connector must be stopped";
        } else if (!(getConnector() instanceof MigratableConnector)) {
            allowed = false;
            reason = "Connector does not support migration from a Versioned flow";
        } else if (isModified()) {
            allowed = false;
            reason = "Connector has been modified since it was created; migration would overwrite those modifications";
        } else {
            allowed = true;
            reason = null;
        }

        return new StandardConnectorAction("MIGRATE", "Migrate a Versioned flow's assets and configuration into this Connector", allowed, reason);
    }

    private ConnectorAction createChangeVersionAction(final boolean stopped) {
        if (stopped) {
            return new StandardConnectorAction("CHANGE_VERSION", "Change the connector version", true, null);
        }

        return new StandardConnectorAction("CHANGE_VERSION", "Change the connector version", false, "Connector must be stopped");
    }

    private boolean isStopped() {
        final ConnectorState currentState = getCurrentState();
        if (currentState == ConnectorState.STOPPED) {
            return true;
        }
        if (currentState == ConnectorState.UPDATED || currentState == ConnectorState.UPDATE_FAILED) {
            return !hasActiveThread(getActiveFlowContext().getManagedProcessGroup());
        }

        return false;
    }

    private ConnectorAction createStartAction(final boolean stopped, final boolean troubleshooting) {
        final boolean allowed;
        final String reason;

        if (troubleshooting) {
            allowed = false;
            reason = "Connector is in Troubleshooting mode";
        } else if (!stopped) {
            allowed = false;
            reason = "Connector is not stopped";
        } else if (isExtensionMissing()) {
            allowed = false;
            reason = "Connector's extension is missing";
        } else if (managedFlowRestoreFailed) {
            allowed = false;
            reason = MANAGED_FLOW_RESTORE_FAILED_EXPLANATION;
        } else {
            final Collection<ValidationResult> validationResults = getValidationErrors();
            final boolean blockingFailure = validationResults.stream().anyMatch(StandardConnectorNode::isBlockingValidationFailure);
            if (!blockingFailure) {
                allowed = true;
                reason = null;
            } else {
                allowed = false;
                reason = "Connector is not valid: " + validationResults.stream()
                    .filter(StandardConnectorNode::isBlockingValidationFailure)
                    .map(ValidationResult::getExplanation)
                    .collect(Collectors.joining("; "));
            }
        }

        return new StandardConnectorAction("START", "Start the connector", allowed, reason);
    }

    private ConnectorAction createStopAction(final ConnectorState currentState) {
        final boolean allowed;
        final String reason;
        if (currentState == ConnectorState.TROUBLESHOOTING) {
            allowed = false;
            reason = "Connector is in Troubleshooting mode";
        } else if (currentState == ConnectorState.RUNNING || currentState == ConnectorState.STARTING) {
            allowed = true;
            reason = null;
        } else if (currentState == ConnectorState.UPDATED || currentState == ConnectorState.UPDATE_FAILED) {
            allowed = hasActiveThread(activeFlowContext.getManagedProcessGroup());
            reason = allowed ? null : "Connector is not running";
        } else {
            allowed = false;
            reason = "Connector is not running";
        }

        return new StandardConnectorAction("STOP", "Stop the connector", allowed, reason);
    }

    private ConnectorAction createConfigureAction(final boolean troubleshooting) {
        if (troubleshooting) {
            return new StandardConnectorAction("CONFIGURE", "Configure the connector", false, "Connector is in Troubleshooting mode");
        }
        return new StandardConnectorAction("CONFIGURE", "Configure the connector", true, null);
    }

    private ConnectorAction createEnterTroubleshootingAction(final ConnectorState currentState) {
        if (isExtensionMissing()) {
            return new StandardConnectorAction("ENTER_TROUBLESHOOTING", "Enter Troubleshooting mode for the connector", false,
                "Connector's extension is missing");
        }
        switch (currentState) {
            case TROUBLESHOOTING:
                return new StandardConnectorAction("ENTER_TROUBLESHOOTING", "Enter Troubleshooting mode for the connector", false,
                    "Connector is already in Troubleshooting mode");
            case STARTING, STOPPING, DRAINING, PURGING, PREPARING_FOR_UPDATE, UPDATING:
                return new StandardConnectorAction("ENTER_TROUBLESHOOTING", "Enter Troubleshooting mode for the connector", false,
                    "Connector is currently transitioning; current state is " + currentState);
            default:
                return new StandardConnectorAction("ENTER_TROUBLESHOOTING", "Enter Troubleshooting mode for the connector", true, null);
        }
    }

    private ConnectorAction createEndTroubleshootingAction() {
        // Use the quick reason check rather than the full check because this is invoked on every REST GET of the
        // Connector entity. The full check resolves the authoritative flow from the Connector plugin and runs a
        // flow-comparison that can be expensive for large managed flows.
        final Optional<String> reason = getQuickReasonCannotEndTroubleshooting();
        return new StandardConnectorAction("END_TROUBLESHOOTING", "Exit Troubleshooting mode for the connector", reason.isEmpty(), reason.orElse(null));
    }

    private ConnectorAction createDiscardWorkingConfigAction(final boolean troubleshooting) {
        final boolean allowed;
        final String reason;

        if (troubleshooting) {
            allowed = false;
            reason = "Connector is in Troubleshooting mode";
        } else if (!hasWorkingConfigurationChanges()) {
            allowed = false;
            reason = "No pending changes to discard";
        } else {
            allowed = true;
            reason = null;
        }

        return new StandardConnectorAction("DISCARD_WORKING_CONFIGURATION", "Discard any changes made to the working configuration", allowed, reason);
    }

    private boolean hasActiveThread(final ProcessGroup group) {
        for (final ProcessorNode processor : group.getProcessors()) {
            if (processor.getActiveThreadCount() > 0) {
                return true;
            }
        }

        for (final ProcessGroup childGroup : group.getProcessGroups()) {
            if (hasActiveThread(childGroup)) {
                return true;
            }
        }

        return false;
    }

    private ConnectorAction createPurgeFlowFilesAction(final boolean stopped, final boolean dataQueued) {
        return createDataQueuedAction(stopped, dataQueued, "PURGE_FLOWFILES", "Purge all FlowFiles from the connector, dropping all data without processing it");
    }

    private ConnectorAction createDrainFlowFilesAction(final boolean stopped, final boolean dataQueued) {
        return createDataQueuedAction(stopped, dataQueued, "DRAIN_FLOWFILES", "Process data that is currently in the flow but do not ingest any additional data");
    }

    private static ConnectorAction createDataQueuedAction(final boolean stopped, final boolean dataQueued, final String actionName, final String description) {
        final boolean allowed;
        final String reason;

        if (!stopped) {
            allowed = false;
            reason = "Connector must be stopped";
        } else if (!dataQueued) {
            allowed = false;
            reason = "No data is queued";
        } else {
            allowed = true;
            reason = null;
        }

        return new StandardConnectorAction(actionName, description, allowed, reason);
    }

    private ConnectorAction createCancelDrainFlowFilesAction(final boolean draining) {
        if (draining) {
            return new StandardConnectorAction("CANCEL_DRAIN_FLOWFILES", "Cancel the ongoing drain of FlowFiles", true, null);
        }

        return new StandardConnectorAction("CANCEL_DRAIN_FLOWFILES", "Cancel the ongoing drain of FlowFiles", false,
            "Connector is not currently draining FlowFiles");
    }

    private ConnectorAction createApplyUpdatesAction(final ConnectorState currentState, final boolean troubleshooting) {
        final boolean allowed;
        final String reason;

        if (troubleshooting) {
            allowed = false;
            reason = "Connector is in Troubleshooting mode";
        } else if (currentState == ConnectorState.PREPARING_FOR_UPDATE || currentState == ConnectorState.UPDATING) {
            allowed = false;
            reason = "Connector is updating";
        } else if (!hasWorkingConfigurationChanges()) {
            allowed = false;
            reason = "No pending changes";
        } else {
            allowed = true;
            reason = null;
        }

        return new StandardConnectorAction("APPLY_UPDATES", "Apply the working configuration to the active configuration", allowed, reason);
    }

    private ConnectorAction createDeleteAction(final boolean stopped, final boolean dataQueued) {
        final boolean allowed;
        final String reason;

        if (!stopped) {
            allowed = false;
            reason = "Connector must be stopped";
        } else if (dataQueued) {
            allowed = false;
            reason = "Data is queued";
        } else {
            allowed = true;
            reason = null;
        }

        return new StandardConnectorAction("DELETE", "Delete the connector", allowed, reason);
    }

    private boolean hasWorkingConfigurationChanges() {
        synchronized (workingFlowContextLock) {
            final FrameworkFlowContext workingContext = workingFlowContextState.getContext();
            if (workingContext == null) {
                return false;
            }

            final ConnectorConfiguration activeConfig = activeFlowContext.getConfigurationContext().toConnectorConfiguration();
            final ConnectorConfiguration workingConfig = workingContext.getConfigurationContext().toConnectorConfiguration();
            return !Objects.equals(activeConfig, workingConfig);
        }
    }

    @Override
    public Authorizable getParentAuthorizable() {
        return parentAuthorizable;
    }

    @Override
    public Resource getResource() {
        return ResourceFactory.getComponentResource(ResourceType.Connector, getIdentifier(), getName());
    }

    @Override
    public Optional<String> getVersionedComponentId() {
        return Optional.ofNullable(versionedComponentId.get());
    }

    @Override
    public void setVersionedComponentId(final String versionedComponentId) {
        boolean updated = false;
        while (!updated) {
            final String currentId = this.versionedComponentId.get();

            if (currentId == null) {
                updated = this.versionedComponentId.compareAndSet(null, versionedComponentId);
            } else if (currentId.equals(versionedComponentId)) {
                return;
            } else if (versionedComponentId == null) {
                updated = this.versionedComponentId.compareAndSet(currentId, null);
            } else {
                throw new IllegalStateException(this + " is already under version control");
            }
        }
    }

    @Override
    public void resetValidationState() {
        validationState.set(new ValidationState(ValidationStatus.VALIDATING, Collections.emptyList()));
        validationTrigger.triggerAsync(this);
        logger.debug("Validation state has been reset for {}", this);
    }

    @Override
    public ValidationStatus getValidationStatus() {
        return getValidationState().getStatus();
    }

    @Override
    public ValidationState getValidationState() {
        final ValidationState current = validationState.get();
        final String failureExplanation = flowEvolution.getFailureExplanation();
        if (failureExplanation == null && !managedFlowRestoreFailed) {
            return current;
        }

        final List<ValidationResult> errors = new ArrayList<>(current.getValidationErrors());
        if (managedFlowRestoreFailed) {
            errors.add(new ValidationResult.Builder()
                .subject(MANAGED_FLOW_RESTORE_VALIDATION_SUBJECT)
                .valid(false)
                .explanation(MANAGED_FLOW_RESTORE_FAILED_EXPLANATION)
                .build());
        }

        if (failureExplanation != null) {
            errors.add(createFlowEvolutionFailure(failureExplanation));
        }

        return new ValidationState(ValidationStatus.INVALID, errors);
    }

    @Override
    public Collection<ValidationResult> getValidationErrors() {
        return getValidationState().getValidationErrors();
    }

    @Override
    public ValidationState performValidation() {
        logger.debug("Performing validation for {}", this);
        try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {

            final List<ValidationResult> allResults = new ArrayList<>();

            if (unresolvedBundleValidationResult != null) {
                allResults.add(unresolvedBundleValidationResult);
            } else {
                final ConnectorValidationContext validationContext = createValidationContext(activeFlowContext);

                validateManagedFlowComponents(allResults);
                validatePropertyReferences(allResults);

                if (allResults.isEmpty()) {
                    try {
                        final List<ValidationResult> implValidationResults = getConnector().validate(activeFlowContext, validationContext);
                        allResults.addAll(implValidationResults);
                    } catch (final Exception e) {
                        allResults.add(new ValidationResult.Builder()
                            .subject("Validation Failure")
                            .valid(false)
                            .explanation("Encountered a failure while attempting to perform validation: " + e.getMessage())
                            .build());
                    }
                }
            }

            final ValidationState resultState;
            if (allResults.isEmpty()) {
                resultState = new ValidationState(ValidationStatus.VALID, Collections.emptyList());
            } else {
                // Filter out any results that are 'valid' and any results that are invalid due to the fact that a Controller Service is disabled,
                // since these will not be relevant when started.
                final List<ValidationResult> relevantResults = allResults.stream()
                    .filter(result -> !result.isValid())
                    .filter(result -> !DisabledServiceValidationResult.isMatch(result))
                    .toList();

                if (relevantResults.isEmpty()) {
                    resultState = new ValidationState(ValidationStatus.VALID, Collections.emptyList());
                } else {
                    resultState = new ValidationState(ValidationStatus.INVALID, relevantResults);
                }
            }

            validationState.set(resultState);
            final ValidationState published = getValidationState();

            if (published.getStatus() == ValidationStatus.VALID) {
                logger.info("Validation completed for {}. Connector is valid.", this);
            } else {
                logger.info("Validation completed for {}. Connector is invalid: {}", this,
                    published.getValidationErrors().stream()
                        .map(ValidationResult::getExplanation)
                        .collect(Collectors.joining("; ")));
            }

            return published;
        }
    }

    @Override
    public void validateComponents(final ValidationTrigger validationTrigger) {
        final ProcessGroup managedGroup = activeFlowContext.getManagedProcessGroup();

        for (final ProcessorNode processor : managedGroup.findAllProcessors()) {
            validationTrigger.trigger(processor);
        }

        for (final ControllerServiceNode service : managedGroup.findAllControllerServices()) {
            validationTrigger.trigger(service);
        }
    }

    private void validateManagedFlowComponents(final List<ValidationResult> results) {
        final ProcessGroup managedProcessGroup = activeFlowContext.getManagedProcessGroup();

        // Check for any missing / ghosted Processors
        final Set<String> missingProcessors = new HashSet<>();
        for (final ProcessorNode processor : managedProcessGroup.findAllProcessors()) {
            if (processor.isExtensionMissing()) {
                missingProcessors.add(getSimpleClassName(processor.getCanonicalClassName()) + " from NAR " + processor.getBundleCoordinate());
            }
        }

        if (!missingProcessors.isEmpty()) {
            results.add(new ValidationResult.Builder()
                .subject("Missing Processors")
                .valid(false)
                .explanation("The following processors are missing: " + missingProcessors)
                .build());
        }

        // Check for any missing / ghosted Controller Services
        final Set<String> missingControllerServices = new HashSet<>();
        for (final ControllerServiceNode controllerService : managedProcessGroup.findAllControllerServices()) {
            if (controllerService.isExtensionMissing()) {
                missingControllerServices.add(getSimpleClassName(controllerService.getCanonicalClassName()) + " from NAR " + controllerService.getBundleCoordinate());
            }
        }

        if (!missingControllerServices.isEmpty()) {
            results.add(new ValidationResult.Builder()
                .subject("Missing Controller Services")
                .valid(false)
                .explanation("The following controller services are missing: " + missingControllerServices)
                .build());
        }
    }

    private static String getSimpleClassName(final String canonicalClassName) {
        final int lastDot = canonicalClassName.lastIndexOf('.');
        return lastDot < 0 ? canonicalClassName : canonicalClassName.substring(lastDot + 1);
    }

    private void validatePropertyReferences(final List<ValidationResult> allResults) {
        final List<ConfigurationStep> configurationSteps = getConnector().getConfigurationSteps();
        final ConnectorConfiguration connectorConfiguration = activeFlowContext.getConfigurationContext().toConnectorConfiguration();

        for (final ConfigurationStep step : configurationSteps) {
            final NamedStepConfiguration namedStepConfig = connectorConfiguration.getNamedStepConfiguration(step.getName());
            if (namedStepConfig == null) {
                continue;
            }

            final StepConfiguration stepConfiguration = namedStepConfig.configuration();
            validatePropertyReferences(step, namedStepConfig.configuration(), allResults);

            // Check for invalid Secret and Asset references
            final Map<String, SecretReference> missingSecretsByProperty = new LinkedHashMap<>();
            final Map<String, Set<String>> missingAssetIdsByProperty = new LinkedHashMap<>();
            // Regular validation may run frequently, so cached Secret values are used here to avoid
            // repeatedly fetching from the underlying Secret Providers on every validation cycle.
            final WorkingFlowContextState workingContextState = acquireWorkingFlowContext();
            try {
                final StepConfiguration effectiveConfiguration = createEffectiveStepConfiguration(workingContextState.getContext(), step.getName(), stepConfiguration);
                resolvePropertyReferences(step, stepConfiguration, effectiveConfiguration, false, missingSecretsByProperty, missingAssetIdsByProperty, true);
            } finally {
                releaseWorkingFlowContext(workingContextState);
            }
            addInvalidReferenceResults(allResults, step.getName(), missingSecretsByProperty, missingAssetIdsByProperty);
        }
    }

    private void addInvalidReferenceResults(final List<ValidationResult> results, final String stepName, final Map<String, SecretReference> missingSecretsByProperty,
                                            final Map<String, Set<String>> missingAssetIdsByProperty) {
        missingSecretsByProperty.forEach((propertyName, missingSecretRef) -> {
            final String secretName = missingSecretRef.getFullyQualifiedName() != null ? missingSecretRef.getFullyQualifiedName() : missingSecretRef.getSecretName();
            results.add(new ValidationResult.Builder()
                .subject(stepName + " / " + propertyName)
                .valid(false)
                .explanation("The referenced secret [" + secretName + "] could not be found")
                .build());
        });

        missingAssetIdsByProperty.forEach((propertyName, missingAssetIds) -> {
            for (final String missingAssetId : missingAssetIds) {
                results.add(new ValidationResult.Builder()
                    .subject(stepName + " / " + propertyName)
                    .valid(false)
                    .explanation("The referenced asset [" + missingAssetId + "] could not be found")
                    .build());
            }
        });
    }

    private void validatePropertyReferences(final ConfigurationStep step, final StepConfiguration stepConfig, final List<ValidationResult> allResults) {
        final Map<String, ConnectorPropertyDescriptor> descriptorLookup = buildPropertyDescriptorLookup(step);
        for (final ConnectorPropertyGroup propertyGroup : step.getPropertyGroups()) {
            for (final ConnectorPropertyDescriptor descriptor : propertyGroup.getProperties()) {
                if (!isPropertyDependencySatisfied(descriptor, descriptorLookup::get, stepConfig)) {
                    continue;
                }

                final PropertyType propertyType = descriptor.getType();
                final ConnectorValueReference reference = stepConfig.getPropertyValue(descriptor.getName());

                final String subject = step.getName() + " / " + descriptor.getName();

                if (!isReferenceAllowed(reference, propertyType)) {
                    final String providedReferenceType = switch (reference.getValueType()) {
                        case ASSET_REFERENCE -> "<Asset reference>";
                        case SECRET_REFERENCE -> "<Secret reference>";
                        case STRING_LITERAL -> "<Explicit value>";
                    };

                    final String expectedReferenceType = propertyType == PropertyType.SECRET ? "a Secret reference" : "an Explicit value";

                    allResults.add(new ValidationResult.Builder()
                        .subject(subject)
                        .input(providedReferenceType)
                        .explanation("This property must be configured with " + expectedReferenceType)
                        .build());
                }
            }
        }
    }

    private boolean isReferenceAllowed(final ConnectorValueReference reference, final PropertyType propertyType) {
        // If the reference is null or its value is unset, then it is allowed
        if (reference == null) {
            return true;
        }

        switch (reference) {
            case StringLiteralValue stringLiteralValue -> {
                if (stringLiteralValue.getValue() == null) {
                    return true;
                }
            }
            case AssetReference assetReference -> {
                if (assetReference.getAssetIdentifiers() == null || assetReference.getAssetIdentifiers().isEmpty()) {
                    return true;
                }
            }
            case SecretReference secretReference -> {
                if (isEmptySecretReference(secretReference)) {
                    return true;
                }
            }
        }

        if (propertyType == PropertyType.SECRET) {
            return reference.getValueType() == ConnectorValueType.SECRET_REFERENCE;
        }

        if (propertyType == PropertyType.ASSET || propertyType == PropertyType.ASSET_LIST) {
            return reference.getValueType() == ConnectorValueType.ASSET_REFERENCE;
        }

        return reference.getValueType() != ConnectorValueType.SECRET_REFERENCE && reference.getValueType() != ConnectorValueType.ASSET_REFERENCE;
    }

    private ConnectorValidationContext createValidationContext(final FrameworkFlowContext context) {
        final DescribedValueProvider allowableValueProvider = (stepName, propertyName) ->
            fetchAllowableValues(stepName, propertyName, context);
        final ConnectorConfiguration connectorConfiguration = context.getConfigurationContext().toConnectorConfiguration();
        return new StandardConnectorValidationContext(connectorConfiguration, allowableValueProvider, context.getParameterContext());
    }

    private List<DescribedValue> fetchAllowableValues(final String stepName, final String propertyName, final FlowContext context) {
        final List<DescribedValue> allowableValues;
        try (NarCloseable ignored = NarCloseable.withComponentNarLoader(extensionManager, getConnector().getClass(), getIdentifier())) {
            allowableValues = getConnector().fetchAllowableValues(stepName, propertyName, context);
        }

        if (allowableValues == null || allowableValues.isEmpty()) {
            return Collections.emptyList();
        }

        return allowableValues;
    }

    private final class EvolvingConnectorAdapter implements ConnectorFlowEvolution.EvolvingConnector {
        @Override
        public boolean isExtensionMissing() {
            return extensionMissing;
        }

        @Override
        public Bundle getLoadedBundle() {
            return bundleCoordinate == null ? null : loadedBundle();
        }

        @Override
        public FrameworkFlowContext getActiveFlowContext() {
            return activeFlowContext;
        }

        @Override
        public ComponentLog getComponentLog() {
            return StandardConnectorNode.this.getComponentLog();
        }

        @Override
        public ParameterSecretReferences.Resolution resolveParameterSecrets(final VersionedParameterContext parameterContext,
                final Map<String, SecretReference> parameterSecretReferences) {
            return snapshotMapper.resolve(parameterContext, parameterSecretReferences, initializationContext.getSecretsManager());
        }

        @Override
        public void setUnresolvedParameterSecretReferences(final Map<String, SecretReference> unresolvedReferences) {
            unresolvedParameterSecretReferences = unresolvedReferences;
        }

        @Override
        public List<ValidationResult> validateManagedFlowComponents() {
            final List<ValidationResult> results = new ArrayList<>();
            StandardConnectorNode.this.validateManagedFlowComponents(results);
            return results;
        }

        @Override
        public CompletableFuture<Void> invokeFlowEvolutionHook(final FlowEvolutionContext context) throws FlowUpdateException {
            try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(getConnector().getClass().getClassLoader())) {
                return getConnector().prepareForFlowEvolution(context);
            }
        }

        @Override
        public VersionedExternalFlow getUpgradedFlow() throws Exception {
            try (final NarCloseable ignored = NarCloseable.withComponentNarLoader(getConnector().getClass().getClassLoader())) {
                return getConnector().getActiveFlow(getWorkingFlowContext());
            }
        }

        @Override
        public ConnectorFlowSnapshot captureSnapshot() {
            return createAuthoritativeSnapshot();
        }

        @Override
        public String toString() {
            return StandardConnectorNode.this.toString();
        }
    }

    private static final class WorkingFlowContextState {
        private final FrameworkFlowContext context;
        private int useCount;
        private boolean retired;
        private boolean destroyed;

        private WorkingFlowContextState(final FrameworkFlowContext context) {
            this.context = context;
        }

        private FrameworkFlowContext getContext() {
            return context;
        }

        private void incrementUseCount() {
            useCount++;
        }

        private boolean decrementUseCount() {
            if (useCount == 0) {
                throw new IllegalStateException("Cannot release a working flow context that is not in use");
            }

            useCount--;
            return retired && useCount == 0 && claimDestruction();
        }

        private boolean retire() {
            if (retired) {
                return false;
            }

            retired = true;
            return useCount == 0;
        }

        private boolean claimDestruction() {
            if (destroyed) {
                return false;
            }

            destroyed = true;
            return true;
        }
    }

    @Override
    public boolean equals(final Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final StandardConnectorNode that = (StandardConnectorNode) o;
        return Objects.equals(identifier, that.identifier);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(identifier);
    }

    @Override
    public String toString() {
        return "StandardConnectorNode[id=" + identifier + ", name=" + name + ", state=" + stateTransition.getCurrentState() + "]";
    }
}
