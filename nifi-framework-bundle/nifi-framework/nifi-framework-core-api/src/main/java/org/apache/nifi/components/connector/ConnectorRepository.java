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
import org.apache.nifi.components.connector.components.FlowContext;
import org.apache.nifi.components.connector.secrets.SecretsManager;
import org.apache.nifi.flow.Bundle;
import org.apache.nifi.flow.VersionedConfigurationStep;
import org.apache.nifi.flow.VersionedConnector;

import java.io.IOException;
import java.io.InputStream;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Future;

public interface ConnectorRepository {

    void initialize(ConnectorRepositoryInitializationContext context);

    /**
     * Verifies that a connector with the given identifier can be created. This checks that the connector
     * does not already exist in the repository, and if a ConnectorConfigurationProvider is configured,
     * delegates to the provider's verifyCreate method to ensure the external store can support the operation.
     *
     * @param connectorId the identifier of the connector to be created
     * @throws IllegalStateException if a connector with the given identifier already exists
     * @throws ConnectorConfigurationProviderException if the provider rejects the create operation
     */
    void verifyCreate(String connectorId);

    /**
     * Adds the given Connector to the Repository
     * @param connector the Connector to add
     */
    void addConnector(ConnectorNode connector);

    /**
     * Restores a previously added Connector to the Repository on restart.
     * This is differentiated from addConnector in that this method is not called
     * for newly created Connectors during the typical lifecycle of NiFi, but rather
     * only to notify the Repository of Connectors that were present when NiFi was last shutdown.
     *
     * @param connector the Connector to restore
     */
    void restoreConnector(ConnectorNode connector);

    /**
     * Synchronizes a connector during flow inheritance. This method handles the full lifecycle:
     * looking up or creating the local {@link ConnectorNode}, consulting the
     * {@link ConnectorConfigurationProvider} for external state and configuration, checking
     * the current {@link ConnectorState}, waiting for transient states to resolve, comparing
     * configuration, applying changes via {@link #inheritConfiguration}, and updating the
     * run state.
     *
     * <p>The repository owns connector creation — if the connector does not exist locally,
     * the repository will create it (unless the provider directive indicates the connector
     * should be removed or rejected).</p>
     *
     * <p>When a {@link ConnectorConfigurationProvider} is configured, the provider's
     * {@link ConnectorConfigurationProvider#getSyncDirective(String, org.apache.nifi.flow.VersionedConnectorState)}
     * method is called to obtain a {@link ConnectorSyncDirective} that may override the
     * working configuration, name, or scheduled state from the versioned flow.</p>
     *
     * @param versionedConnector the proposed connector from the versioned flow
     * @return a {@link ConnectorSyncResult} indicating the outcome
     */
    ConnectorSyncResult syncConnector(VersionedConnector versionedConnector);

    /**
     * Verifies that the connector with the given identifier can be deleted. This checks
     * the Connector's own lifecycle rules (e.g., no queued FlowFiles) and, if a
     * {@link ConnectorConfigurationProvider} is configured, gives the provider an opportunity
     * to veto the deletion.
     *
     * @param connector the Connector to verify
     * @throws IllegalStateException if the Connector cannot be deleted
     */
    void verifyDelete(ConnectorNode connector);

    /**
     * Removes the given Connector from the Repository
     * @param connectorId the identifier of the Connector to remove
     */
    void removeConnector(String connectorId);

    /**
     * Gets the Connector with the given identifier.
     *
     * @param identifier the identifier of the Connector to get
     * @param syncMode whether to consult the {@link ConnectorConfigurationProvider} (if configured)
     *                 to refresh local state from the external store before returning, or whether
     *                 to return the in-memory copy as-is. See {@link ConnectorSyncMode}.
     * @return the Connector with the given identifier, or null if no such Connector exists
     */
    ConnectorNode getConnector(String identifier, ConnectorSyncMode syncMode);

    /**
     * Returns all Connectors in the Repository.
     *
     * @param syncMode whether to consult the {@link ConnectorConfigurationProvider} (if configured)
     *                 to refresh each connector's local state from the external store before
     *                 returning, or whether to return the in-memory copies as-is. See
     *                 {@link ConnectorSyncMode}.
     * @return all Connectors in the Repository
     */
    List<ConnectorNode> getConnectors(ConnectorSyncMode syncMode);

    /**
     * Starts the given Connector, managing any appropriate lifecycle events.
     * When a flow evolution is pending, the context persists the flow once, after the upgraded flow is applied. A failed evolution is not persisted.
     * The context is required even when no evolution is pending.
     *
     * @param connector the Connector to start
     * @param persistenceContext persists the flow during evolution
     * @return a CompletableFuture that will be completed when the Connector has started
     * @throws NullPointerException if the persistence context is null
     */
    Future<Void> startConnector(ConnectorNode connector, ConnectorUpdateContext persistenceContext);

    /**
     * Stops the given Connector, managing any appropriate lifecycle events.
     * @param connector the Connector to stop
     * @return a CompletableFuture that will be completed when the Connector has stopped
     */
    Future<Void> stopConnector(ConnectorNode connector);

    /**
     * Restarts the given Connector, managing any appropriate lifecycle events.
     *
     * @param connector the Connector to restart
     * @return a CompletableFuture that will be completed when the Connector has restarted
     */
    Future<Void> restartConnector(ConnectorNode connector);

    /**
     * Updates the metadata of a Connector, such as its name. This method should be used instead of calling
     * {@link ConnectorNode#setName(String)} directly, so that the ConnectorRepository can synchronize
     * changes with the ConnectorConfigurationProvider if one is configured.
     *
     * @param connector the Connector to update
     * @param name the new name for the Connector
     * @throws IllegalStateException if the working configuration of the Connector cannot be modified, as described in
     * {@link #verifyConfigureConnector(ConnectorNode)}
     */
    void updateConnector(ConnectorNode connector, String name);

    void configureConnector(ConnectorNode connector, String stepName, StepConfiguration configuration) throws FlowUpdateException;

    /**
     * Verifies that the working configuration of the given Connector can be modified. It cannot be modified while the
     * Connector is in Troubleshooting mode, while it is draining FlowFiles, or while an update to it is in progress,
     * because the update applies the working configuration that was current when it started.
     *
     * @param connector the Connector to verify
     * @throws IllegalStateException if the working configuration of the Connector cannot be modified
     */
    void verifyConfigureConnector(ConnectorNode connector);

    void applyUpdate(ConnectorNode connector, ConnectorUpdateContext context) throws FlowUpdateException;

    /**
     * Verifies that an update can be applied to the given Connector. An update cannot be applied while an earlier update
     * to the same Connector is still in progress, because two updates applied concurrently race on the Connector's state.
     * Nor can it be applied while the Connector is draining FlowFiles, because the drain sets the Connector's state when
     * it finishes and would overwrite the state of the update.
     *
     * @param connector the Connector to verify
     * @throws IllegalStateException if an update to the Connector is already in progress or the Connector is draining
     */
    void verifyApplyUpdate(ConnectorNode connector);

    void inheritConfiguration(ConnectorNode connector, List<VersionedConfigurationStep> activeFlowConfiguration,
        List<VersionedConfigurationStep> workingFlowConfiguration, Bundle flowContextBundle) throws FlowUpdateException;

    void discardWorkingConfiguration(ConnectorNode connector);

    /**
     * Verifies that the working configuration of the given Connector can be discarded. The same rules apply as for
     * {@link #verifyConfigureConnector(ConnectorNode)}.
     *
     * @param connector the Connector to verify
     * @throws IllegalStateException if the working configuration of the Connector cannot be discarded
     */
    void verifyDiscardWorkingConfiguration(ConnectorNode connector);

    /**
     * Verifies that the given Connector can transition into Troubleshooting mode. This verification
     * consults the Connector's own lifecycle rules (see {@link ConnectorNode#verifyCanEnterTroubleshooting()})
     * and, if a {@link ConnectorConfigurationProvider} is configured, also delegates to the provider's
     * {@link ConnectorConfigurationProvider#verifyEnterTroubleshooting(String)} so that an external
     * system may veto the transition.
     *
     * @param connector the Connector to verify
     * @throws IllegalStateException if the Connector cannot be transitioned into Troubleshooting mode
     */
    void verifyEnterTroubleshooting(ConnectorNode connector);

    /**
     * Transitions the given Connector into Troubleshooting mode. While in this mode, lifecycle operations
     * (start, stop, drain, purge, verify, update, configure, and any methods defined for Connector customer UIs) are disabled and the user may directly edit
     * the Connector's Managed Process Group.
     *
     * @param connector the Connector to transition into Troubleshooting mode
     * @throws IllegalStateException if the Connector cannot be transitioned into Troubleshooting mode
     */
    void enterTroubleshooting(ConnectorNode connector);

    /**
     * Verifies that the given Connector can transition out of Troubleshooting mode. This verification
     * consults the Connector's own lifecycle rules (see {@link ConnectorNode#verifyCanEndTroubleshooting()})
     * and, if a {@link ConnectorConfigurationProvider} is configured, also delegates to the provider's
     * {@link ConnectorConfigurationProvider#verifyEndTroubleshooting(String)} so that an external
     * system may veto the transition.
     *
     * @param connector the Connector to verify
     * @throws IllegalStateException if the Connector cannot be transitioned out of Troubleshooting mode
     */
    void verifyEndTroubleshooting(ConnectorNode connector);

    /**
     * Exits Troubleshooting mode on the given Connector by discarding any user edits made to the Managed
     * Process Group and restoring the Connector's authoritative flow, as provided by
     * {@link Connector#getActiveFlow(FlowContext)}.
     *
     * @param connector the Connector to transition out of Troubleshooting mode
     * @throws IllegalStateException if the Connector cannot be transitioned out of Troubleshooting mode because it does not adhere
     * to the pre-conditions enforced by {@link ConnectorNode#verifyCanEndTroubleshooting()}
     * @throws FlowUpdateException if unable to apply the authoritative flow defined by the Connector
     */
    void endTroubleshooting(ConnectorNode connector) throws FlowUpdateException;

    SecretsManager getSecretsManager();

    /**
     * Creates a new ConnectorStateTransition instance for managing the lifecycle state of a connector.
     *
     * @param type the connector type
     * @param id the connector identifier
     * @return a new ConnectorStateTransition instance
     */
    ConnectorStateTransition createStateTransition(String type, String id);

    FrameworkConnectorInitializationContextBuilder createInitializationContextBuilder();

    /**
     * Verifies that an asset can be stored for the given Connector. An asset cannot be stored while the Connector is
     * draining FlowFiles or while an update to it is in progress, because the update deletes every asset that its
     * configuration does not reference when it completes. An asset can be stored while the Connector is in
     * Troubleshooting mode.
     *
     * @param connector the Connector to verify
     * @throws IllegalStateException if an asset cannot be stored for the Connector
     */
    void verifyStoreAsset(ConnectorNode connector);

    /**
     * Stores an asset for the given connector. If a {@link ConnectorConfigurationProvider} is configured,
     * the asset is also uploaded to the external store and a mapping between the NiFi asset ID and the
     * external ID is recorded. If the provider upload fails, the local asset is rolled back.
     *
     * @param connectorId the identifier of the connector that owns the asset
     * @param assetId the NiFi-assigned asset identifier (UUID)
     * @param assetName the filename of the asset
     * @param content the binary content of the asset
     * @return the stored Asset
     * @throws IOException if an I/O error occurs during storage
     * @throws IllegalStateException if an asset cannot be stored for the Connector, as described in
     * {@link #verifyStoreAsset(ConnectorNode)}
     */
    Asset storeAsset(String connectorId, String assetId, String assetName, InputStream content) throws IOException;

    /**
     * Retrieves an asset by its NiFi-assigned identifier.
     *
     * @param assetId the NiFi-assigned asset identifier (UUID)
     * @return an Optional containing the asset if found, or empty if no asset exists with the given ID
     */
    Optional<Asset> getAsset(String assetId);

    /**
     * Retrieves all assets belonging to the given connector.
     *
     * @param connectorId the identifier of the connector
     * @return the list of assets for the connector
     */
    List<Asset> getAssets(String connectorId);

    /**
     * Deletes all assets belonging to the given connector from the local store and,
     * if a {@link ConnectorConfigurationProvider} is configured, from the external store as well.
     *
     * @param connectorId the identifier of the connector whose assets should be deleted
     */
    void deleteAssets(String connectorId);

    /**
     * Deletes only the specified assets from the given connector. Used by the connector migration
     * rollback path to remove only the assets that the migration attempt created via
     * {@link org.apache.nifi.components.connector.migration.ConnectorMigrationContext#copyAssetFromSource(String)},
     * leaving any pre-existing assets intact.
     *
     * @param connectorId the identifier of the connector whose assets should be deleted
     * @param assetIdentifiers the identifiers of the specific assets to delete; may be {@code null} or empty,
     *                         in which case no assets are deleted
     */
    void deleteAssets(String connectorId, Collection<String> assetIdentifiers);

    /**
     * Ensures that asset binaries for the given connector are available locally by downloading
     * any missing or changed assets from the external {@link ConnectorConfigurationProvider}.
     * This is a no-op if no provider is configured. This method should be called before operations
     * that need local asset files to be present, such as configuration verification.
     *
     * @param connector the connector whose assets should be synced
     */
    void syncAssetsFromProvider(ConnectorNode connector);

    /**
     * Marks the connector with the given identifier as having a migration in progress. While a migration is in
     * progress, {@link #syncConnector(VersionedConnector)} must not reclaim unreferenced assets for the connector,
     * because a migration copies assets before the managed Process Group is rebuilt to reference them; reclaiming
     * during that window could delete assets the migration just copied.
     *
     * @param connectorId the identifier of the connector whose migration is starting
     */
    default void beginMigration(final String connectorId) {
    }

    /**
     * Clears the migration-in-progress marker set by {@link #beginMigration(String)} for the connector with the
     * given identifier. Implementations must invoke this from a {@code finally} block so the marker is cleared
     * whether the migration succeeds or fails.
     *
     * @param connectorId the identifier of the connector whose migration has finished
     */
    default void endMigration(final String connectorId) {
    }

    /**
     * Gives the {@link ConnectorConfigurationProvider}, if one is configured, the opportunity to reject a migration
     * into the connector with the given identifier before the framework begins the migration. Implementations that
     * have no provider treat this as a no-op.
     *
     * @param connectorId the identifier of the connector that is being migrated
     * @throws RuntimeException if the provider rejects the migration; the exception is propagated to the caller
     */
    default void verifyMigration(final String connectorId) {
    }

    /**
     * Notifies the {@link ConnectorConfigurationProvider}, if one is configured, that a migration into the connector
     * with the given identifier has completed and is durable. Implementations that have no provider treat this as a
     * no-op.
     *
     * @param connectorId the identifier of the connector that inherited the migration
     * @param sourceProcessGroupId the identifier of the local Process Group that was migrated from, or {@code null}
     *                             when the migration source was an uploaded payload rather than a local Process Group
     */
    default void notifyMigrationComplete(final String connectorId, final String sourceProcessGroupId) {
    }

    /**
     * Shuts down repository-managed lifecycle resources.
     */
    default void shutdown() {
    }
}
