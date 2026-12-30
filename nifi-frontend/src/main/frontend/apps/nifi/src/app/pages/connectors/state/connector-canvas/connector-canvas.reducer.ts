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

import { createReducer, on } from '@ngrx/store';
import {
    ConnectorCanvasComponentEntity,
    ConnectorCanvasState,
    initialConnectorCanvasState,
    REFRESHING_REMOTE_PROCESS_GROUP
} from './index';
import * as ConnectorCanvasActions from './connector-canvas.actions';
import { BulletinEntity, ComponentType, ConnectionEntity, Revision } from '@nifi/shared';

function hasCurrentOrNewerRevision(current: Revision, incoming: Revision): boolean {
    return incoming.version >= current.version;
}

function replaceBulletins<E extends { id: string }>(collection: E[], id: string, bulletins: BulletinEntity[]): E[] {
    return collection.map((entity) => (entity.id === id ? { ...entity, bulletins } : entity));
}

/**
 * Clears the refresh session. A Remote Process Group still showing the `Refreshing...`
 * placeholder gets back the `flowRefreshed` value observed when the session started.
 */
function endRefreshSession(state: ConnectorCanvasState): ConnectorCanvasState {
    const request = state.refreshRpgDetails?.request;
    if (!request) {
        return state;
    }
    return {
        ...state,
        refreshRpgDetails: null,
        remoteProcessGroups: state.remoteProcessGroups.map((remoteProcessGroup) =>
            remoteProcessGroup.id === request.id &&
            remoteProcessGroup.component?.flowRefreshed === REFRESHING_REMOTE_PROCESS_GROUP
                ? {
                      ...remoteProcessGroup,
                      component: { ...remoteProcessGroup.component, flowRefreshed: request.refreshTimestamp }
                  }
                : remoteProcessGroup
        )
    };
}

function replaceIfCurrentOrNewer<E extends { id: string; revision: Revision }>(
    collection: E[],
    id: string,
    incoming: E
): E[] {
    return collection.map((entity) =>
        entity.id === id && hasCurrentOrNewerRevision(entity.revision, incoming.revision) ? incoming : entity
    );
}

function replaceComponent(
    state: ConnectorCanvasState,
    componentId: string,
    componentType: ComponentType,
    component: ConnectorCanvasComponentEntity
): ConnectorCanvasState {
    switch (componentType) {
        case ComponentType.Processor:
            return {
                ...state,
                processors: replaceIfCurrentOrNewer(
                    state.processors,
                    componentId,
                    component as (typeof state.processors)[number]
                )
            };
        case ComponentType.InputPort:
            return {
                ...state,
                inputPorts: replaceIfCurrentOrNewer(
                    state.inputPorts,
                    componentId,
                    component as (typeof state.inputPorts)[number]
                )
            };
        case ComponentType.OutputPort:
            return {
                ...state,
                outputPorts: replaceIfCurrentOrNewer(
                    state.outputPorts,
                    componentId,
                    component as (typeof state.outputPorts)[number]
                )
            };
        case ComponentType.ProcessGroup:
            return {
                ...state,
                processGroups: replaceIfCurrentOrNewer(
                    state.processGroups,
                    componentId,
                    component as (typeof state.processGroups)[number]
                )
            };
        case ComponentType.RemoteProcessGroup:
            return {
                ...state,
                remoteProcessGroups: replaceIfCurrentOrNewer(
                    state.remoteProcessGroups,
                    componentId,
                    component as (typeof state.remoteProcessGroups)[number]
                )
            };
        case ComponentType.Funnel:
            return {
                ...state,
                funnels: replaceIfCurrentOrNewer(
                    state.funnels,
                    componentId,
                    component as (typeof state.funnels)[number]
                )
            };
        case ComponentType.Label:
            return {
                ...state,
                labels: replaceIfCurrentOrNewer(state.labels, componentId, component as (typeof state.labels)[number])
            };
        case ComponentType.Connection:
            return {
                ...state,
                connections: replaceIfCurrentOrNewer(
                    state.connections,
                    componentId,
                    component as (typeof state.connections)[number]
                )
            };
        default:
            return state;
    }
}

function reconcileIfCurrentOrNewer<E extends { id: string; revision: Revision }>(collection: E[], incoming: E): E[] {
    const current = collection.find((entity) => entity.id === incoming.id);
    if (!current) {
        return [...collection, incoming];
    }
    return hasCurrentOrNewerRevision(current.revision, incoming.revision)
        ? collection.map((entity) => (entity.id === incoming.id ? incoming : entity))
        : collection;
}

function processComponentCollection<E extends { id: string; revision: Revision }>(
    proposedComponents: E[],
    currentComponents: E[],
    addedCache: string[],
    removedCache: string[],
    connectedStateChanged: boolean
): E[] {
    const currentById = new Map(currentComponents.map((component) => [component.id, component]));
    const proposedIds = new Set(proposedComponents.map((component) => component.id));
    const components = proposedComponents
        .filter((component) => !removedCache.includes(component.id))
        .map((proposedComponent) => {
            const currentComponent = currentById.get(proposedComponent.id);
            return currentComponent &&
                !connectedStateChanged &&
                !hasCurrentOrNewerRevision(currentComponent.revision, proposedComponent.revision)
                ? currentComponent
                : proposedComponent;
        });

    currentComponents.forEach((currentComponent) => {
        if (!proposedIds.has(currentComponent.id) && addedCache.includes(currentComponent.id)) {
            components.push(currentComponent);
        }
    });

    return components;
}

export const connectorCanvasReducer = createReducer(
    initialConnectorCanvasState,

    on(ConnectorCanvasActions.loadConnectorFlow, (state, { connectorId, processGroupId }) => ({
        ...state,
        connectorId,
        processGroupId,
        loadingStatus: 'loading' as const,
        error: null,
        ...(connectorId !== state.connectorId || processGroupId !== state.processGroupId
            ? {
                  labels: [],
                  funnels: [],
                  inputPorts: [],
                  outputPorts: [],
                  remoteProcessGroups: [],
                  processGroups: [],
                  processors: [],
                  connections: [],
                  addedCache: [],
                  removedCache: [],
                  pendingAuthoritativeSnapshot: false,
                  hasLoadedFlow: false,
                  parameterContext: null,
                  processGroupRevision: null,
                  refreshRpgDetails: null,
                  currentProcessGroupDrainSummary: null,
                  resolvedExecutionEngine: null
              }
            : {})
    })),

    on(ConnectorCanvasActions.resetConnectorCanvasState, () => ({
        ...initialConnectorCanvasState
    })),

    on(
        ConnectorCanvasActions.loadConnectorFlowSuccess,
        (
            state,
            {
                connectorId,
                processGroupId,
                processGroupRevision,
                parentProcessGroupId,
                breadcrumb,
                permissions,
                currentProcessGroupDrainSummary,
                resolvedExecutionEngine,
                labels,
                funnels,
                inputPorts,
                outputPorts,
                remoteProcessGroups,
                processGroups,
                processors,
                connections,
                reconciliationSnapshot,
                connectedStateChanged
            }
        ) => {
            const requestedAddedIds = new Set(reconciliationSnapshot.addedCache);
            const requestedRemovedIds = new Set(reconciliationSnapshot.removedCache);
            const addedCache = connectedStateChanged
                ? state.addedCache.filter((id) => !requestedAddedIds.has(id))
                : state.addedCache;
            const removedCache = connectedStateChanged
                ? state.removedCache.filter((id) => !requestedRemovedIds.has(id))
                : state.removedCache;
            const snapshotIds = new Set(
                [
                    ...labels,
                    ...funnels,
                    ...inputPorts,
                    ...outputPorts,
                    ...remoteProcessGroups,
                    ...processGroups,
                    ...processors,
                    ...connections
                ].map((entity) => entity.id)
            );
            const snapshotIdsOrConnectionEndpoints = new Set([
                ...snapshotIds,
                ...connections.flatMap((connection) => [connection.sourceId, connection.destinationId])
            ]);
            const reconciledConnections = connections.filter(
                (connection) =>
                    !removedCache.includes(connection.sourceId) && !removedCache.includes(connection.destinationId)
            );
            return {
                ...state,
                connectorId,
                processGroupId,
                processGroupRevision,
                parentProcessGroupId,
                breadcrumb,
                permissions,
                currentProcessGroupDrainSummary,
                resolvedExecutionEngine,
                labels: processComponentCollection(
                    labels,
                    state.labels,
                    addedCache,
                    removedCache,
                    connectedStateChanged
                ),
                funnels: processComponentCollection(
                    funnels,
                    state.funnels,
                    addedCache,
                    removedCache,
                    connectedStateChanged
                ),
                inputPorts: processComponentCollection(
                    inputPorts,
                    state.inputPorts,
                    addedCache,
                    removedCache,
                    connectedStateChanged
                ),
                outputPorts: processComponentCollection(
                    outputPorts,
                    state.outputPorts,
                    addedCache,
                    removedCache,
                    connectedStateChanged
                ),
                remoteProcessGroups: processComponentCollection(
                    remoteProcessGroups,
                    state.remoteProcessGroups,
                    addedCache,
                    removedCache,
                    connectedStateChanged
                ),
                processGroups: processComponentCollection(
                    processGroups,
                    state.processGroups,
                    addedCache,
                    removedCache,
                    connectedStateChanged
                ),
                processors: processComponentCollection(
                    processors,
                    state.processors,
                    addedCache,
                    removedCache,
                    connectedStateChanged
                ),
                connections: processComponentCollection(
                    reconciledConnections,
                    state.connections,
                    addedCache,
                    removedCache,
                    connectedStateChanged
                ),
                addedCache: connectedStateChanged
                    ? addedCache
                    : state.addedCache.filter((id) => !requestedAddedIds.has(id) || !snapshotIds.has(id)),
                removedCache: connectedStateChanged
                    ? removedCache
                    : state.removedCache.filter(
                          (id) => !requestedRemovedIds.has(id) || snapshotIdsOrConnectionEndpoints.has(id)
                      ),
                pendingAuthoritativeSnapshot: false,
                hasLoadedFlow: true,
                loadingStatus: 'success' as const,
                error: null
            };
        }
    ),

    on(ConnectorCanvasActions.setDragging, (state, { dragging }) => ({
        ...state,
        dragging
    })),

    on(ConnectorCanvasActions.markAuthoritativeSnapshotPending, (state) => ({
        ...state,
        pendingAuthoritativeSnapshot: true
    })),

    on(
        ConnectorCanvasActions.loadConnectorFlowFailure,
        (state, { errorContext, isRefresh, connectedStateChanged }) => ({
            ...state,
            loadingStatus: isRefresh ? ('refresh-error' as const) : ('error' as const),
            error: errorContext.errors.join(', '),
            pendingAuthoritativeSnapshot: state.pendingAuthoritativeSnapshot || connectedStateChanged
        })
    ),

    on(ConnectorCanvasActions.navigateWithoutTransform, (state) => ({
        ...state,
        skipTransform: true
    })),

    on(ConnectorCanvasActions.setSkipTransform, (state, { skipTransform }) => ({
        ...state,
        skipTransform
    })),

    on(
        ConnectorCanvasActions.updateComponentPositionsBulk,
        ConnectorCanvasActions.updateConnectionBendPoints,
        ConnectorCanvasActions.updateConnectionLabelIndex,
        ConnectorCanvasActions.updateConnectionDestination,
        ConnectorCanvasActions.saveEditedConnection,
        ConnectorCanvasActions.resizeLabel,
        ConnectorCanvasActions.submitCreateConnection,
        ConnectorCanvasActions.createCanvasComponent,
        ConnectorCanvasActions.uploadProcessGroup,
        ConnectorCanvasActions.deleteSelectedComponents,
        ConnectorCanvasActions.updateProcessor,
        ConnectorCanvasActions.updatePort,
        ConnectorCanvasActions.updateRemoteProcessGroup,
        ConnectorCanvasActions.updateProcessGroup,
        ConnectorCanvasActions.updateLabel,
        ConnectorCanvasActions.pasteFromClipboard,
        ConnectorCanvasActions.groupCanvasComponents,
        (state) => ({ ...state, saving: true })
    ),

    // Clear dragging as well so dialog-less drops (Funnel, Label) reset the palette.
    on(ConnectorCanvasActions.createCanvasComponentSuccess, (state, { response }) => {
        const next = {
            ...state,
            saving: false,
            dragging: false,
            addedCache: [...new Set([...state.addedCache, response.payload.id])]
        };
        switch (response.type) {
            case ComponentType.Processor:
                return { ...next, processors: reconcileIfCurrentOrNewer(state.processors, response.payload) };
            case ComponentType.InputPort:
                return { ...next, inputPorts: reconcileIfCurrentOrNewer(state.inputPorts, response.payload) };
            case ComponentType.OutputPort:
                return { ...next, outputPorts: reconcileIfCurrentOrNewer(state.outputPorts, response.payload) };
            case ComponentType.ProcessGroup:
                return { ...next, processGroups: reconcileIfCurrentOrNewer(state.processGroups, response.payload) };
            case ComponentType.RemoteProcessGroup:
                return {
                    ...next,
                    remoteProcessGroups: reconcileIfCurrentOrNewer(state.remoteProcessGroups, response.payload)
                };
            case ComponentType.Funnel:
                return { ...next, funnels: reconcileIfCurrentOrNewer(state.funnels, response.payload) };
            case ComponentType.Label:
                return { ...next, labels: reconcileIfCurrentOrNewer(state.labels, response.payload) };
        }
    }),

    on(ConnectorCanvasActions.createCanvasComponentFailure, (state) => ({
        ...state,
        saving: false,
        dragging: false
    })),

    // Upload pushes the new process group through createCanvasComponentSuccess.
    on(
        ConnectorCanvasActions.uploadProcessGroupSuccess,
        ConnectorCanvasActions.uploadProcessGroupFailure,
        ConnectorCanvasActions.deleteSelectedComponentsFailure,
        ConnectorCanvasActions.pasteFromClipboardFailure,
        ConnectorCanvasActions.groupCanvasComponentsSuccess,
        ConnectorCanvasActions.groupCanvasComponentsFailure,
        (state) => ({
            ...state,
            saving: false
        })
    ),

    on(ConnectorCanvasActions.pasteFromClipboardSuccess, (state, { response }) => {
        const { flow } = response;
        const pasted = {
            processors: flow.processors ?? [],
            inputPorts: flow.inputPorts ?? [],
            outputPorts: flow.outputPorts ?? [],
            processGroups: flow.processGroups ?? [],
            remoteProcessGroups: flow.remoteProcessGroups ?? [],
            funnels: flow.funnels ?? [],
            labels: flow.labels ?? [],
            connections: flow.connections ?? []
        };
        const pastedIds = Object.values(pasted)
            .flat()
            .map((entity) => entity.id);
        const reconcileAll = <E extends { id: string; revision: Revision }>(collection: E[], incoming: E[]): E[] =>
            incoming.reduce((reconciled, entity) => reconcileIfCurrentOrNewer(reconciled, entity), collection);
        return {
            ...state,
            saving: false,
            processors: reconcileAll(state.processors, pasted.processors),
            inputPorts: reconcileAll(state.inputPorts, pasted.inputPorts),
            outputPorts: reconcileAll(state.outputPorts, pasted.outputPorts),
            processGroups: reconcileAll(state.processGroups, pasted.processGroups),
            remoteProcessGroups: reconcileAll(state.remoteProcessGroups, pasted.remoteProcessGroups),
            funnels: reconcileAll(state.funnels, pasted.funnels),
            labels: reconcileAll(state.labels, pasted.labels),
            connections: reconcileAll(state.connections, pasted.connections),
            addedCache: [...new Set([...state.addedCache, ...pastedIds])]
        };
    }),

    on(ConnectorCanvasActions.deleteSelectedComponentsSuccess, (state, { ids }) => {
        const requestedIds = new Set(ids.map((deleted) => deleted.id));
        // The server removes a deleted component's outgoing connections, including those leaving a
        // remote process group's ports; incoming connections block the delete.
        const sourceComponentId = (connection: ConnectionEntity): string =>
            connection.sourceGroupId !== state.processGroupId ? connection.sourceGroupId : connection.sourceId;
        const deletedIds = new Set([
            ...requestedIds,
            ...state.connections
                .filter((connection) => requestedIds.has(sourceComponentId(connection)))
                .map((connection) => connection.id)
        ]);
        const notDeleted = <E extends { id: string }>(entity: E): boolean => !deletedIds.has(entity.id);
        return {
            ...state,
            saving: false,
            processors: state.processors.filter(notDeleted),
            processGroups: state.processGroups.filter(notDeleted),
            remoteProcessGroups: state.remoteProcessGroups.filter(notDeleted),
            funnels: state.funnels.filter(notDeleted),
            labels: state.labels.filter(notDeleted),
            inputPorts: state.inputPorts.filter(notDeleted),
            outputPorts: state.outputPorts.filter(notDeleted),
            connections: state.connections.filter(notDeleted),
            // Deletion supersedes an unacknowledged local creation of the same entity.
            addedCache: state.addedCache.filter((id) => !deletedIds.has(id)),
            removedCache: [...new Set([...state.removedCache, ...deletedIds])]
        };
    }),

    on(ConnectorCanvasActions.moveCanvasComponents, (state, { components }) => {
        const movedIds = new Set(components.map((component) => component.id));
        const keep = <E extends { id: string }>(entity: E): boolean => !movedIds.has(entity.id);
        return {
            ...state,
            saving: true,
            processors: state.processors.filter(keep),
            processGroups: state.processGroups.filter(keep),
            remoteProcessGroups: state.remoteProcessGroups.filter(keep),
            funnels: state.funnels.filter(keep),
            labels: state.labels.filter(keep),
            inputPorts: state.inputPorts.filter(keep),
            outputPorts: state.outputPorts.filter(keep),
            connections: state.connections.filter(
                (connection) =>
                    keep(connection) && !movedIds.has(connection.sourceId) && !movedIds.has(connection.destinationId)
            ),
            removedCache: [...new Set([...state.removedCache, ...movedIds])]
        };
    }),

    on(
        ConnectorCanvasActions.updateComponentPositionsBulkComplete,
        ConnectorCanvasActions.moveCanvasComponentsSuccess,
        (state) => ({
            ...state,
            saving: false
        })
    ),

    on(ConnectorCanvasActions.moveCanvasComponentsFailure, (state, { components }) => {
        const movedIds = new Set(components.map((component) => component.id));
        return {
            ...state,
            saving: false,
            removedCache: state.removedCache.filter((id) => !movedIds.has(id))
        };
    }),

    on(
        ConnectorCanvasActions.updateComponentPositionSuccess,
        ConnectorCanvasActions.loadConnectionEndpointSuccess,
        (state, { componentId, componentType, component }) =>
            replaceComponent(state, componentId, componentType, component)
    ),

    on(ConnectorCanvasActions.updateCanvasComponentSuccess, (state, { componentId, componentType, component }) => ({
        ...replaceComponent(state, componentId, componentType, component),
        saving: false
    })),

    on(ConnectorCanvasActions.updateCanvasComponentFailure, (state) => ({ ...state, saving: false })),

    on(
        ConnectorCanvasActions.updateConnectionBendPointsSuccess,
        ConnectorCanvasActions.updateConnectionLabelIndexSuccess,
        ConnectorCanvasActions.updateConnectionDestinationSuccess,
        (state, { connectionId, connection }) => ({
            ...state,
            saving: false,
            connections: replaceIfCurrentOrNewer(state.connections, connectionId, connection)
        })
    ),

    on(ConnectorCanvasActions.loadConnectionSuccess, (state, { id, connection }) => ({
        ...state,
        connections: replaceIfCurrentOrNewer(state.connections, id, connection)
    })),

    on(ConnectorCanvasActions.loadRemoteProcessGroupSuccess, (state, { id, remoteProcessGroup }) => ({
        ...state,
        remoteProcessGroups: replaceIfCurrentOrNewer(state.remoteProcessGroups, id, remoteProcessGroup)
    })),

    on(ConnectorCanvasActions.requestRefreshRemoteProcessGroup, (state, { request }) => ({
        ...endRefreshSession(state),
        refreshRpgDetails: { request, polling: false }
    })),

    on(ConnectorCanvasActions.startRemoteProcessGroupPolling, (state) =>
        state.refreshRpgDetails ? { ...state, refreshRpgDetails: { ...state.refreshRpgDetails, polling: true } } : state
    ),

    on(ConnectorCanvasActions.stopRemoteProcessGroupPolling, (state) => endRefreshSession(state)),

    on(
        ConnectorCanvasActions.updateConnectionBendPointsFailure,
        ConnectorCanvasActions.updateConnectionLabelIndexFailure,
        ConnectorCanvasActions.updateConnectionDestinationFailure,
        (state) => ({ ...state, saving: false })
    ),

    on(ConnectorCanvasActions.resizeLabelSuccess, (state, { labelId, label }) => ({
        ...state,
        saving: false,
        labels: replaceIfCurrentOrNewer(state.labels, labelId, label)
    })),

    on(ConnectorCanvasActions.resizeLabelFailure, (state) => ({ ...state, saving: false })),

    on(ConnectorCanvasActions.createConnectionSuccess, (state, { connection }) => ({
        ...state,
        saving: false,
        connections: reconcileIfCurrentOrNewer(state.connections, connection),
        addedCache: [...new Set([...state.addedCache, connection.id])]
    })),

    on(ConnectorCanvasActions.createConnectionFailure, (state) => ({ ...state, saving: false })),

    on(ConnectorCanvasActions.loadConnectorParameterContextSuccess, (state, { parameterContext }) => ({
        ...state,
        parameterContext
    })),

    on(ConnectorCanvasActions.loadConnectorParameterContextFailure, (state) => ({
        ...state,
        parameterContext: null
    })),

    on(
        ConnectorCanvasActions.startComponentSuccess,
        ConnectorCanvasActions.stopComponentSuccess,
        ConnectorCanvasActions.enableComponentSuccess,
        ConnectorCanvasActions.disableComponentSuccess,
        (state, { componentId, componentType, component }) => {
            const patch = <E extends { id: string; revision: Revision; status?: unknown; component?: unknown }>(
                collection: E[],
                incoming: E
            ): E[] =>
                collection.map((existing) =>
                    existing.id === componentId && hasCurrentOrNewerRevision(existing.revision, incoming.revision)
                        ? ({
                              ...existing,
                              status: incoming.status ?? existing.status,
                              component: incoming.component ?? existing.component,
                              revision: incoming.revision
                          } as E)
                        : existing
                );

            switch (componentType) {
                case ComponentType.Processor:
                    return {
                        ...state,
                        processors: patch(state.processors, component as (typeof state.processors)[number])
                    };
                case ComponentType.InputPort:
                    return {
                        ...state,
                        inputPorts: patch(state.inputPorts, component as (typeof state.inputPorts)[number])
                    };
                case ComponentType.OutputPort:
                    return {
                        ...state,
                        outputPorts: patch(state.outputPorts, component as (typeof state.outputPorts)[number])
                    };
                case ComponentType.RemoteProcessGroup:
                    return {
                        ...state,
                        remoteProcessGroups: patch(
                            state.remoteProcessGroups,
                            component as (typeof state.remoteProcessGroups)[number]
                        )
                    };
                default:
                    return state;
            }
        }
    ),

    on(ConnectorCanvasActions.loadChildProcessGroupSuccess, (state, { processGroupId, processGroup }) => ({
        ...state,
        processGroups: replaceIfCurrentOrNewer(state.processGroups, processGroupId, processGroup)
    })),

    on(ConnectorCanvasActions.runOnceComponentSuccess, (state, { componentId, componentType, component }) => {
        const patch = <E extends { id: string; revision: Revision; status?: unknown }>(collection: E[]): E[] =>
            collection.map((existing) =>
                existing.id === componentId && hasCurrentOrNewerRevision(existing.revision, component.revision)
                    ? ({
                          ...existing,
                          status: component.status ?? existing.status,
                          revision: component.revision
                      } as E)
                    : existing
            );

        switch (componentType) {
            case ComponentType.Processor:
                return { ...state, processors: patch(state.processors) };
            case ComponentType.InputPort:
                return { ...state, inputPorts: patch(state.inputPorts) };
            case ComponentType.OutputPort:
                return { ...state, outputPorts: patch(state.outputPorts) };
            default:
                return state;
        }
    }),

    on(ConnectorCanvasActions.terminateComponentThreadsSuccess, (state, { componentId, component }) => ({
        ...state,
        processors: state.processors.map((existing) =>
            existing.id === componentId && hasCurrentOrNewerRevision(existing.revision, component.revision)
                ? {
                      ...existing,
                      status: component.status ?? existing.status,
                      revision: component.revision
                  }
                : existing
        )
    })),

    // The server returns the bulletins remaining after the clear, which replace those held for the component.
    on(ConnectorCanvasActions.clearBulletinsForComponentSuccess, (state, { response }) => {
        const { componentId, bulletins } = response;
        switch (response.componentType) {
            case ComponentType.Processor:
                return { ...state, processors: replaceBulletins(state.processors, componentId, bulletins) };
            case ComponentType.InputPort:
                return { ...state, inputPorts: replaceBulletins(state.inputPorts, componentId, bulletins) };
            case ComponentType.OutputPort:
                return { ...state, outputPorts: replaceBulletins(state.outputPorts, componentId, bulletins) };
            case ComponentType.ProcessGroup:
                return { ...state, processGroups: replaceBulletins(state.processGroups, componentId, bulletins) };
            case ComponentType.RemoteProcessGroup:
                return {
                    ...state,
                    remoteProcessGroups: replaceBulletins(state.remoteProcessGroups, componentId, bulletins)
                };
            default:
                return state;
        }
    })
);
