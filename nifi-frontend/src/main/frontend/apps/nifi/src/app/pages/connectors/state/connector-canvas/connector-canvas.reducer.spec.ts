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

import { connectorCanvasReducer } from './connector-canvas.reducer';
import { ConnectorCanvasState, initialConnectorCanvasState } from './index';
import * as ConnectorCanvasActions from './connector-canvas.actions';
import { ErrorContextKey } from '../../../../state/error';
import { createParameterContextFixture } from '../../testing/parameter-context-fixture';
import { BulletinEntity, ComponentType } from '@nifi/shared';
import {
    makeConnection,
    makeFunnel,
    makeLabel,
    makePort,
    makeProcessGroup,
    makeProcessor,
    makeRemoteProcessGroup
} from '../../testing/connector-canvas-entity-fixtures';

describe('connectorCanvasReducer', () => {
    function createPopulatedState(overrides: Partial<ConnectorCanvasState> = {}): ConnectorCanvasState {
        return {
            ...initialConnectorCanvasState,
            connectorId: 'connector-1',
            processGroupId: 'pg-current',
            parentProcessGroupId: 'pg-parent',
            breadcrumb: {
                id: 'pg-current',
                permissions: { canRead: true, canWrite: false },
                breadcrumb: { id: 'pg-current', name: 'Current PG' },
                versionedFlowState: ''
            },
            labels: [makeLabel('label-1')],
            funnels: [makeFunnel('funnel-1')],
            inputPorts: [makePort('input-1')],
            outputPorts: [makePort('output-1', { portType: 'OUTPUT_PORT' })],
            remoteProcessGroups: [makeRemoteProcessGroup('rpg-1')],
            processGroups: [makeProcessGroup('pg-child-1')],
            processors: [makeProcessor('proc-1'), makeProcessor('proc-2')],
            connections: [makeConnection('conn-1')],
            registryClients: [],
            skipTransform: false,
            hasLoadedFlow: true,
            loadingStatus: 'success',
            error: null,
            ...overrides
        };
    }

    beforeEach(() => {
        vi.clearAllMocks();
    });

    describe('loadConnectorFlow', () => {
        it('should clear component data when navigating to a different process group', () => {
            const previousState = createPopulatedState({
                processGroupId: 'pg-current',
                addedCache: ['proc-added'],
                removedCache: ['proc-removed'],
                pendingAuthoritativeSnapshot: true
            });

            const result = connectorCanvasReducer(
                previousState,
                ConnectorCanvasActions.loadConnectorFlow({ connectorId: 'connector-1', processGroupId: 'pg-different' })
            );

            expect(result.processGroupId).toBe('pg-different');
            expect(result.loadingStatus).toBe('loading');
            expect(result.hasLoadedFlow).toBe(false);
            expect(result.error).toBeNull();
            expect(result.labels).toEqual([]);
            expect(result.funnels).toEqual([]);
            expect(result.inputPorts).toEqual([]);
            expect(result.outputPorts).toEqual([]);
            expect(result.remoteProcessGroups).toEqual([]);
            expect(result.processGroups).toEqual([]);
            expect(result.processors).toEqual([]);
            expect(result.connections).toEqual([]);
            expect(result.addedCache).toEqual([]);
            expect(result.removedCache).toEqual([]);
            expect(result.pendingAuthoritativeSnapshot).toBe(false);
        });

        it('should preserve component data when refreshing the same process group', () => {
            const previousState = createPopulatedState({
                processGroupId: 'pg-current',
                pendingAuthoritativeSnapshot: true
            });

            const result = connectorCanvasReducer(
                previousState,
                ConnectorCanvasActions.loadConnectorFlow({ connectorId: 'connector-1', processGroupId: 'pg-current' })
            );

            expect(result.processGroupId).toBe('pg-current');
            expect(result.loadingStatus).toBe('loading');
            expect(result.error).toBeNull();
            expect(result.processors).toEqual(previousState.processors);
            expect(result.connections).toEqual(previousState.connections);
            expect(result.labels).toEqual(previousState.labels);
            expect(result.funnels).toEqual(previousState.funnels);
            expect(result.inputPorts).toEqual(previousState.inputPorts);
            expect(result.outputPorts).toEqual(previousState.outputPorts);
            expect(result.remoteProcessGroups).toEqual(previousState.remoteProcessGroups);
            expect(result.processGroups).toEqual(previousState.processGroups);
            expect(result.pendingAuthoritativeSnapshot).toBe(true);
        });

        it('should clear component data when navigating to a different connector with the same process group id', () => {
            const previousState = createPopulatedState({
                connectorId: 'connector-1',
                processGroupId: 'pg-current',
                addedCache: ['proc-added'],
                removedCache: ['proc-removed'],
                pendingAuthoritativeSnapshot: true
            });

            const result = connectorCanvasReducer(
                previousState,
                ConnectorCanvasActions.loadConnectorFlow({ connectorId: 'connector-2', processGroupId: 'pg-current' })
            );

            expect(result.connectorId).toBe('connector-2');
            expect(result.processGroupId).toBe('pg-current');
            expect(result.labels).toEqual([]);
            expect(result.funnels).toEqual([]);
            expect(result.inputPorts).toEqual([]);
            expect(result.outputPorts).toEqual([]);
            expect(result.remoteProcessGroups).toEqual([]);
            expect(result.processGroups).toEqual([]);
            expect(result.processors).toEqual([]);
            expect(result.connections).toEqual([]);
            expect(result.parameterContext).toBeNull();
            expect(result.addedCache).toEqual([]);
            expect(result.removedCache).toEqual([]);
            expect(result.pendingAuthoritativeSnapshot).toBe(false);
        });
    });

    describe('loadConnectorFlowSuccess', () => {
        it('stores the current process-group revision for operation controls', () => {
            const result = connectorCanvasReducer(
                initialConnectorCanvasState,
                ConnectorCanvasActions.loadConnectorFlowSuccess({
                    connectorId: 'connector-1',
                    processGroupId: 'pg-1',
                    processGroupRevision: { version: 7, clientId: 'client-1' },
                    parentProcessGroupId: null,
                    breadcrumb: null,
                    permissions: null,
                    currentProcessGroupDrainSummary: null,
                    resolvedExecutionEngine: null,
                    labels: [],
                    funnels: [],
                    inputPorts: [],
                    outputPorts: [],
                    remoteProcessGroups: [],
                    processGroups: [],
                    processors: [],
                    connections: [],
                    reconciliationSnapshot: { addedCache: [], removedCache: [] },
                    connectedStateChanged: false
                })
            );

            expect(result.processGroupRevision).toEqual({ version: 7, clientId: 'client-1' });
        });

        it('should populate state with flow data', () => {
            const processors = [makeProcessor('proc-new')];
            const connections = [makeConnection('conn-new')];
            const labels = [makeLabel('label-new')];

            const result = connectorCanvasReducer(
                initialConnectorCanvasState,
                ConnectorCanvasActions.loadConnectorFlowSuccess({
                    connectorId: 'connector-1',
                    processGroupId: 'pg-1',
                    processGroupRevision: null,
                    parentProcessGroupId: 'pg-parent',
                    breadcrumb: null,
                    permissions: null,
                    currentProcessGroupDrainSummary: null,
                    resolvedExecutionEngine: null,
                    labels,
                    funnels: [],
                    inputPorts: [],
                    outputPorts: [],
                    remoteProcessGroups: [],
                    processGroups: [],
                    processors,
                    connections,
                    reconciliationSnapshot: { addedCache: [], removedCache: [] },
                    connectedStateChanged: false
                })
            );

            expect(result.loadingStatus).toBe('success');
            expect(result.connectorId).toBe('connector-1');
            expect(result.processGroupId).toBe('pg-1');
            expect(result.parentProcessGroupId).toBe('pg-parent');
            expect(result.processors).toEqual(processors);
            expect(result.connections).toEqual(connections);
            expect(result.labels).toEqual(labels);
            expect(result.error).toBeNull();
        });

        it('should preserve a newer local component when an older poll response arrives', () => {
            const current = makeProcessor('proc-1', { revision: { version: 2 } });
            const stale = makeProcessor('proc-1', { revision: { version: 1 } });

            const result = connectorCanvasReducer(
                createPopulatedState({ processors: [current], saving: true }),
                ConnectorCanvasActions.loadConnectorFlowSuccess({
                    connectorId: 'connector-1',
                    processGroupId: 'pg-current',
                    processGroupRevision: null,
                    parentProcessGroupId: 'pg-parent',
                    breadcrumb: null,
                    permissions: null,
                    currentProcessGroupDrainSummary: null,
                    resolvedExecutionEngine: null,
                    labels: [],
                    funnels: [],
                    inputPorts: [],
                    outputPorts: [],
                    remoteProcessGroups: [],
                    processGroups: [],
                    processors: [stale],
                    connections: [],
                    reconciliationSnapshot: { addedCache: [], removedCache: [] },
                    connectedStateChanged: false
                })
            );

            expect(result.processors).toEqual([current]);
            expect(result.saving).toBe(true);
        });

        it('should retain a locally created connection until a snapshot confirms it', () => {
            const connection = makeConnection('conn-created', { revision: { version: 0 } });
            const state = createPopulatedState({
                connections: [connection],
                addedCache: [connection.id]
            });

            const staleAction = ConnectorCanvasActions.loadConnectorFlowSuccess({
                connectorId: 'connector-1',
                processGroupId: 'pg-current',
                processGroupRevision: null,
                parentProcessGroupId: 'pg-parent',
                breadcrumb: null,
                permissions: null,
                currentProcessGroupDrainSummary: null,
                resolvedExecutionEngine: null,
                labels: [],
                funnels: [],
                inputPorts: [],
                outputPorts: [],
                remoteProcessGroups: [],
                processGroups: [],
                processors: [],
                connections: [],
                reconciliationSnapshot: { addedCache: [connection.id], removedCache: [] },
                connectedStateChanged: false
            });
            const afterFirstStaleLoad = connectorCanvasReducer(state, staleAction);
            const afterSecondStaleLoad = connectorCanvasReducer(afterFirstStaleLoad, staleAction);

            expect(afterSecondStaleLoad.connections).toEqual([connection]);
            expect(afterSecondStaleLoad.addedCache).toEqual([connection.id]);

            const confirmed = connectorCanvasReducer(
                afterSecondStaleLoad,
                ConnectorCanvasActions.loadConnectorFlowSuccess({
                    ...staleAction,
                    connections: [makeConnection('conn-created', { revision: { version: 1 } })]
                })
            );

            expect(confirmed.addedCache).toEqual([]);
        });

        it('should retain a removed component tombstone until a snapshot confirms its absence', () => {
            const state = createPopulatedState({
                processors: [],
                removedCache: ['proc-removed']
            });
            const staleProcessor = makeProcessor('proc-removed');
            const staleAction = ConnectorCanvasActions.loadConnectorFlowSuccess({
                connectorId: 'connector-1',
                processGroupId: 'pg-current',
                processGroupRevision: null,
                parentProcessGroupId: 'pg-parent',
                breadcrumb: null,
                permissions: null,
                currentProcessGroupDrainSummary: null,
                resolvedExecutionEngine: null,
                labels: [],
                funnels: [],
                inputPorts: [],
                outputPorts: [],
                remoteProcessGroups: [],
                processGroups: [],
                processors: [staleProcessor],
                connections: [],
                reconciliationSnapshot: { addedCache: [], removedCache: ['proc-removed'] },
                connectedStateChanged: false
            });

            const afterFirstStaleLoad = connectorCanvasReducer(state, staleAction);
            const afterSecondStaleLoad = connectorCanvasReducer(afterFirstStaleLoad, staleAction);

            expect(afterSecondStaleLoad.processors).toEqual([]);
            expect(afterSecondStaleLoad.removedCache).toEqual(['proc-removed']);

            const confirmed = connectorCanvasReducer(
                afterSecondStaleLoad,
                ConnectorCanvasActions.loadConnectorFlowSuccess({
                    ...staleAction,
                    processors: []
                })
            );

            expect(confirmed.removedCache).toEqual([]);
        });

        it('should suppress stale connections attached to a removed component', () => {
            const connection = makeConnection('conn-attached', {
                sourceId: 'proc-removed',
                destinationId: 'proc-other'
            });

            const result = connectorCanvasReducer(
                createPopulatedState({
                    processors: [makeProcessor('proc-other')],
                    connections: [],
                    removedCache: ['proc-removed']
                }),
                ConnectorCanvasActions.loadConnectorFlowSuccess({
                    connectorId: 'connector-1',
                    processGroupId: 'pg-current',
                    processGroupRevision: null,
                    parentProcessGroupId: 'pg-parent',
                    breadcrumb: null,
                    permissions: null,
                    currentProcessGroupDrainSummary: null,
                    resolvedExecutionEngine: null,
                    labels: [],
                    funnels: [],
                    inputPorts: [],
                    outputPorts: [],
                    remoteProcessGroups: [],
                    processGroups: [],
                    processors: [makeProcessor('proc-other')],
                    connections: [connection],
                    reconciliationSnapshot: { addedCache: [], removedCache: ['proc-removed'] },
                    connectedStateChanged: false
                })
            );

            expect(result.connections).toEqual([]);
            expect(result.removedCache).toContain('proc-removed');
        });

        it('should accept a lower-revision entity from an authoritative snapshot', () => {
            const current = makeProcessor('proc-1', { revision: { version: 2 } });
            const authoritative = makeProcessor('proc-1', { revision: { version: 1 } });

            const result = connectorCanvasReducer(
                createPopulatedState({ processors: [current] }),
                ConnectorCanvasActions.loadConnectorFlowSuccess({
                    connectorId: 'connector-1',
                    processGroupId: 'pg-current',
                    processGroupRevision: null,
                    parentProcessGroupId: 'pg-parent',
                    breadcrumb: null,
                    permissions: null,
                    currentProcessGroupDrainSummary: null,
                    resolvedExecutionEngine: null,
                    labels: [],
                    funnels: [],
                    inputPorts: [],
                    outputPorts: [],
                    remoteProcessGroups: [],
                    processGroups: [],
                    processors: [authoritative],
                    connections: [],
                    reconciliationSnapshot: { addedCache: [], removedCache: [] },
                    connectedStateChanged: true
                })
            );

            expect(result.processors).toEqual([authoritative]);
        });

        it('should ignore both caches and use the authoritative component and connection sets', () => {
            const source = makeProcessor('proc-restored');
            const destination = makeProcessor('proc-destination');
            const connection = makeConnection('conn-restored', {
                sourceId: source.id,
                destinationId: destination.id
            });

            const result = connectorCanvasReducer(
                createPopulatedState({
                    processors: [makeProcessor('proc-local')],
                    connections: [],
                    addedCache: ['proc-local'],
                    removedCache: [source.id],
                    pendingAuthoritativeSnapshot: true
                }),
                ConnectorCanvasActions.loadConnectorFlowSuccess({
                    connectorId: 'connector-1',
                    processGroupId: 'pg-current',
                    processGroupRevision: null,
                    parentProcessGroupId: 'pg-parent',
                    breadcrumb: null,
                    permissions: null,
                    currentProcessGroupDrainSummary: null,
                    resolvedExecutionEngine: null,
                    labels: [],
                    funnels: [],
                    inputPorts: [],
                    outputPorts: [],
                    remoteProcessGroups: [],
                    processGroups: [],
                    processors: [source, destination],
                    connections: [connection],
                    reconciliationSnapshot: {
                        addedCache: ['proc-local'],
                        removedCache: [source.id]
                    },
                    connectedStateChanged: true
                })
            );

            expect(result.processors).toEqual([source, destination]);
            expect(result.connections).toEqual([connection]);
            expect(result.addedCache).toEqual([]);
            expect(result.removedCache).toEqual([]);
            expect(result.pendingAuthoritativeSnapshot).toBe(false);
        });

        it('should preserve optimistic mutations completed while an authoritative request is in flight', () => {
            const local = makeProcessor('proc-local');
            const removed = makeProcessor('proc-removed');
            const destination = makeProcessor('proc-destination');
            const connection = makeConnection('conn-removed', {
                sourceId: removed.id,
                destinationId: destination.id
            });

            const result = connectorCanvasReducer(
                createPopulatedState({
                    processors: [local, destination],
                    addedCache: [local.id],
                    removedCache: [removed.id]
                }),
                ConnectorCanvasActions.loadConnectorFlowSuccess({
                    connectorId: 'connector-1',
                    processGroupId: 'pg-current',
                    processGroupRevision: null,
                    parentProcessGroupId: 'pg-parent',
                    breadcrumb: null,
                    permissions: null,
                    currentProcessGroupDrainSummary: null,
                    resolvedExecutionEngine: null,
                    labels: [],
                    funnels: [],
                    inputPorts: [],
                    outputPorts: [],
                    remoteProcessGroups: [],
                    processGroups: [],
                    processors: [removed, destination],
                    connections: [connection],
                    reconciliationSnapshot: { addedCache: [], removedCache: [] },
                    connectedStateChanged: true
                })
            );

            expect(result.processors).toEqual([destination, local]);
            expect(result.connections).toEqual([]);
            expect(result.addedCache).toEqual([local.id]);
            expect(result.removedCache).toEqual([removed.id]);
        });
    });

    it('should retain the authoritative requirement as soon as the cluster signal is consumed', () => {
        const result = connectorCanvasReducer(
            createPopulatedState({ pendingAuthoritativeSnapshot: false }),
            ConnectorCanvasActions.markAuthoritativeSnapshotPending()
        );

        expect(result.pendingAuthoritativeSnapshot).toBe(true);
    });

    describe('loadConnectorFlowFailure', () => {
        it('should show a fatal error when the initial load fails', () => {
            const previousState = createPopulatedState({ hasLoadedFlow: false, loadingStatus: 'loading' });

            const result = connectorCanvasReducer(
                previousState,
                ConnectorCanvasActions.loadConnectorFlowFailure({
                    errorContext: {
                        context: ErrorContextKey.CONNECTORS,
                        errors: ['Connection refused']
                    },
                    isRefresh: false,
                    connectedStateChanged: false
                })
            );

            expect(result.loadingStatus).toBe('error');
            expect(result.error).toBe('Connection refused');
            expect(result.connectorId).toBe(previousState.connectorId);
            expect(result.processGroupId).toBe(previousState.processGroupId);
            expect(result.processors).toEqual(previousState.processors);
            expect(result.connections).toEqual(previousState.connections);
        });

        it('should preserve a loaded canvas when a refresh fails', () => {
            const previousState = createPopulatedState({ loadingStatus: 'loading' });

            const result = connectorCanvasReducer(
                previousState,
                ConnectorCanvasActions.loadConnectorFlowFailure({
                    errorContext: {
                        context: ErrorContextKey.CONNECTORS,
                        errors: ['Service unavailable']
                    },
                    isRefresh: true,
                    connectedStateChanged: false
                })
            );

            expect(result.loadingStatus).toBe('refresh-error');
            expect(result.hasLoadedFlow).toBe(true);
            expect(result.processors).toEqual(previousState.processors);
        });

        it('should retain an authoritative snapshot requirement after a refresh fails', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({ loadingStatus: 'loading' }),
                ConnectorCanvasActions.loadConnectorFlowFailure({
                    errorContext: {
                        context: ErrorContextKey.CONNECTORS,
                        errors: ['Service unavailable']
                    },
                    isRefresh: true,
                    connectedStateChanged: true
                })
            );

            expect(result.pendingAuthoritativeSnapshot).toBe(true);
        });

        it('should preserve an existing authoritative requirement after a later ordinary failure', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({ loadingStatus: 'loading', pendingAuthoritativeSnapshot: true }),
                ConnectorCanvasActions.loadConnectorFlowFailure({
                    errorContext: {
                        context: ErrorContextKey.CONNECTORS,
                        errors: ['Service unavailable']
                    },
                    isRefresh: true,
                    connectedStateChanged: false
                })
            );

            expect(result.pendingAuthoritativeSnapshot).toBe(true);
        });
    });

    describe('createConnection', () => {
        it('adds a created connection and clears saving', () => {
            const connection = makeConnection('conn-new', { revision: { version: 0, clientId: 'local-client' } });

            const saving = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.submitCreateConnection({
                    processGroupId: 'pg-current',
                    request: { payload: connection.component as never }
                })
            );
            const result = connectorCanvasReducer(
                saving,
                ConnectorCanvasActions.createConnectionSuccess({ connection })
            );

            expect(saving.saving).toBe(true);
            expect(result.saving).toBe(false);
            expect(result.connections).toContainEqual(connection);
        });

        it('does not replace a newer connection with a stale create response', () => {
            const current = makeConnection('conn-1', { revision: { version: 2 }, zIndex: 7 });
            const stale = makeConnection('conn-1', { revision: { version: 1 }, zIndex: 3 });

            const result = connectorCanvasReducer(
                createPopulatedState({ connections: [current], saving: true }),
                ConnectorCanvasActions.createConnectionSuccess({ connection: stale })
            );

            expect(result.saving).toBe(false);
            expect(result.connections).toEqual([current]);
        });

        it('marks a dialog reconnect save as saving', () => {
            const result = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.saveEditedConnection({
                    request: {
                        id: 'conn-1',
                        type: ComponentType.Connection,
                        uri: '/connections/conn-1',
                        payload: { revision: { version: 1 }, component: { id: 'conn-1' } },
                        errorStrategy: 'banner'
                    }
                })
            );

            expect(result.saving).toBe(true);
        });

        it('clears saving when creation fails', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({ saving: true }),
                ConnectorCanvasActions.createConnectionFailure({ error: 'failed' })
            );

            expect(result.saving).toBe(false);
        });
    });

    describe('Remote Process Group refresh', () => {
        const request = {
            connectorId: 'connector-1',
            processGroupId: 'pg-current',
            id: 'rpg-1',
            refreshTimestamp: '2026-01-01T00:00:00.000Z'
        };

        it('starts a session that is not yet polling', () => {
            const result = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.requestRefreshRemoteProcessGroup({ request })
            );

            expect(result.refreshRpgDetails).toEqual({ request, polling: false });
        });

        it('marks an active session as polling', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({ refreshRpgDetails: { request, polling: false } }),
                ConnectorCanvasActions.startRemoteProcessGroupPolling()
            );

            expect(result.refreshRpgDetails).toEqual({ request, polling: true });
        });

        it('ignores a polling start without a session', () => {
            const state = createPopulatedState();

            expect(connectorCanvasReducer(state, ConnectorCanvasActions.startRemoteProcessGroupPolling())).toBe(state);
        });

        it('clears the session when polling stops', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({ refreshRpgDetails: { request, polling: true } }),
                ConnectorCanvasActions.stopRemoteProcessGroupPolling()
            );

            expect(result.refreshRpgDetails).toBeNull();
        });

        function withFlowRefreshed(id: string, flowRefreshed: string) {
            const remoteProcessGroup = makeRemoteProcessGroup(id);
            return { ...remoteProcessGroup, component: { ...remoteProcessGroup.component!, flowRefreshed } };
        }

        it('restores the original timestamp of a remote left refreshing when polling stops', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({
                    refreshRpgDetails: { request, polling: true },
                    remoteProcessGroups: [withFlowRefreshed('rpg-1', 'Refreshing...')]
                }),
                ConnectorCanvasActions.stopRemoteProcessGroupPolling()
            );

            expect(result.remoteProcessGroups[0].component?.flowRefreshed).toBe(request.refreshTimestamp);
        });

        it('keeps the timestamp of a remote that finished refreshing when polling stops', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({
                    refreshRpgDetails: { request, polling: true },
                    remoteProcessGroups: [withFlowRefreshed('rpg-1', '2026-01-02T00:00:00.000Z')]
                }),
                ConnectorCanvasActions.stopRemoteProcessGroupPolling()
            );

            expect(result.remoteProcessGroups[0].component?.flowRefreshed).toBe('2026-01-02T00:00:00.000Z');
        });

        it('restores the remote of a replaced session when another refresh starts', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({
                    refreshRpgDetails: { request, polling: true },
                    remoteProcessGroups: [
                        withFlowRefreshed('rpg-1', 'Refreshing...'),
                        withFlowRefreshed('rpg-2', '2026-01-03T00:00:00.000Z')
                    ]
                }),
                ConnectorCanvasActions.requestRefreshRemoteProcessGroup({
                    request: { ...request, id: 'rpg-2', refreshTimestamp: '2026-01-03T00:00:00.000Z' }
                })
            );

            expect(result.remoteProcessGroups[0].component?.flowRefreshed).toBe(request.refreshTimestamp);
            expect(result.refreshRpgDetails?.request.id).toBe('rpg-2');
        });

        it.each([
            ['process group', { connectorId: 'connector-1', processGroupId: 'pg-other' }],
            ['connector', { connectorId: 'connector-2', processGroupId: 'pg-current' }]
        ])('clears the session when the flow loads for another %s', (_label, target) => {
            const result = connectorCanvasReducer(
                createPopulatedState({ refreshRpgDetails: { request, polling: true } }),
                ConnectorCanvasActions.loadConnectorFlow(target)
            );

            expect(result.refreshRpgDetails).toBeNull();
        });

        it('keeps the session when the same flow reloads', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({ refreshRpgDetails: { request, polling: true } }),
                ConnectorCanvasActions.loadConnectorFlow({ connectorId: 'connector-1', processGroupId: 'pg-current' })
            );

            expect(result.refreshRpgDetails).toEqual({ request, polling: true });
        });

        it('replaces a Remote Process Group with a current or newer revision', () => {
            const refreshed = makeRemoteProcessGroup('rpg-1', { revision: { version: 2 } });

            const result = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.loadRemoteProcessGroupSuccess({ id: 'rpg-1', remoteProcessGroup: refreshed })
            );

            expect(result.remoteProcessGroups).toEqual([refreshed]);
        });

        it('keeps a Remote Process Group when the response revision is older', () => {
            const current = makeRemoteProcessGroup('rpg-1', { revision: { version: 3 } });

            const result = connectorCanvasReducer(
                createPopulatedState({ remoteProcessGroups: [current] }),
                ConnectorCanvasActions.loadRemoteProcessGroupSuccess({
                    id: 'rpg-1',
                    remoteProcessGroup: makeRemoteProcessGroup('rpg-1', { revision: { version: 2 } })
                })
            );

            expect(result.remoteProcessGroups).toEqual([current]);
        });

        it('does not insert a Remote Process Group that is not on the canvas', () => {
            const result = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.loadRemoteProcessGroupSuccess({
                    id: 'rpg-other',
                    remoteProcessGroup: makeRemoteProcessGroup('rpg-other')
                })
            );

            expect(result.remoteProcessGroups.map((rpg) => rpg.id)).toEqual(['rpg-1']);
        });

        it('replaces a reloaded connection with a current or newer revision', () => {
            const reloaded = makeConnection('conn-1', { revision: { version: 2 } });

            const result = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.loadConnectionSuccess({ id: 'conn-1', connection: reloaded })
            );

            expect(result.connections).toEqual([reloaded]);
        });

        it('keeps a connection when the reloaded revision is older', () => {
            const current = makeConnection('conn-1', { revision: { version: 3 } });

            const result = connectorCanvasReducer(
                createPopulatedState({ connections: [current] }),
                ConnectorCanvasActions.loadConnectionSuccess({
                    id: 'conn-1',
                    connection: makeConnection('conn-1', { revision: { version: 2 } })
                })
            );

            expect(result.connections).toEqual([current]);
        });
    });

    describe('resetConnectorCanvasState', () => {
        it('should reset to initial state', () => {
            const previousState = createPopulatedState();

            const result = connectorCanvasReducer(previousState, ConnectorCanvasActions.resetConnectorCanvasState());

            expect(result).toEqual(initialConnectorCanvasState);
        });
    });

    describe('navigateWithoutTransform', () => {
        it('should set skipTransform to true', () => {
            const previousState = createPopulatedState({ skipTransform: false });

            const result = connectorCanvasReducer(
                previousState,
                ConnectorCanvasActions.navigateWithoutTransform({
                    url: ['/connectors', 'conn-1', 'canvas', 'pg-1', 'Processor', 'proc-1']
                })
            );

            expect(result.skipTransform).toBe(true);
        });
    });

    describe('setSkipTransform', () => {
        it('should set skipTransform to the provided value', () => {
            const previousState = createPopulatedState({ skipTransform: true });

            const result = connectorCanvasReducer(
                previousState,
                ConnectorCanvasActions.setSkipTransform({ skipTransform: false })
            );

            expect(result.skipTransform).toBe(false);
        });

        it('should set skipTransform to true', () => {
            const previousState = createPopulatedState({ skipTransform: false });

            const result = connectorCanvasReducer(
                previousState,
                ConnectorCanvasActions.setSkipTransform({ skipTransform: true })
            );

            expect(result.skipTransform).toBe(true);
        });
    });

    describe('parameter context', () => {
        const sampleParameterContext = createParameterContextFixture();

        it('should clear parameter context when navigating to a different process group', () => {
            const previousState = createPopulatedState({
                processGroupId: 'pg-current',
                parameterContext: sampleParameterContext
            });

            const result = connectorCanvasReducer(
                previousState,
                ConnectorCanvasActions.loadConnectorFlow({ connectorId: 'connector-1', processGroupId: 'pg-other' })
            );

            expect(result.parameterContext).toBeNull();
        });

        it('should preserve parameter context when refreshing the same process group', () => {
            const previousState = createPopulatedState({
                processGroupId: 'pg-current',
                parameterContext: sampleParameterContext
            });

            const result = connectorCanvasReducer(
                previousState,
                ConnectorCanvasActions.loadConnectorFlow({ connectorId: 'connector-1', processGroupId: 'pg-current' })
            );

            expect(result.parameterContext).toBe(sampleParameterContext);
        });

        it('should store the parameter context on load success', () => {
            const result = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.loadConnectorParameterContextSuccess({
                    parameterContext: sampleParameterContext
                })
            );

            expect(result.parameterContext).toBe(sampleParameterContext);
        });

        it('should store a null parameter context on load success', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({ parameterContext: sampleParameterContext }),
                ConnectorCanvasActions.loadConnectorParameterContextSuccess({ parameterContext: null })
            );

            expect(result.parameterContext).toBeNull();
        });

        it('should reset parameter context on load failure', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({ parameterContext: sampleParameterContext }),
                ConnectorCanvasActions.loadConnectorParameterContextFailure({
                    errorContext: { context: ErrorContextKey.CONNECTORS, errors: ['boom'] }
                })
            );

            expect(result.parameterContext).toBeNull();
        });
    });

    describe('canvas mutations', () => {
        it('tracks saving through bulk completion', () => {
            const saving = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.updateComponentPositionsBulk({
                    processGroupId: 'pg-current',
                    updates: [],
                    delta: { x: 1, y: 2 }
                })
            );
            const complete = connectorCanvasReducer(
                saving,
                ConnectorCanvasActions.updateComponentPositionsBulkComplete({ successes: [], failures: [] })
            );

            expect(saving.saving).toBe(true);
            expect(complete.saving).toBe(false);
        });

        it('accepts current responses and ignores stale position responses', () => {
            const current = makeProcessor('proc-1', { revision: { version: 5 } });
            const newer = makeProcessor('proc-1', { revision: { version: 6 }, position: { x: 40, y: 50 } });
            const stale = makeProcessor('proc-1', { revision: { version: 4 }, position: { x: 1, y: 2 } });
            const state = createPopulatedState({ processors: [current] });

            const updated = connectorCanvasReducer(
                state,
                ConnectorCanvasActions.updateComponentPositionSuccess({
                    componentId: 'proc-1',
                    componentType: ComponentType.Processor,
                    component: newer
                })
            );
            const unchanged = connectorCanvasReducer(
                updated,
                ConnectorCanvasActions.updateComponentPositionSuccess({
                    componentId: 'proc-1',
                    componentType: ComponentType.Processor,
                    component: stale
                })
            );

            expect(updated.processors[0]).toEqual(newer);
            expect(unchanged.processors[0]).toEqual(newer);
        });

        it('applies a reloaded connection endpoint at the current revision and ignores a stale one', () => {
            const current = makeProcessor('proc-1', { revision: { version: 5 } });
            const reloaded = makeProcessor('proc-1', { revision: { version: 5 }, physicalState: 'DISABLED' });
            const stale = makeProcessor('proc-1', { revision: { version: 4 } });
            const state = createPopulatedState({ processors: [current] });

            const updated = connectorCanvasReducer(
                state,
                ConnectorCanvasActions.loadConnectionEndpointSuccess({
                    componentId: 'proc-1',
                    componentType: ComponentType.Processor,
                    component: reloaded
                })
            );
            const unchanged = connectorCanvasReducer(
                updated,
                ConnectorCanvasActions.loadConnectionEndpointSuccess({
                    componentId: 'proc-1',
                    componentType: ComponentType.Processor,
                    component: stale
                })
            );

            expect(updated.processors[0]).toEqual(reloaded);
            expect(unchanged.processors[0]).toEqual(reloaded);
        });

        it('optimistically removes moved components and clears saving on failure', () => {
            const action = ConnectorCanvasActions.moveCanvasComponents({
                processGroupId: 'pg-current',
                targetGroupId: 'pg-child-1',
                components: [
                    {
                        id: 'proc-1',
                        type: ComponentType.Processor,
                        revision: { version: 3, clientId: 'local' }
                    }
                ]
            });

            const moved = connectorCanvasReducer(createPopulatedState(), action);
            const failed = connectorCanvasReducer(
                moved,
                ConnectorCanvasActions.moveCanvasComponentsFailure({
                    components: action.components,
                    error: 'conflict'
                })
            );

            expect(moved.processors.some((processor) => processor.id === 'proc-1')).toBe(false);
            expect(moved.saving).toBe(true);
            expect(failed.saving).toBe(false);
        });

        it('keeps a moved component absent across stale loads until the server confirms the move', () => {
            const component = {
                id: 'proc-1',
                type: ComponentType.Processor,
                revision: { version: 3, clientId: 'local' }
            };
            let state = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.moveCanvasComponents({
                    processGroupId: 'pg-current',
                    targetGroupId: 'pg-child-1',
                    components: [component]
                })
            );
            const staleLoad = ConnectorCanvasActions.loadConnectorFlowSuccess({
                connectorId: 'connector-1',
                processGroupId: 'pg-current',
                processGroupRevision: null,
                parentProcessGroupId: 'pg-parent',
                breadcrumb: null,
                permissions: null,
                currentProcessGroupDrainSummary: null,
                resolvedExecutionEngine: null,
                labels: [],
                funnels: [],
                inputPorts: [],
                outputPorts: [],
                remoteProcessGroups: [],
                processGroups: [],
                processors: [makeProcessor('proc-1')],
                connections: [],
                reconciliationSnapshot: { addedCache: [], removedCache: ['proc-1'] },
                connectedStateChanged: false
            });

            state = connectorCanvasReducer(state, staleLoad);
            state = connectorCanvasReducer(state, staleLoad);
            state = connectorCanvasReducer(
                state,
                ConnectorCanvasActions.moveCanvasComponentsSuccess({
                    targetGroupId: 'pg-child-1',
                    components: [component]
                })
            );

            expect(state.processors.some((processor) => processor.id === 'proc-1')).toBe(false);
            expect(state.removedCache).toContain('proc-1');

            state = connectorCanvasReducer(
                state,
                ConnectorCanvasActions.loadConnectorFlowSuccess({
                    ...staleLoad,
                    processors: []
                })
            );
            expect(state.removedCache).not.toContain('proc-1');
        });

        it('restores a moved component after failure releases its tombstone', () => {
            const component = {
                id: 'proc-1',
                type: ComponentType.Processor,
                revision: { version: 3, clientId: 'local' }
            };
            const moved = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.moveCanvasComponents({
                    processGroupId: 'pg-current',
                    targetGroupId: 'pg-child-1',
                    components: [component]
                })
            );
            const failed = connectorCanvasReducer(
                moved,
                ConnectorCanvasActions.moveCanvasComponentsFailure({
                    components: [component],
                    error: 'conflict'
                })
            );
            const restored = connectorCanvasReducer(
                failed,
                ConnectorCanvasActions.loadConnectorFlowSuccess({
                    connectorId: 'connector-1',
                    processGroupId: 'pg-current',
                    processGroupRevision: null,
                    parentProcessGroupId: 'pg-parent',
                    breadcrumb: null,
                    permissions: null,
                    currentProcessGroupDrainSummary: null,
                    resolvedExecutionEngine: null,
                    labels: [],
                    funnels: [],
                    inputPorts: [],
                    outputPorts: [],
                    remoteProcessGroups: [],
                    processGroups: [],
                    processors: [makeProcessor('proc-1')],
                    connections: [],
                    reconciliationSnapshot: { addedCache: [], removedCache: [] },
                    connectedStateChanged: false
                })
            );

            expect(restored.processors.some((processor) => processor.id === 'proc-1')).toBe(true);
        });
    });
    describe('run status operations', () => {
        it('applies a current run-status response', () => {
            const processor = makeProcessor('proc-1', { revision: { version: 1 } });
            const result = connectorCanvasReducer(
                createPopulatedState({ processors: [processor] }),
                ConnectorCanvasActions.startComponentSuccess({
                    componentId: processor.id,
                    componentType: ComponentType.Processor,
                    component: makeProcessor(processor.id, { revision: { version: 2 } })
                })
            );

            expect(result.processors[0].revision.version).toBe(2);
        });

        it('does not apply a stale run-status response', () => {
            const current = makeProcessor('proc-1', { revision: { version: 3 } });

            const result = connectorCanvasReducer(
                createPopulatedState({ processors: [current] }),
                ConnectorCanvasActions.stopComponentSuccess({
                    componentId: current.id,
                    componentType: ComponentType.Processor,
                    component: makeProcessor(current.id, { revision: { version: 2 } })
                })
            );

            expect(result.processors[0]).toBe(current);
        });

        it('preserves the processor component body after run-once succeeds', () => {
            const current = makeProcessor('proc-1', {
                revision: { version: 1 },
                component: { id: 'proc-1', name: 'Configured Processor' }
            });
            const response = makeProcessor('proc-1', {
                revision: { version: 2 },
                component: { id: 'proc-1', name: 'Sparse Response' }
            });

            const result = connectorCanvasReducer(
                createPopulatedState({ processors: [current] }),
                ConnectorCanvasActions.runOnceComponentSuccess({
                    componentId: current.id,
                    componentType: ComponentType.Processor,
                    component: response
                })
            );

            expect(result.processors[0].component).toBe(current.component);
            expect(result.processors[0].status).toBe(response.status);
            expect(result.processors[0].revision).toBe(response.revision);
        });

        it('updates the output port after run-once succeeds', () => {
            const current = makePort('output-1', { portType: 'OUTPUT_PORT', revision: { version: 1 } });
            const response = makePort('output-1', { portType: 'OUTPUT_PORT', revision: { version: 2 } });

            const result = connectorCanvasReducer(
                createPopulatedState({ outputPorts: [current] }),
                ConnectorCanvasActions.runOnceComponentSuccess({
                    componentId: current.id,
                    componentType: ComponentType.OutputPort,
                    component: response
                })
            );

            expect(result.outputPorts[0].revision).toBe(response.revision);
        });
    });

    describe('component create and delete', () => {
        function loadSnapshot(
            overrides: Partial<Parameters<typeof ConnectorCanvasActions.loadConnectorFlowSuccess>[0]> = {}
        ) {
            return ConnectorCanvasActions.loadConnectorFlowSuccess({
                connectorId: 'connector-1',
                processGroupId: 'pg-current',
                processGroupRevision: null,
                parentProcessGroupId: 'pg-parent',
                breadcrumb: null,
                permissions: null,
                currentProcessGroupDrainSummary: null,
                resolvedExecutionEngine: null,
                labels: [],
                funnels: [],
                inputPorts: [],
                outputPorts: [],
                remoteProcessGroups: [],
                processGroups: [],
                processors: [],
                connections: [],
                reconciliationSnapshot: { addedCache: [], removedCache: [] },
                connectedStateChanged: false,
                ...overrides
            });
        }

        it('stores the flow-level permissions from the loaded process group', () => {
            const permissions = { canRead: true, canWrite: true };

            const result = connectorCanvasReducer(initialConnectorCanvasState, loadSnapshot({ permissions }));

            expect(result.permissions).toEqual(permissions);
        });

        it('stores the current process group drain summary from the loaded flow', () => {
            const drainSummary = {
                id: 'drain-1',
                prepared: true,
                originalCount: 1,
                originalSize: 1,
                currentCount: 1,
                currentSize: 1
            };
            const result = connectorCanvasReducer(
                initialConnectorCanvasState,
                loadSnapshot({ currentProcessGroupDrainSummary: drainSummary })
            );

            expect(result.currentProcessGroupDrainSummary).toEqual(drainSummary);
        });

        it('stores the execution engine of the loaded process group', () => {
            const result = connectorCanvasReducer(
                initialConnectorCanvasState,
                loadSnapshot({ resolvedExecutionEngine: 'STANDARD' })
            );

            expect(result.resolvedExecutionEngine).toBe('STANDARD');
        });

        it('clears the execution engine when another process group starts loading', () => {
            const state = createPopulatedState({ resolvedExecutionEngine: 'STANDARD' });

            const result = connectorCanvasReducer(
                state,
                ConnectorCanvasActions.loadConnectorFlow({ connectorId: 'connector-1', processGroupId: 'pg-other' })
            );

            expect(result.resolvedExecutionEngine).toBeNull();
        });

        it('clears saving when a delete fails', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({ saving: true }),
                ConnectorCanvasActions.deleteSelectedComponentsFailure({ error: 'boom' })
            );

            expect(result.saving).toBe(false);
        });

        it('tracks palette dragging', () => {
            const result = connectorCanvasReducer(
                initialConnectorCanvasState,
                ConnectorCanvasActions.setDragging({ dragging: true })
            );

            expect(result.dragging).toBe(true);
        });

        it.each([
            [ComponentType.Processor, 'processors', makeProcessor('new-component')],
            [ComponentType.InputPort, 'inputPorts', makePort('new-component')],
            [ComponentType.OutputPort, 'outputPorts', makePort('new-component', { portType: 'OUTPUT_PORT' })],
            [ComponentType.ProcessGroup, 'processGroups', makeProcessGroup('new-component')],
            [ComponentType.RemoteProcessGroup, 'remoteProcessGroups', makeRemoteProcessGroup('new-component')],
            [ComponentType.Funnel, 'funnels', makeFunnel('new-component')],
            [ComponentType.Label, 'labels', makeLabel('new-component')]
        ] as const)('adds a created %s to %s and the added cache', (type, collection, payload) => {
            const state = createPopulatedState({ saving: true, dragging: true });

            const result = connectorCanvasReducer(
                state,
                ConnectorCanvasActions.createCanvasComponentSuccess({
                    response: { type, payload } as Parameters<
                        typeof ConnectorCanvasActions.createCanvasComponentSuccess
                    >[0]['response']
                })
            );

            expect(result[collection]).toContainEqual(payload);
            expect(result[collection]).toHaveLength(state[collection].length + 1);
            expect(result.addedCache).toEqual(['new-component']);
            expect(result.saving).toBe(false);
            expect(result.dragging).toBe(false);
        });

        it('keeps a created component when an older snapshot omits it', () => {
            const created = makeFunnel('funnel-new');
            const afterCreate = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.createCanvasComponentSuccess({
                    response: { type: ComponentType.Funnel, payload: created }
                })
            );

            const result = connectorCanvasReducer(afterCreate, loadSnapshot({ funnels: [makeFunnel('funnel-1')] }));

            expect(result.funnels.map((funnel) => funnel.id)).toEqual(['funnel-1', 'funnel-new']);
            expect(result.addedCache).toEqual(['funnel-new']);
        });

        it('clears saving and dragging when a create fails', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({ saving: true, dragging: true }),
                ConnectorCanvasActions.createCanvasComponentFailure({
                    error: 'boom',
                    errorContextKey: ErrorContextKey.PROCESSOR
                })
            );

            expect(result.saving).toBe(false);
            expect(result.dragging).toBe(false);
        });

        it('sets saving while a delete is in flight', () => {
            const result = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.deleteSelectedComponents({
                    request: [{ id: 'proc-1', type: ComponentType.Processor, revision: { version: 0 } }]
                })
            );

            expect(result.saving).toBe(true);
        });

        it('removes deleted components and their outgoing connections', () => {
            const state = createPopulatedState({
                saving: true,
                connections: [
                    makeConnection('outgoing', { sourceId: 'proc-1', destinationId: 'funnel-1' }),
                    makeConnection('self-loop', { sourceId: 'proc-1', destinationId: 'proc-1' }),
                    makeConnection('unrelated', { sourceId: 'proc-2', destinationId: 'funnel-1' })
                ]
            });

            const result = connectorCanvasReducer(
                state,
                ConnectorCanvasActions.deleteSelectedComponentsSuccess({
                    ids: [{ id: 'proc-1', type: ComponentType.Processor }]
                })
            );

            expect(result.processors.map((processor) => processor.id)).toEqual(['proc-2']);
            expect(result.connections.map((connection) => connection.id)).toEqual(['unrelated']);
            expect(result.removedCache).toEqual(['proc-1', 'outgoing', 'self-loop']);
            expect(result.saving).toBe(false);
        });

        it('removes connections leaving a deleted remote process group', () => {
            const state = createPopulatedState({
                remoteProcessGroups: [makeRemoteProcessGroup('rpg-1')],
                connections: [
                    makeConnection('from-rpg', {
                        sourceId: 'remote-output-port-1',
                        sourceGroupId: 'rpg-1',
                        sourceType: 'REMOTE_OUTPUT_PORT',
                        destinationId: 'funnel-1'
                    }),
                    makeConnection('unrelated', { sourceId: 'proc-2', destinationId: 'funnel-1' })
                ]
            });

            const result = connectorCanvasReducer(
                state,
                ConnectorCanvasActions.deleteSelectedComponentsSuccess({
                    ids: [{ id: 'rpg-1', type: ComponentType.RemoteProcessGroup }]
                })
            );

            expect(result.remoteProcessGroups).toEqual([]);
            expect(result.connections.map((connection) => connection.id)).toEqual(['unrelated']);
            expect(result.removedCache).toEqual(['rpg-1', 'from-rpg']);
        });

        it('removes connections leaving an output port of a deleted child process group', () => {
            const state = createPopulatedState({
                connections: [
                    makeConnection('from-child', {
                        sourceId: 'output-port-1',
                        sourceGroupId: 'pg-child-1',
                        sourceType: 'OUTPUT_PORT',
                        destinationId: 'funnel-1'
                    }),
                    makeConnection('unrelated', { sourceId: 'proc-2', destinationId: 'funnel-1' })
                ]
            });

            const result = connectorCanvasReducer(
                state,
                ConnectorCanvasActions.deleteSelectedComponentsSuccess({
                    ids: [{ id: 'pg-child-1', type: ComponentType.ProcessGroup }]
                })
            );

            expect(result.processGroups).toEqual([]);
            expect(result.connections.map((connection) => connection.id)).toEqual(['unrelated']);
            expect(result.removedCache).toEqual(['pg-child-1', 'from-child']);
        });

        it('does not restore a deleted component or its connections from an older snapshot', () => {
            const outgoing = makeConnection('outgoing', { sourceId: 'proc-1', destinationId: 'funnel-1' });
            const afterDelete = connectorCanvasReducer(
                createPopulatedState({ connections: [outgoing] }),
                ConnectorCanvasActions.deleteSelectedComponentsSuccess({
                    ids: [{ id: 'proc-1', type: ComponentType.Processor }]
                })
            );

            const result = connectorCanvasReducer(
                afterDelete,
                loadSnapshot({
                    processors: [makeProcessor('proc-1'), makeProcessor('proc-2')],
                    connections: [outgoing]
                })
            );

            expect(result.processors.map((processor) => processor.id)).toEqual(['proc-2']);
            expect(result.connections).toEqual([]);
        });

        it('does not restore a connection leaving a deleted remote process group from an older snapshot', () => {
            const fromRpg = makeConnection('from-rpg', {
                sourceId: 'remote-output-port-1',
                sourceGroupId: 'rpg-1',
                sourceType: 'REMOTE_OUTPUT_PORT',
                destinationId: 'funnel-1'
            });
            const afterDelete = connectorCanvasReducer(
                createPopulatedState({
                    remoteProcessGroups: [makeRemoteProcessGroup('rpg-1')],
                    connections: [fromRpg]
                }),
                ConnectorCanvasActions.deleteSelectedComponentsSuccess({
                    ids: [{ id: 'rpg-1', type: ComponentType.RemoteProcessGroup }]
                })
            );

            const result = connectorCanvasReducer(
                afterDelete,
                loadSnapshot({ remoteProcessGroups: [makeRemoteProcessGroup('rpg-1')], connections: [fromRpg] })
            );

            expect(result.remoteProcessGroups).toEqual([]);
            expect(result.connections).toEqual([]);
        });

        it('does not restore a created-then-deleted component from a snapshot taken in between', () => {
            const created = makeFunnel('funnel-new');
            const afterCreate = connectorCanvasReducer(
                createPopulatedState(),
                ConnectorCanvasActions.createCanvasComponentSuccess({
                    response: { type: ComponentType.Funnel, payload: created }
                })
            );
            const afterDelete = connectorCanvasReducer(
                afterCreate,
                ConnectorCanvasActions.deleteSelectedComponentsSuccess({
                    ids: [{ id: 'funnel-new', type: ComponentType.Funnel }]
                })
            );

            const result = connectorCanvasReducer(
                afterDelete,
                loadSnapshot({
                    funnels: [makeFunnel('funnel-1'), created],
                    reconciliationSnapshot: { addedCache: ['funnel-new'], removedCache: [] }
                })
            );

            expect(afterDelete.addedCache).toEqual([]);
            expect(result.funnels.map((funnel) => funnel.id)).toEqual(['funnel-1']);
        });

        it('drops a created component discarded by the server once the reload after troubleshooting ends is authoritative', () => {
            const id = 'proc-created-while-troubleshooting';
            const afterCreate = connectorCanvasReducer(
                createPopulatedState({ processors: [] }),
                ConnectorCanvasActions.createCanvasComponentSuccess({
                    response: { type: ComponentType.Processor, payload: makeProcessor(id) }
                })
            );
            const reconciliationSnapshot = {
                addedCache: [...afterCreate.addedCache],
                removedCache: [...afterCreate.removedCache]
            };

            expect(afterCreate.addedCache).toEqual([id]);

            const afterRoutineReload = connectorCanvasReducer(afterCreate, loadSnapshot({ reconciliationSnapshot }));

            expect(afterRoutineReload.processors.map((processor) => processor.id)).toEqual([id]);
            expect(afterRoutineReload.addedCache).toEqual([id]);

            const afterExit = connectorCanvasReducer(
                connectorCanvasReducer(afterRoutineReload, ConnectorCanvasActions.markAuthoritativeSnapshotPending()),
                ConnectorCanvasActions.loadConnectorFlow({ connectorId: 'connector-1', processGroupId: 'pg-current' })
            );

            expect(afterExit.pendingAuthoritativeSnapshot).toBe(true);

            const afterAuthoritativeReload = connectorCanvasReducer(
                afterExit,
                loadSnapshot({ reconciliationSnapshot, connectedStateChanged: true })
            );

            expect(afterAuthoritativeReload.processors).toEqual([]);
            expect(afterAuthoritativeReload.addedCache).toEqual([]);
            expect(afterAuthoritativeReload.pendingAuthoritativeSnapshot).toBe(false);
        });

        it('clears saving when an upload settles', () => {
            const result = connectorCanvasReducer(
                createPopulatedState({ saving: true }),
                ConnectorCanvasActions.uploadProcessGroupFailure({ error: 'boom' })
            );

            expect(result.saving).toBe(false);
        });
    });

    describe('clear bulletins', () => {
        const remaining = [{ id: 9 }] as unknown as BulletinEntity[];

        function clear(state: ConnectorCanvasState, componentId: string, componentType: ComponentType) {
            return connectorCanvasReducer(
                state,
                ConnectorCanvasActions.clearBulletinsForComponentSuccess({
                    response: { componentId, componentType, bulletinsCleared: 1, bulletins: remaining }
                })
            );
        }

        it.each([
            [ComponentType.Processor, 'processors', 'proc-1'],
            [ComponentType.InputPort, 'inputPorts', 'input-1'],
            [ComponentType.OutputPort, 'outputPorts', 'output-1'],
            [ComponentType.ProcessGroup, 'processGroups', 'pg-child-1'],
            [ComponentType.RemoteProcessGroup, 'remoteProcessGroups', 'rpg-1']
        ] as const)('replaces the bulletins of a %s', (componentType, collection, id) => {
            const state = createPopulatedState();

            const result = clear(state, id, componentType);

            const updated = result[collection].find((entity) => entity.id === id);
            expect(updated?.bulletins).toEqual(remaining);
        });

        it('leaves other components untouched', () => {
            const state = createPopulatedState();

            const result = clear(state, 'proc-1', ComponentType.Processor);

            expect(result.processors.find((entity) => entity.id === 'proc-2')).toBe(state.processors[1]);
        });

        it('ignores a component type that carries no bulletins', () => {
            const state = createPopulatedState();

            expect(clear(state, 'funnel-1', ComponentType.Funnel)).toBe(state);
        });
    });
    describe('configuration updates', () => {
        const request = { id: 'proc-1', type: ComponentType.Processor, payload: {} };

        it.each([
            ConnectorCanvasActions.updateProcessor({ request }),
            ConnectorCanvasActions.updatePort({ request: { ...request, type: ComponentType.InputPort } }),
            ConnectorCanvasActions.updateRemoteProcessGroup({
                request: { ...request, type: ComponentType.RemoteProcessGroup }
            }),
            ConnectorCanvasActions.updateProcessGroup({ request: { ...request, type: ComponentType.ProcessGroup } }),
            ConnectorCanvasActions.updateLabel({ request: { ...request, type: ComponentType.Label } })
        ])('marks the canvas saving for $type', (action) => {
            expect(connectorCanvasReducer(createPopulatedState(), action).saving).toBe(true);
        });

        it.each([
            [ComponentType.Processor, 'processors', makeProcessor('proc-1', { revision: { version: 2 } })],
            [ComponentType.InputPort, 'inputPorts', makePort('input-1', { revision: { version: 2 } })],
            [
                ComponentType.RemoteProcessGroup,
                'remoteProcessGroups',
                makeRemoteProcessGroup('rpg-1', { revision: { version: 2 } })
            ],
            [ComponentType.ProcessGroup, 'processGroups', makeProcessGroup('pg-child-1', { revision: { version: 2 } })],
            [ComponentType.Label, 'labels', makeLabel('label-1', { revision: { version: 2 } })],
            [ComponentType.Connection, 'connections', makeConnection('conn-1', { revision: { version: 2 } })]
        ] as const)('replaces the updated %s and clears saving', (componentType, collection, component) => {
            const state = connectorCanvasReducer(
                { ...createPopulatedState(), saving: true },
                ConnectorCanvasActions.updateCanvasComponentSuccess({
                    componentId: component.id,
                    componentType,
                    component
                })
            );

            expect(state.saving).toBe(false);
            expect((state[collection] as Array<{ id: string }>).find((entity) => entity.id === component.id)).toBe(
                component
            );
        });

        it('keeps a newer entity than the accepted update', () => {
            const current = makeProcessor('proc-1', { revision: { version: 5 } });
            const state = connectorCanvasReducer(
                createPopulatedState({ processors: [current] }),
                ConnectorCanvasActions.updateCanvasComponentSuccess({
                    componentId: 'proc-1',
                    componentType: ComponentType.Processor,
                    component: makeProcessor('proc-1', { revision: { version: 4 } })
                })
            );

            expect(state.processors[0]).toBe(current);
        });

        it('clears saving on failure', () => {
            const state = connectorCanvasReducer(
                { ...createPopulatedState(), saving: true },
                ConnectorCanvasActions.updateCanvasComponentFailure({
                    errorContext: { errors: ['Conflict'], context: ErrorContextKey.PORT }
                })
            );

            expect(state.saving).toBe(false);
        });
    });

    describe('paste and group', () => {
        it.each([
            ConnectorCanvasActions.pasteFromClipboard({ request: { id: 'copy-1' } }),
            ConnectorCanvasActions.groupCanvasComponents({
                request: {
                    revision: { version: 0 },
                    type: ComponentType.ProcessGroup,
                    position: { x: 0, y: 0 },
                    name: 'Grouped',
                    parameterContextId: null,
                    components: []
                }
            })
        ])('marks the canvas as saving for $type', (action) => {
            expect(connectorCanvasReducer(initialConnectorCanvasState, action).saving).toBe(true);
        });

        it.each([
            ConnectorCanvasActions.pasteFromClipboardFailure({ error: 'failed' }),
            ConnectorCanvasActions.groupCanvasComponentsSuccess({ processGroup: makeProcessGroup('new-pg') }),
            ConnectorCanvasActions.groupCanvasComponentsFailure({ error: 'failed' })
        ])('clears the saving flag for $type', (action) => {
            const state = { ...initialConnectorCanvasState, saving: true };

            expect(connectorCanvasReducer(state, action).saving).toBe(false);
        });

        it('adds the pasted components and tracks them as locally added', () => {
            const state = createPopulatedState({ saving: true, addedCache: ['existing'] });

            const result = connectorCanvasReducer(
                state,
                ConnectorCanvasActions.pasteFromClipboardSuccess({
                    response: {
                        flow: {
                            processors: [makeProcessor('pasted-processor')],
                            connections: [makeConnection('pasted-connection')]
                        },
                        revision: { version: 2 }
                    }
                })
            );

            expect(result.saving).toBe(false);
            expect(result.processors.map((processor) => processor.id)).toEqual([
                'proc-1',
                'proc-2',
                'pasted-processor'
            ]);
            expect(result.connections.map((connection) => connection.id)).toEqual(['conn-1', 'pasted-connection']);
            expect(result.labels).toBe(state.labels);
            expect(result.addedCache).toEqual(['existing', 'pasted-processor', 'pasted-connection']);
        });
    });
});
