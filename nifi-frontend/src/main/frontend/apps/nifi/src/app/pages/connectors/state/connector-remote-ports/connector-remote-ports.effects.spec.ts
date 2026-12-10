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

import { TestBed } from '@angular/core/testing';
import { HttpErrorResponse } from '@angular/common/http';
import { Router } from '@angular/router';
import { MatDialog } from '@angular/material/dialog';
import { provideMockActions } from '@ngrx/effects/testing';
import { MockStore, provideMockStore } from '@ngrx/store/testing';
import { Action } from '@ngrx/store';
import { Observable, of, Subject, throwError } from 'rxjs';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ComponentType, ConnectorEntity, RemoteProcessGroupEntity } from '@nifi/shared';
import { ConnectorRemotePortsEffects } from './connector-remote-ports.effects';
import * as ConnectorRemotePortsActions from './connector-remote-ports.actions';
import { selectEditedRemotePortIdFromRoute, selectRemotePortsRpgIdFromRoute } from './connector-remote-ports.selectors';
import * as RemotePortsActions from '../../../../state/remote-ports/remote-ports.actions';
import {
    selectRemotePorts,
    selectRemotePortsRpg,
    selectRemotePortsSaving
} from '../../../../state/remote-ports/remote-ports.selectors';
import { ConfigureRemotePortRequest, RemotePort } from '../../../../state/remote-ports';
import * as ErrorActions from '../../../../state/error/error.actions';
import { ErrorContextKey } from '../../../../state/error';
import { ErrorHelper } from '../../../../service/error-helper.service';
import { DocumentVisibility } from '../../../../state/document-visibility';
import { selectDocumentVisibilityState } from '../../../../state/document-visibility/document-visibility.selectors';
import { EditRemotePortDialog } from '../../../../ui/common/component-dialogs/edit-remote-port/edit-remote-port.component';
import { ConnectorService } from '../../service/connector.service';
import { TroubleshootingDialogsService } from '../../service/troubleshooting-dialogs.service';
import {
    loadConnectorEntity,
    loadConnectorEntitySuccess
} from '../connector-canvas-entity/connector-canvas-entity.actions';
import { selectConnectorCanvasEntity } from '../connector-canvas-entity/connector-canvas-entity.selectors';
import {
    selectConnectorIdFromRoute,
    selectProcessGroupIdFromRoute
} from '../connector-controller-services/connector-controller-services.selectors';

describe('ConnectorRemotePortsEffects', () => {
    const connector = (state: string, id = 'conn-1') => ({ id, component: { state } }) as ConnectorEntity;
    const rpg = {
        id: 'rpg-1',
        revision: { version: 1 },
        permissions: { canRead: true, canWrite: true }
    } as RemoteProcessGroupEntity;
    const port = {
        id: 'port-1',
        groupId: 'rpg-1',
        type: ComponentType.InputPort,
        exists: true,
        connected: true,
        transmitting: false
    } as RemotePort;
    const remotePortsRoute = [
        '/connectors',
        'conn-1',
        'canvas',
        'pg-1',
        ComponentType.RemoteProcessGroup,
        'rpg-1',
        'manage-remote-ports'
    ];

    interface SetupOptions {
        connectorId?: string | null;
        rpgIdFromRoute?: string | null;
        connectorEntity?: ConnectorEntity | null;
        editedPortId?: string | null;
        openDialogIds?: string[];
        documentVisibility?: DocumentVisibility;
    }

    function setup(options: SetupOptions = {}) {
        const actionStream = new Subject<Action>();
        const router = { navigate: vi.fn() };
        const afterClosed$ = new Subject<unknown>();
        const editRemotePort = new Subject<unknown>();
        const dialogRef = {
            componentInstance: { editRemotePort, saving$: null as Observable<boolean> | null },
            afterClosed: () => afterClosed$,
            close: vi.fn()
        };
        const openDialogIds = options.openDialogIds ?? [];
        const dialog = {
            open: vi.fn(() => dialogRef),
            getDialogById: vi.fn((id: string) => (openDialogIds.includes(id) ? dialogRef : undefined))
        };
        const troubleshootingDialogs = { closeOnTroubleshootingExit: vi.fn() };
        const connectorService = { getConnectorFlow: vi.fn() };

        TestBed.configureTestingModule({
            providers: [
                ConnectorRemotePortsEffects,
                provideMockActions(() => actionStream),
                provideMockStore({
                    selectors: [
                        {
                            selector: selectConnectorIdFromRoute,
                            value: options.connectorId === undefined ? 'conn-1' : options.connectorId
                        },
                        { selector: selectProcessGroupIdFromRoute, value: 'pg-1' },
                        {
                            selector: selectRemotePortsRpgIdFromRoute,
                            value: options.rpgIdFromRoute === undefined ? 'rpg-1' : options.rpgIdFromRoute
                        },
                        { selector: selectRemotePortsRpg, value: rpg },
                        { selector: selectRemotePorts, value: [port] },
                        { selector: selectRemotePortsSaving, value: false },
                        {
                            selector: selectConnectorCanvasEntity,
                            value:
                                options.connectorEntity === undefined
                                    ? connector('TROUBLESHOOTING')
                                    : options.connectorEntity
                        },
                        { selector: selectEditedRemotePortIdFromRoute, value: options.editedPortId ?? null },
                        {
                            selector: selectDocumentVisibilityState,
                            value: {
                                documentVisibility: options.documentVisibility ?? DocumentVisibility.Visible,
                                changedTimestamp: 0
                            }
                        }
                    ]
                }),
                { provide: Router, useValue: router },
                { provide: MatDialog, useValue: dialog },
                { provide: ErrorHelper, useValue: { getErrorString: vi.fn(() => 'failed') } },
                { provide: TroubleshootingDialogsService, useValue: troubleshootingDialogs },
                { provide: ConnectorService, useValue: connectorService }
            ]
        });

        const effects = TestBed.inject(ConnectorRemotePortsEffects);
        const store = TestBed.inject(MockStore);
        const collect = (effect$: Observable<Action>) => {
            const results: Action[] = [];
            effect$.subscribe((action) => results.push(action));
            return results;
        };
        return {
            actionStream,
            afterClosed$,
            collect,
            connectorService,
            dialog,
            dialogRef,
            editRemotePort,
            effects,
            router,
            store,
            troubleshootingDialogs
        };
    }

    afterEach(() => {
        vi.useRealTimers();
        TestBed.resetTestingModule();
    });

    describe('loadConnectorRemotePorts$', () => {
        const load = RemotePortsActions.loadRemotePorts({ request: { rpgId: 'rpg-1' } });
        const flow = (remoteProcessGroups: RemoteProcessGroupEntity[]) => ({
            processGroupFlow: { flow: { remoteProcessGroups } }
        });

        it('should load the Remote Process Group from the Connector flow', () => {
            const { actionStream, collect, connectorService, effects } = setup();
            connectorService.getConnectorFlow.mockReturnValue(of(flow([rpg])));
            const results = collect(effects.loadConnectorRemotePorts$);

            actionStream.next(load);

            expect(connectorService.getConnectorFlow).toHaveBeenCalledWith('conn-1', 'pg-1');
            expect(results).toEqual([RemotePortsActions.remoteProcessGroupLoaded({ response: { rpg } })]);
        });

        it('should report a Remote Process Group missing from the flow as not found', () => {
            const { actionStream, collect, connectorService, effects } = setup();
            connectorService.getConnectorFlow.mockReturnValue(of(flow([])));
            const results = collect(effects.loadConnectorRemotePorts$);

            actionStream.next(load);

            expect(results).toHaveLength(1);
            const failure = (results[0] as ReturnType<typeof RemotePortsActions.loadRemotePortsFailure>).failure;
            expect(failure.rpgId).toBe('rpg-1');
            expect(failure.errorResponse.status).toBe(404);
        });

        it('should report a failed flow request', () => {
            const { actionStream, collect, connectorService, effects } = setup();
            const errorResponse = new HttpErrorResponse({ status: 500 });
            connectorService.getConnectorFlow.mockReturnValue(throwError(() => errorResponse));
            const results = collect(effects.loadConnectorRemotePorts$);

            actionStream.next(load);

            expect(results).toEqual([
                RemotePortsActions.loadRemotePortsFailure({ failure: { rpgId: 'rpg-1', errorResponse } })
            ]);
        });

        it('should drop a response that arrives after the state is reset', () => {
            const { actionStream, collect, connectorService, effects } = setup();
            const response = new Subject<ReturnType<typeof flow>>();
            connectorService.getConnectorFlow.mockReturnValue(response);
            const results = collect(effects.loadConnectorRemotePorts$);

            actionStream.next(load);
            actionStream.next(RemotePortsActions.resetRemotePortsState());
            response.next(flow([rpg]));

            expect(results).toEqual([]);
        });

        it.each([
            ['another Remote Process Group', { rpgIdFromRoute: 'rpg-2' }],
            ['a route outside a Connector', { connectorId: null }]
        ])('should ignore a load for %s', (_label, options: SetupOptions) => {
            const { actionStream, collect, connectorService, effects } = setup(options);
            const results = collect(effects.loadConnectorRemotePorts$);

            actionStream.next(load);

            expect(connectorService.getConnectorFlow).not.toHaveBeenCalled();
            expect(results).toEqual([]);
        });
    });

    describe('remotePortsFailure$', () => {
        const failure = (status: number, rpgId = 'rpg-1') => ({
            rpgId,
            errorResponse: new HttpErrorResponse({ status })
        });
        const banner = ErrorActions.addBannerError({
            errorContext: { errors: ['failed'], context: ErrorContextKey.MANAGE_REMOTE_PORTS }
        });

        it.each([
            ['load', RemotePortsActions.loadRemotePortsFailure({ failure: failure(500) })],
            [
                'configure',
                RemotePortsActions.configureRemotePortFailure({ failure: { ...failure(400), portId: 'port-1' } })
            ],
            ['run status', RemotePortsActions.updateRemotePortRunStatusFailure({ failure: failure(500) })]
        ])('should show a %s failure in the banner', (_label, action) => {
            const { actionStream, collect, effects } = setup();
            const results = collect(effects.remotePortsFailure$);

            actionStream.next(action);

            expect(results).toEqual([banner]);
        });

        it('should also reload the connector entity on a conflict', () => {
            const { actionStream, collect, effects } = setup();
            const results = collect(effects.remotePortsFailure$);

            actionStream.next(
                RemotePortsActions.configureRemotePortFailure({ failure: { ...failure(409), portId: 'port-1' } })
            );

            expect(results).toEqual([banner, loadConnectorEntity({ connectorId: 'conn-1' })]);
        });

        it("should show a configure failure in the dialog's banner while that port's dialog is open", () => {
            const { actionStream, collect, effects } = setup({ openDialogIds: ['port-1'] });
            const results = collect(effects.remotePortsFailure$);

            actionStream.next(
                RemotePortsActions.configureRemotePortFailure({ failure: { ...failure(400), portId: 'port-1' } })
            );

            expect(results).toEqual([
                ErrorActions.addBannerError({
                    errorContext: { errors: ['failed'], context: ErrorContextKey.EDIT_REMOTE_PORT }
                })
            ]);
        });

        it("should show a configure conflict in the dialog's banner and reload the connector entity", () => {
            const { actionStream, collect, effects } = setup({ openDialogIds: ['port-1'] });
            const results = collect(effects.remotePortsFailure$);

            actionStream.next(
                RemotePortsActions.configureRemotePortFailure({ failure: { ...failure(409), portId: 'port-1' } })
            );

            expect(results).toEqual([
                ErrorActions.addBannerError({
                    errorContext: { errors: ['failed'], context: ErrorContextKey.EDIT_REMOTE_PORT }
                }),
                loadConnectorEntity({ connectorId: 'conn-1' })
            ]);
        });

        it('should show a run status failure in the page banner while an edit dialog is open', () => {
            const { actionStream, collect, effects } = setup({ openDialogIds: ['port-1'] });
            const results = collect(effects.remotePortsFailure$);

            actionStream.next(RemotePortsActions.updateRemotePortRunStatusFailure({ failure: failure(500) }));

            expect(results).toEqual([banner]);
        });

        it('should ignore failures for another Remote Process Group', () => {
            const { actionStream, collect, effects } = setup();
            const results = collect(effects.remotePortsFailure$);

            actionStream.next(RemotePortsActions.loadRemotePortsFailure({ failure: failure(500, 'rpg-2') }));

            expect(results).toEqual([]);
        });

        it('should ignore failures outside a Connector route', () => {
            const { actionStream, collect, effects } = setup({ connectorId: null });
            const results = collect(effects.remotePortsFailure$);

            actionStream.next(RemotePortsActions.loadRemotePortsFailure({ failure: failure(500) }));

            expect(results).toEqual([]);
        });
    });

    describe('navigation', () => {
        it('should select a port by replacing the URL', () => {
            const { actionStream, effects, router } = setup();
            effects.selectConnectorRemotePort$.subscribe();

            actionStream.next(ConnectorRemotePortsActions.selectConnectorRemotePort({ request: { portId: 'port-1' } }));

            expect(router.navigate).toHaveBeenCalledWith([...remotePortsRoute, 'port-1'], { replaceUrl: true });
        });

        it('should navigate to the edit route by replacing the URL', () => {
            const { actionStream, effects, router } = setup();
            effects.navigateToEditConnectorRemotePort$.subscribe();

            actionStream.next(
                ConnectorRemotePortsActions.navigateToEditConnectorRemotePort({ request: { portId: 'port-1' } })
            );

            expect(router.navigate).toHaveBeenCalledWith([...remotePortsRoute, 'port-1', 'edit'], {
                replaceUrl: true
            });
        });
    });

    describe('openEditConnectorRemotePortDialog$', () => {
        const open = ConnectorRemotePortsActions.openEditConnectorRemotePortDialog({ request: { portId: 'port-1' } });

        it('should open the dialog for the loaded port and register it for Troubleshooting exit', () => {
            const { actionStream, dialog, dialogRef, effects, troubleshootingDialogs } = setup();
            effects.openEditConnectorRemotePortDialog$.subscribe();

            actionStream.next(open);

            expect(dialog.open).toHaveBeenCalledWith(
                EditRemotePortDialog,
                expect.objectContaining({ data: { rpg, port }, id: 'port-1' })
            );
            expect(troubleshootingDialogs.closeOnTroubleshootingExit).toHaveBeenCalledWith(dialogRef);
            expect(dialogRef.componentInstance.saving$).not.toBeNull();
        });

        it('should not open a second dialog for the same port', () => {
            const { actionStream, dialog, effects } = setup({ openDialogIds: ['port-1'] });
            effects.openEditConnectorRemotePortDialog$.subscribe();

            actionStream.next(open);

            expect(dialog.open).not.toHaveBeenCalled();
        });

        it('should not open the dialog for a port that is not loaded', () => {
            const { actionStream, dialog, effects } = setup();
            effects.openEditConnectorRemotePortDialog$.subscribe();

            actionStream.next(
                ConnectorRemotePortsActions.openEditConnectorRemotePortDialog({ request: { portId: 'missing' } })
            );

            expect(dialog.open).not.toHaveBeenCalled();
        });

        it('should dispatch the shared configure action for the emitted request', () => {
            const { actionStream, editRemotePort, effects, store } = setup();
            const dispatch = vi.spyOn(store, 'dispatch');
            effects.openEditConnectorRemotePortDialog$.subscribe();
            actionStream.next(open);
            const request: ConfigureRemotePortRequest = {
                rpgId: 'rpg-1',
                portType: ComponentType.InputPort,
                configuration: {
                    id: 'port-1',
                    concurrentlySchedulableTaskCount: 2,
                    useCompression: false,
                    batchSettings: {}
                }
            };

            editRemotePort.next(request);

            expect(dispatch).toHaveBeenCalledWith(RemotePortsActions.configureRemotePort({ request }));
        });

        it.each([
            ['the Connector is not in Troubleshooting', { connectorEntity: connector('RUNNING') }],
            ['the Connector has not loaded', { connectorEntity: null }]
        ])('should return to the port listing instead of opening when %s', (_label, options: SetupOptions) => {
            const { actionStream, dialog, effects, store } = setup(options);
            const dispatch = vi.spyOn(store, 'dispatch');
            effects.openEditConnectorRemotePortDialog$.subscribe();

            actionStream.next(open);

            expect(dialog.open).not.toHaveBeenCalled();
            expect(dispatch).toHaveBeenCalledWith(
                ConnectorRemotePortsActions.selectConnectorRemotePort({ request: { portId: 'port-1' } })
            );
        });

        it('should return to the port listing instead of opening when the group is not writable', () => {
            const { actionStream, dialog, effects, store } = setup();
            store.overrideSelector(selectRemotePortsRpg, { ...rpg, permissions: { canRead: true, canWrite: false } });
            store.refreshState();
            const dispatch = vi.spyOn(store, 'dispatch');
            effects.openEditConnectorRemotePortDialog$.subscribe();

            actionStream.next(open);

            expect(dialog.open).not.toHaveBeenCalled();
            expect(dispatch).toHaveBeenCalledWith(
                ConnectorRemotePortsActions.selectConnectorRemotePort({ request: { portId: 'port-1' } })
            );
        });

        it('should return to the port listing instead of opening when the port is transmitting', () => {
            const { actionStream, dialog, effects, store } = setup();
            store.overrideSelector(selectRemotePorts, [{ ...port, transmitting: true }]);
            store.refreshState();
            const dispatch = vi.spyOn(store, 'dispatch');
            effects.openEditConnectorRemotePortDialog$.subscribe();

            actionStream.next(open);

            expect(dialog.open).not.toHaveBeenCalled();
            expect(dispatch).toHaveBeenCalledWith(
                ConnectorRemotePortsActions.selectConnectorRemotePort({ request: { portId: 'port-1' } })
            );
        });

        it('should return to the port listing when closed on the edit route', () => {
            const { actionStream, afterClosed$, effects, store } = setup({ editedPortId: 'port-1' });
            const dispatch = vi.spyOn(store, 'dispatch');
            effects.openEditConnectorRemotePortDialog$.subscribe();
            actionStream.next(open);

            afterClosed$.next(undefined);

            expect(dispatch).toHaveBeenCalledWith(
                ConnectorRemotePortsActions.selectConnectorRemotePort({ request: { portId: 'port-1' } })
            );
        });

        it('should not navigate on close when the edit route is no longer active', () => {
            const { actionStream, afterClosed$, effects, store } = setup({ editedPortId: null });
            const dispatch = vi.spyOn(store, 'dispatch');
            effects.openEditConnectorRemotePortDialog$.subscribe();
            actionStream.next(open);

            afterClosed$.next(undefined);

            expect(dispatch).not.toHaveBeenCalledWith(
                ConnectorRemotePortsActions.selectConnectorRemotePort({ request: { portId: 'port-1' } })
            );
        });
    });

    describe('configureRemotePortSuccess$', () => {
        it('should close the dialog and reload the Remote Process Group', () => {
            const { actionStream, collect, dialogRef, effects } = setup({ openDialogIds: ['port-1'] });
            const results = collect(effects.configureRemotePortSuccess$);

            actionStream.next(
                RemotePortsActions.configureRemotePortSuccess({
                    response: { rpgId: 'rpg-1', portId: 'port-1', port: null, revision: { version: 2 } }
                })
            );

            expect(dialogRef.close).toHaveBeenCalled();
            expect(results).toEqual([RemotePortsActions.loadRemotePorts({ request: { rpgId: 'rpg-1' } })]);
        });

        it('should ignore a success outside this page', () => {
            const { actionStream, collect, effects } = setup({ rpgIdFromRoute: null });
            const results = collect(effects.configureRemotePortSuccess$);

            actionStream.next(
                RemotePortsActions.configureRemotePortSuccess({
                    response: { rpgId: 'rpg-1', portId: 'port-1', port: null, revision: { version: 2 } }
                })
            );

            expect(results).toEqual([]);
        });
    });

    describe('startConnectorRemotePortsEntityPolling$', () => {
        it('should load the connector entity on each tick until polling stops', () => {
            vi.useFakeTimers();
            const { actionStream, collect, effects } = setup();
            const results = collect(effects.startConnectorRemotePortsEntityPolling$);

            actionStream.next(
                ConnectorRemotePortsActions.startConnectorRemotePortsEntityPolling({ connectorId: 'conn-1' })
            );
            vi.advanceTimersByTime(30_000);
            expect(results).toEqual([
                loadConnectorEntity({ connectorId: 'conn-1' }),
                loadConnectorEntity({ connectorId: 'conn-1' })
            ]);

            actionStream.next(ConnectorRemotePortsActions.stopConnectorRemotePortsEntityPolling());
            vi.advanceTimersByTime(30_000);
            expect(results).toHaveLength(2);
        });

        it('should skip ticks while the document is hidden', () => {
            vi.useFakeTimers();
            const { actionStream, collect, effects } = setup({ documentVisibility: DocumentVisibility.Hidden });
            const results = collect(effects.startConnectorRemotePortsEntityPolling$);

            actionStream.next(
                ConnectorRemotePortsActions.startConnectorRemotePortsEntityPolling({ connectorId: 'conn-1' })
            );
            vi.advanceTimersByTime(60_000);

            expect(results).toEqual([]);
        });
    });

    describe('reloadOnTroubleshootingChange$', () => {
        const reload = RemotePortsActions.loadRemotePorts({ request: { rpgId: 'rpg-1' } });

        function setupReloadStream(options: SetupOptions = {}) {
            const context = setup(options);
            const results = context.collect(context.effects.reloadOnTroubleshootingChange$);
            const startPolling = () =>
                context.actionStream.next(
                    ConnectorRemotePortsActions.startConnectorRemotePortsEntityPolling({ connectorId: 'conn-1' })
                );
            const stopPolling = () =>
                context.actionStream.next(ConnectorRemotePortsActions.stopConnectorRemotePortsEntityPolling());
            const emit = (connectorEntity: ConnectorEntity) =>
                context.actionStream.next(loadConnectorEntitySuccess({ connectorEntity }));
            return { ...context, emit, results, startPolling, stopPolling };
        }

        it.each([
            ['leaves', 'TROUBLESHOOTING', 'STOPPED'],
            ['enters', 'STOPPED', 'TROUBLESHOOTING']
        ])('should reload when the Connector %s Troubleshooting', (_label, initial, next) => {
            const { emit, results, startPolling } = setupReloadStream({ connectorEntity: connector(initial) });
            startPolling();

            emit(connector(initial));
            emit(connector(next));

            expect(results).toEqual([reload]);
        });

        it('should reload when the first fresh load differs from the cached Connector', () => {
            const { emit, results, startPolling } = setupReloadStream();
            startPolling();

            emit(connector('STOPPED'));

            expect(results).toEqual([reload]);
        });

        it.each([
            ['staying in troubleshooting', [connector('TROUBLESHOOTING'), connector('TROUBLESHOOTING')]],
            ['a load for another connector', [connector('STOPPED', 'conn-0')]]
        ])('should not reload on %s', (_label, entities) => {
            const { emit, results, startPolling } = setupReloadStream();
            startPolling();

            entities.forEach((entity) => emit(entity));

            expect(results).toEqual([]);
        });

        it('should not reload for the first fresh load when no Connector was cached', () => {
            const { emit, results, startPolling } = setupReloadStream({ connectorEntity: null });
            startPolling();

            emit(connector('STOPPED'));

            expect(results).toEqual([]);
        });

        it('should not reload after polling stops', () => {
            const { emit, results, startPolling, stopPolling } = setupReloadStream();
            startPolling();

            stopPolling();
            emit(connector('STOPPED'));

            expect(results).toEqual([]);
        });
    });
});
