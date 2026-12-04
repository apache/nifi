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
import { provideMockActions } from '@ngrx/effects/testing';
import { Action } from '@ngrx/store';
import { MockStore, provideMockStore } from '@ngrx/store/testing';
import { firstValueFrom, Observable, of, ReplaySubject, Subject, throwError } from 'rxjs';
import { HttpErrorResponse } from '@angular/common/http';
import { MatDialog } from '@angular/material/dialog';
import { MatSnackBar } from '@angular/material/snack-bar';
import { YesNoDialog } from '@nifi/shared';
import { ConnectorCanvasEntityEffects } from './connector-canvas-entity.effects';
import { ConnectorService } from '../../service/connector.service';
import { ErrorHelper } from '../../../../service/error-helper.service';
import * as ConnectorCanvasActions from '../connector-canvas/connector-canvas.actions';
import * as ErrorActions from '../../../../state/error/error.actions';
import { ErrorContextKey } from '../../../../state/error';
import { selectConnectorCanvasEntity } from './connector-canvas-entity.selectors';
import {
    selectConnectorCanvasPermissions,
    selectConnectorIdFromRoute,
    selectProcessGroupIdFromRoute,
    selectRefreshRpgDetails
} from '../connector-canvas/connector-canvas.selectors';
import { RefreshRemoteProcessGroupPollingDetailsRequest } from '../connector-canvas';
import { setConfiguration } from '../../../../state/canvas-ui/canvas-ui.actions';
import { selectCanvasFeatures } from '../../../../state/canvas-ui/canvas-ui.selectors';
import {
    cancelConnectorDrain,
    cancelConnectorDrainSuccess,
    connectorActionApiError,
    drainConnector,
    drainConnectorSuccess,
    loadConnectorEntity,
    loadConnectorEntityFailure,
    loadConnectorEntitySuccess,
    promptDrainConnector,
    startConnector,
    startConnectorSuccess,
    stopConnector,
    stopConnectorSuccess
} from './connector-canvas-entity.actions';
import { ConnectorEntity, Permissions } from '@nifi/shared';
import type { Mock } from 'vitest';

describe('ConnectorCanvasEntityEffects', () => {
    function createMockConnectorEntity(overrides: Partial<ConnectorEntity> = {}): ConnectorEntity {
        return {
            id: 'connector-123',
            uri: '/connectors/connector-123',
            permissions: { canRead: true, canWrite: true },
            operatePermissions: { canRead: true, canWrite: true },
            revision: { version: 0 },
            bulletins: [],
            status: {},
            component: {
                id: 'connector-123',
                name: 'Test Connector',
                type: 'org.test.TestConnector',
                state: 'STOPPED',
                bundle: { group: 'org.test', artifact: 'test', version: '1.0' },
                availableActions: [],
                managedProcessGroupId: 'pg-123'
            },
            ...overrides
        } as ConnectorEntity;
    }

    interface SetupOptions {
        existingConnectorEntity?: ConnectorEntity | null;
        connectorIdFromRoute?: string | null;
        processGroupIdFromRoute?: string | null;
        canvasCanEdit?: boolean;
        canvasPermissions?: Permissions | null;
        refreshRpgDetails?: RefreshRemoteProcessGroupPollingDetailsRequest | null;
    }

    function createMockDialogRef(data: Record<string, Observable<unknown> | Subject<unknown>> = {}) {
        return { componentInstance: data, afterClosed: () => new Subject<void>() };
    }

    async function setup(options: SetupOptions = {}) {
        const actions$ = new ReplaySubject<Action>(1);

        const mockConnectorService = {
            getConnector: vi.fn().mockReturnValue(of(createMockConnectorEntity())),
            drainConnector: vi.fn(),
            cancelConnectorDrain: vi.fn(),
            updateConnectorRunStatus: vi.fn()
        };

        const mockErrorHelper = {
            getErrorString: vi.fn().mockReturnValue('Error message')
        };

        const mockDialog = {
            open: vi.fn(),
            closeAll: vi.fn()
        };

        const mockSnackBarRef = { dismiss: vi.fn() };
        const mockSnackBar = { open: vi.fn().mockReturnValue(mockSnackBarRef) };

        await TestBed.configureTestingModule({
            providers: [
                ConnectorCanvasEntityEffects,
                provideMockActions(() => actions$),
                provideMockStore({
                    selectors: [
                        {
                            selector: selectConnectorCanvasEntity,
                            value: options.existingConnectorEntity ?? null
                        },
                        {
                            selector: selectConnectorIdFromRoute,
                            value: options.connectorIdFromRoute ?? null
                        },
                        {
                            selector: selectProcessGroupIdFromRoute,
                            value: options.processGroupIdFromRoute ?? null
                        },
                        {
                            selector: selectConnectorCanvasPermissions,
                            value:
                                options.canvasPermissions === undefined
                                    ? { canRead: true, canWrite: true }
                                    : options.canvasPermissions
                        },
                        {
                            selector: selectCanvasFeatures,
                            value: { canEdit: options.canvasCanEdit ?? false, canSelect: true }
                        },
                        { selector: selectRefreshRpgDetails, value: options.refreshRpgDetails ?? null }
                    ]
                }),
                { provide: ConnectorService, useValue: mockConnectorService },
                { provide: ErrorHelper, useValue: mockErrorHelper },
                { provide: MatDialog, useValue: mockDialog },
                { provide: MatSnackBar, useValue: mockSnackBar }
            ]
        }).compileComponents();

        const effects = TestBed.inject(ConnectorCanvasEntityEffects);

        return {
            effects,
            actions$,
            mockConnectorService,
            mockErrorHelper,
            mockDialog,
            mockSnackBar,
            mockSnackBarRef,
            store: TestBed.inject(MockStore)
        };
    }

    beforeEach(() => {
        vi.clearAllMocks();
    });

    describe('triggerEntityLoad$', () => {
        it('should dispatch loadConnectorEntity when loadConnectorFlow is dispatched and no entity in state', async () => {
            const { effects, actions$ } = await setup();

            actions$.next(
                ConnectorCanvasActions.loadConnectorFlow({
                    connectorId: 'connector-456',
                    processGroupId: 'pg-789'
                })
            );

            const result = await firstValueFrom(effects.triggerEntityLoad$);
            expect(result).toEqual(loadConnectorEntity({ connectorId: 'connector-456' }));
        });

        it('should dispatch loadConnectorEntity when entity in state has a different ID', async () => {
            const existingEntity = createMockConnectorEntity({ id: 'different-connector' });
            const { effects, actions$ } = await setup({ existingConnectorEntity: existingEntity });

            actions$.next(
                ConnectorCanvasActions.loadConnectorFlow({
                    connectorId: 'connector-456',
                    processGroupId: 'pg-789'
                })
            );

            const result = await firstValueFrom(effects.triggerEntityLoad$);
            expect(result).toEqual(loadConnectorEntity({ connectorId: 'connector-456' }));
        });

        it('should dispatch loadConnectorEntity when the stored entity already matches, including a repeated refresh', async () => {
            const { effects, actions$ } = await setup({
                existingConnectorEntity: createMockConnectorEntity({ id: 'connector-456' })
            });

            const emitted: Action[] = [];
            const subscription = effects.triggerEntityLoad$.subscribe((action) => emitted.push(action));

            actions$.next(
                ConnectorCanvasActions.loadConnectorFlow({
                    connectorId: 'connector-456',
                    processGroupId: 'pg-789'
                })
            );
            actions$.next(
                ConnectorCanvasActions.loadConnectorFlow({
                    connectorId: 'connector-456',
                    processGroupId: 'pg-789'
                })
            );

            expect(emitted).toEqual([
                loadConnectorEntity({ connectorId: 'connector-456' }),
                loadConnectorEntity({ connectorId: 'connector-456' })
            ]);
            subscription.unsubscribe();
        });
    });

    describe('loadConnectorEntity$', () => {
        it('should dispatch loadConnectorEntitySuccess when getConnector succeeds', async () => {
            const mockEntity = createMockConnectorEntity();
            const { effects, actions$, mockConnectorService } = await setup();
            (mockConnectorService.getConnector as Mock).mockReturnValue(of(mockEntity));

            actions$.next(loadConnectorEntity({ connectorId: 'connector-456' }));

            const result = await firstValueFrom(effects.loadConnectorEntity$);
            expect(result).toEqual(loadConnectorEntitySuccess({ connectorEntity: mockEntity }));
            expect(mockConnectorService.getConnector).toHaveBeenCalledWith('connector-456');
        });

        it('should dispatch loadConnectorEntityFailure when getConnector errors', async () => {
            const errorResponse = new HttpErrorResponse({ error: 'Error', status: 500, statusText: 'ISE' });
            const { effects, actions$, mockConnectorService, mockErrorHelper } = await setup();
            (mockConnectorService.getConnector as Mock).mockReturnValue(throwError(() => errorResponse));

            actions$.next(loadConnectorEntity({ connectorId: 'connector-456' }));

            const result = await firstValueFrom(effects.loadConnectorEntity$);
            expect(result).toEqual(loadConnectorEntityFailure({ error: 'Error message' }));
            expect(mockErrorHelper.getErrorString).toHaveBeenCalledWith(errorResponse);
        });
    });

    describe('troubleshootingTransitions$', () => {
        function troubleshootingEntity(): ConnectorEntity {
            const entity = createMockConnectorEntity();
            return { ...entity, component: { ...entity.component, state: 'TROUBLESHOOTING' } };
        }

        async function emittedFor(options: SetupOptions): Promise<Action[]> {
            const { effects, actions$ } = await setup(options);
            const emitted: Action[] = [];
            const subscription = effects.troubleshootingTransitions$.subscribe((action) => emitted.push(action));
            actions$.next(loadConnectorEntitySuccess({ connectorEntity: createMockConnectorEntity() }));
            subscription.unsubscribe();
            return emitted;
        }

        it('enables canvas editing when the connector is in troubleshooting', async () => {
            const emitted = await emittedFor({
                existingConnectorEntity: troubleshootingEntity(),
                canvasCanEdit: false
            });

            expect(emitted).toEqual([
                setConfiguration({ configuration: { features: { canEdit: true, canSelect: true } } })
            ]);
        });

        it('disables canvas editing when the connector is not in troubleshooting', async () => {
            const emitted = await emittedFor({
                existingConnectorEntity: createMockConnectorEntity(),
                canvasCanEdit: true
            });

            expect(emitted).toEqual([
                setConfiguration({ configuration: { features: { canEdit: false, canSelect: true } } })
            ]);
        });

        it('does not dispatch when canvas editing already matches the connector state', async () => {
            const emitted = await emittedFor({ existingConnectorEntity: troubleshootingEntity(), canvasCanEdit: true });

            expect(emitted).toEqual([]);
        });

        it('does not dispatch when no connector entity is retained', async () => {
            const emitted = await emittedFor({ existingConnectorEntity: null, canvasCanEdit: true });

            expect(emitted).toEqual([]);
        });

        it('keeps canvas editing disabled in troubleshooting when the flow is not writable', async () => {
            const emitted = await emittedFor({
                existingConnectorEntity: troubleshootingEntity(),
                canvasPermissions: { canRead: true, canWrite: false },
                canvasCanEdit: false
            });

            expect(emitted).toEqual([]);
        });

        it('disables canvas editing in troubleshooting when write permission is not yet known', async () => {
            const emitted = await emittedFor({
                existingConnectorEntity: troubleshootingEntity(),
                canvasPermissions: null,
                canvasCanEdit: true
            });

            expect(emitted).toEqual([
                setConfiguration({ configuration: { features: { canEdit: false, canSelect: true } } })
            ]);
        });

        it('enables canvas editing when the flow load delivers write permission', async () => {
            const { effects, actions$ } = await setup({
                existingConnectorEntity: troubleshootingEntity(),
                canvasCanEdit: false
            });
            const emitted: Action[] = [];
            const subscription = effects.troubleshootingTransitions$.subscribe((action) => emitted.push(action));
            actions$.next({ type: ConnectorCanvasActions.loadConnectorFlowSuccess.type });
            subscription.unsubscribe();

            expect(emitted).toEqual([
                setConfiguration({ configuration: { features: { canEdit: true, canSelect: true } } })
            ]);
        });
    });

    describe('troubleshootingExit$', () => {
        const exitMessage = 'The troubleshooting session has ended. The flow was refreshed.';

        function withState(state: string, id = 'connector-123'): ConnectorEntity {
            const entity = createMockConnectorEntity({ id });
            return { ...entity, component: { ...entity.component, state } };
        }

        async function observe(options: SetupOptions = {}) {
            const context = await setup({
                connectorIdFromRoute: 'connector-123',
                processGroupIdFromRoute: 'pg-123',
                ...options
            });
            const emitted: Action[] = [];
            const subscription = context.effects.troubleshootingExit$.subscribe((action) => emitted.push(action));
            const loadEntity = (connectorEntity: ConnectorEntity) => {
                context.store.overrideSelector(selectConnectorCanvasEntity, connectorEntity);
                context.store.refreshState();
                context.actions$.next(loadConnectorEntitySuccess({ connectorEntity }));
            };
            return { ...context, emitted, subscription, loadEntity };
        }

        it('reloads the flow authoritatively and shows the exit notice when the connector leaves troubleshooting', async () => {
            const { emitted, subscription, loadEntity, mockSnackBar } = await observe();

            loadEntity(withState('TROUBLESHOOTING'));
            loadEntity(withState('STOPPED'));

            expect(emitted).toEqual([
                ConnectorCanvasActions.markAuthoritativeSnapshotPending(),
                ConnectorCanvasActions.loadConnectorFlow({ connectorId: 'connector-123', processGroupId: 'pg-123' })
            ]);
            expect(mockSnackBar.open).toHaveBeenCalledTimes(1);
            expect(mockSnackBar.open).toHaveBeenCalledWith(exitMessage, 'Dismiss');
            subscription.unsubscribe();
        });

        it('dismisses the exit notice when the connector enters troubleshooting again', async () => {
            const { emitted, subscription, loadEntity, mockSnackBarRef } = await observe();

            loadEntity(withState('TROUBLESHOOTING'));
            loadEntity(withState('STOPPED'));
            loadEntity(withState('TROUBLESHOOTING'));

            expect(mockSnackBarRef.dismiss).toHaveBeenCalledTimes(1);
            expect(emitted).toEqual([
                ConnectorCanvasActions.markAuthoritativeSnapshotPending(),
                ConnectorCanvasActions.loadConnectorFlow({ connectorId: 'connector-123', processGroupId: 'pg-123' })
            ]);
            subscription.unsubscribe();
        });

        it('reloads the flow authoritatively on each exit when troubleshooting is entered again', async () => {
            const { emitted, subscription, loadEntity, mockSnackBar } = await observe();

            loadEntity(withState('TROUBLESHOOTING'));
            loadEntity(withState('STOPPED'));
            loadEntity(withState('TROUBLESHOOTING'));
            loadEntity(withState('STOPPED'));

            const exitActions = [
                ConnectorCanvasActions.markAuthoritativeSnapshotPending(),
                ConnectorCanvasActions.loadConnectorFlow({ connectorId: 'connector-123', processGroupId: 'pg-123' })
            ];
            expect(emitted).toEqual([...exitActions, ...exitActions]);
            expect(mockSnackBar.open).toHaveBeenCalledTimes(2);
            subscription.unsubscribe();
        });

        it('does nothing on the first load, while the state is unchanged, or on a change of connector', async () => {
            const { emitted, subscription, loadEntity, mockSnackBar } = await observe();

            loadEntity(withState('STOPPED'));
            loadEntity(withState('STOPPED'));
            loadEntity(withState('TROUBLESHOOTING', 'connector-456'));
            loadEntity(withState('STOPPED'));

            expect(emitted).toEqual([]);
            expect(mockSnackBar.open).not.toHaveBeenCalled();
            subscription.unsubscribe();
        });

        it('does nothing on exit when the route has no process group', async () => {
            const { emitted, subscription, loadEntity, mockSnackBar } = await observe({
                processGroupIdFromRoute: null
            });

            loadEntity(withState('TROUBLESHOOTING'));
            loadEntity(withState('STOPPED'));

            expect(emitted).toEqual([]);
            expect(mockSnackBar.open).not.toHaveBeenCalled();
            subscription.unsubscribe();
        });
    });

    describe('stopRemoteProcessGroupRefreshOutsideTroubleshooting$', () => {
        const refreshRpgDetails = {
            request: { connectorId: 'connector-123', processGroupId: 'pg-123', id: 'rpg-1', refreshTimestamp: 'T1' },
            polling: true
        };

        function withState(state: ConnectorEntity['component']['state']): ConnectorEntity {
            const entity = createMockConnectorEntity();
            return { ...entity, component: { ...entity.component, state } };
        }

        async function emittedFor(options: SetupOptions, action: Action): Promise<Action[]> {
            const { effects, actions$ } = await setup(options);
            const emitted: Action[] = [];
            const subscription = effects.stopRemoteProcessGroupRefreshOutsideTroubleshooting$.subscribe(
                (emittedAction) => emitted.push(emittedAction)
            );
            actions$.next(action);
            subscription.unsubscribe();
            return emitted;
        }

        it.each([
            ['the entity reloads', loadConnectorEntitySuccess({ connectorEntity: createMockConnectorEntity() })],
            ['the connector starts', startConnectorSuccess({ connector: createMockConnectorEntity() })],
            ['the connector stops', stopConnectorSuccess({ connector: createMockConnectorEntity() })],
            ['the connector drains', drainConnectorSuccess({ connector: createMockConnectorEntity() })],
            ['a drain is cancelled', cancelConnectorDrainSuccess({ connector: createMockConnectorEntity() })]
        ])('stops the refresh when %s outside troubleshooting', async (_label, action) => {
            const emitted = await emittedFor(
                { existingConnectorEntity: withState('RUNNING'), refreshRpgDetails },
                action
            );

            expect(emitted).toEqual([ConnectorCanvasActions.stopRemoteProcessGroupPolling()]);
        });

        it('keeps the refresh while the connector is in troubleshooting', async () => {
            const emitted = await emittedFor(
                { existingConnectorEntity: withState('TROUBLESHOOTING'), refreshRpgDetails },
                loadConnectorEntitySuccess({ connectorEntity: withState('TROUBLESHOOTING') })
            );

            expect(emitted).toEqual([]);
        });

        it('does nothing without an active refresh', async () => {
            const emitted = await emittedFor(
                { existingConnectorEntity: withState('RUNNING'), refreshRpgDetails: null },
                loadConnectorEntitySuccess({ connectorEntity: withState('RUNNING') })
            );

            expect(emitted).toEqual([]);
        });
    });

    describe('promptDrainConnector$', () => {
        it('should open a confirmation dialog and dispatch drainConnector on confirmation', () =>
            new Promise<void>((resolve) => {
                setup().then(({ effects, actions$, mockDialog }) => {
                    const mockDialogRef = createMockDialogRef({ yes: of(true) });
                    mockDialog.open.mockReturnValue(mockDialogRef);
                    const store = (effects as unknown as { store: { dispatch: (a: Action) => void } }).store;
                    const dispatchSpy = vi.spyOn(store, 'dispatch');

                    const entity = createMockConnectorEntity();
                    actions$.next(promptDrainConnector({ connector: entity }));

                    effects.promptDrainConnector$.subscribe(() => {
                        expect(mockDialog.open).toHaveBeenCalledWith(
                            YesNoDialog,
                            expect.objectContaining({
                                data: expect.objectContaining({
                                    title: 'Drain Connector',
                                    message: expect.stringContaining(
                                        "Are you sure you want to drain connector 'Test Connector'"
                                    )
                                })
                            })
                        );
                        expect(dispatchSpy).toHaveBeenCalledWith(drainConnector({ connector: entity }));
                        resolve();
                    });
                });
            }));
    });

    describe('drainConnector$', () => {
        it('should dispatch drainConnectorSuccess when drain succeeds', async () => {
            const refreshed = createMockConnectorEntity();
            const { effects, actions$, mockConnectorService } = await setup();
            (mockConnectorService.drainConnector as Mock).mockReturnValue(of(refreshed));

            actions$.next(drainConnector({ connector: createMockConnectorEntity() }));

            const result = await firstValueFrom(effects.drainConnector$);
            expect(result).toEqual(drainConnectorSuccess({ connector: refreshed }));
        });

        it('should dispatch connectorActionApiError when drain errors', async () => {
            const errorResponse = new HttpErrorResponse({ error: 'Error', status: 500, statusText: 'ISE' });
            const { effects, actions$, mockConnectorService } = await setup();
            (mockConnectorService.drainConnector as Mock).mockReturnValue(throwError(() => errorResponse));

            actions$.next(drainConnector({ connector: createMockConnectorEntity() }));

            const result = await firstValueFrom(effects.drainConnector$);
            expect(result).toEqual(connectorActionApiError({ error: 'Error message' }));
        });
    });

    describe('cancelConnectorDrain$', () => {
        it('should dispatch cancelConnectorDrainSuccess when cancel succeeds', async () => {
            const refreshed = createMockConnectorEntity();
            const { effects, actions$, mockConnectorService } = await setup();
            (mockConnectorService.cancelConnectorDrain as Mock).mockReturnValue(of(refreshed));

            actions$.next(cancelConnectorDrain({ connector: createMockConnectorEntity() }));

            const result = await firstValueFrom(effects.cancelConnectorDrain$);
            expect(result).toEqual(cancelConnectorDrainSuccess({ connector: refreshed }));
        });

        it('should dispatch connectorActionApiError when cancel errors', async () => {
            const errorResponse = new HttpErrorResponse({ error: 'Error', status: 500, statusText: 'ISE' });
            const { effects, actions$, mockConnectorService } = await setup();
            (mockConnectorService.cancelConnectorDrain as Mock).mockReturnValue(throwError(() => errorResponse));

            actions$.next(cancelConnectorDrain({ connector: createMockConnectorEntity() }));

            const result = await firstValueFrom(effects.cancelConnectorDrain$);
            expect(result).toEqual(connectorActionApiError({ error: 'Error message' }));
        });
    });

    describe('startConnector$', () => {
        it('should dispatch startConnectorSuccess when start succeeds', async () => {
            const refreshed = createMockConnectorEntity();
            const { effects, actions$, mockConnectorService } = await setup();
            (mockConnectorService.updateConnectorRunStatus as Mock).mockReturnValue(of(refreshed));

            const request = createMockConnectorEntity();
            actions$.next(startConnector({ connector: request }));

            const result = await firstValueFrom(effects.startConnector$);
            expect(result).toEqual(startConnectorSuccess({ connector: refreshed }));
            expect(mockConnectorService.updateConnectorRunStatus).toHaveBeenCalledWith(request, 'RUNNING');
        });

        it('should dispatch connectorActionApiError when start errors', async () => {
            const errorResponse = new HttpErrorResponse({ error: 'Error', status: 500, statusText: 'ISE' });
            const { effects, actions$, mockConnectorService } = await setup();
            (mockConnectorService.updateConnectorRunStatus as Mock).mockReturnValue(throwError(() => errorResponse));

            actions$.next(startConnector({ connector: createMockConnectorEntity() }));

            const result = await firstValueFrom(effects.startConnector$);
            expect(result).toEqual(connectorActionApiError({ error: 'Error message' }));
        });
    });

    describe('stopConnector$', () => {
        it('should dispatch stopConnectorSuccess when stop succeeds', async () => {
            const refreshed = createMockConnectorEntity();
            const { effects, actions$, mockConnectorService } = await setup();
            (mockConnectorService.updateConnectorRunStatus as Mock).mockReturnValue(of(refreshed));

            const request = createMockConnectorEntity();
            actions$.next(stopConnector({ connector: request }));

            const result = await firstValueFrom(effects.stopConnector$);
            expect(result).toEqual(stopConnectorSuccess({ connector: refreshed }));
            expect(mockConnectorService.updateConnectorRunStatus).toHaveBeenCalledWith(request, 'STOPPED');
        });

        it('should dispatch connectorActionApiError when stop errors', async () => {
            const errorResponse = new HttpErrorResponse({ error: 'Error', status: 500, statusText: 'ISE' });
            const { effects, actions$, mockConnectorService } = await setup();
            (mockConnectorService.updateConnectorRunStatus as Mock).mockReturnValue(throwError(() => errorResponse));

            actions$.next(stopConnector({ connector: createMockConnectorEntity() }));

            const result = await firstValueFrom(effects.stopConnector$);
            expect(result).toEqual(connectorActionApiError({ error: 'Error message' }));
        });
    });

    describe('refreshAfterAction$', () => {
        it('should dispatch loadConnectorEntity on drainConnectorSuccess when connectorId is in route', async () => {
            const { effects, actions$ } = await setup({ connectorIdFromRoute: 'connector-789' });

            actions$.next(drainConnectorSuccess({ connector: createMockConnectorEntity() }));

            const result = await firstValueFrom(effects.refreshAfterAction$);
            expect(result).toEqual(loadConnectorEntity({ connectorId: 'connector-789' }));
        });

        it('should dispatch loadConnectorEntity on cancelConnectorDrainSuccess when connectorId is in route', async () => {
            const { effects, actions$ } = await setup({ connectorIdFromRoute: 'connector-789' });

            actions$.next(cancelConnectorDrainSuccess({ connector: createMockConnectorEntity() }));

            const result = await firstValueFrom(effects.refreshAfterAction$);
            expect(result).toEqual(loadConnectorEntity({ connectorId: 'connector-789' }));
        });

        it('should dispatch loadConnectorEntity on startConnectorSuccess when connectorId is in route', async () => {
            const { effects, actions$ } = await setup({ connectorIdFromRoute: 'connector-789' });

            actions$.next(startConnectorSuccess({ connector: createMockConnectorEntity() }));

            const result = await firstValueFrom(effects.refreshAfterAction$);
            expect(result).toEqual(loadConnectorEntity({ connectorId: 'connector-789' }));
        });

        it('should dispatch loadConnectorEntity on stopConnectorSuccess when connectorId is in route', async () => {
            const { effects, actions$ } = await setup({ connectorIdFromRoute: 'connector-789' });

            actions$.next(stopConnectorSuccess({ connector: createMockConnectorEntity() }));

            const result = await firstValueFrom(effects.refreshAfterAction$);
            expect(result).toEqual(loadConnectorEntity({ connectorId: 'connector-789' }));
        });

        it('should not dispatch when no connectorId in route', () =>
            new Promise<void>((resolve) => {
                setup({ connectorIdFromRoute: null }).then(({ effects, actions$ }) => {
                    let emissionCount = 0;
                    const subscription = effects.refreshAfterAction$.subscribe(() => {
                        emissionCount++;
                    });

                    actions$.next(drainConnectorSuccess({ connector: createMockConnectorEntity() }));

                    queueMicrotask(() => {
                        expect(emissionCount).toBe(0);
                        subscription.unsubscribe();
                        resolve();
                    });
                });
            }));
    });

    describe('connectorActionApiError$', () => {
        it('should dispatch addBannerError with CONNECTOR_CANVAS context', async () => {
            const { effects, actions$ } = await setup();

            actions$.next(connectorActionApiError({ error: 'boom' }));

            const result = await firstValueFrom(effects.connectorActionApiError$);
            expect(result).toEqual(
                ErrorActions.addBannerError({
                    errorContext: { errors: ['boom'], context: ErrorContextKey.CONNECTOR_CANVAS }
                })
            );
        });
    });

    describe('clearCanvasErrorsOnAction$', () => {
        const actionFactories = [
            { name: 'drainConnector', factory: drainConnector },
            { name: 'cancelConnectorDrain', factory: cancelConnectorDrain },
            { name: 'startConnector', factory: startConnector },
            { name: 'stopConnector', factory: stopConnector }
        ];

        actionFactories.forEach(({ name, factory }) => {
            it(`should dispatch clearBannerErrors on ${name}`, async () => {
                const { effects, actions$ } = await setup();

                actions$.next(factory({ connector: createMockConnectorEntity() }));

                const result = await firstValueFrom(effects.clearCanvasErrorsOnAction$);
                expect(result).toEqual(ErrorActions.clearBannerErrors({ context: ErrorContextKey.CONNECTOR_CANVAS }));
            });
        });
    });
});
