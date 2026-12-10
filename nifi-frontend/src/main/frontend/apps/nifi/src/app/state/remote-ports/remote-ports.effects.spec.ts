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
import { provideMockActions } from '@ngrx/effects/testing';
import { MockStore, provideMockStore } from '@ngrx/store/testing';
import { Action } from '@ngrx/store';
import { firstValueFrom, of, ReplaySubject, Subject, take, throwError, toArray } from 'rxjs';
import {
    ComponentType,
    RemoteProcessGroupEntity,
    RemoteProcessGroupPortDTO,
    RemoteProcessGroupPortEntity
} from '@nifi/shared';
import { RemotePortsEffects } from './remote-ports.effects';
import * as RemotePortsActions from './remote-ports.actions';
import { selectRemotePortsRpg } from './remote-ports.selectors';
import { RemoteProcessGroupPortService } from '../../service/remote-process-group-port.service';
import { Client } from '../../service/client.service';
import { ClusterConnectionService } from '../../service/cluster-connection.service';
import { selectTimeOffset } from '../flow-configuration/flow-configuration.selectors';
import { selectAbout } from '../about/about.selectors';

describe('RemotePortsEffects', () => {
    function createPortDto(id: string): RemoteProcessGroupPortDTO {
        return {
            id,
            groupId: 'rpg-1',
            concurrentlySchedulableTaskCount: 1,
            transmitting: false,
            useCompression: false,
            exists: true,
            targetRunning: true,
            connected: true,
            batchSettings: { count: 1 }
        };
    }

    function createRpg(id = 'rpg-1'): RemoteProcessGroupEntity {
        return {
            id,
            revision: { version: 3 },
            component: {
                contents: {
                    inputPorts: [createPortDto('in-1')],
                    outputPorts: [createPortDto('out-1')]
                }
            }
        } as RemoteProcessGroupEntity;
    }

    interface SetupOptions {
        rpg?: RemoteProcessGroupEntity | null;
    }

    function setup({ rpg = createRpg() }: SetupOptions = {}) {
        const actions$ = new ReplaySubject<Action>(1);
        const service = {
            updateRemotePort: vi.fn(),
            updateRemotePortRunStatus: vi.fn()
        };

        TestBed.configureTestingModule({
            providers: [
                RemotePortsEffects,
                provideMockActions(() => actions$),
                provideMockStore({
                    selectors: [
                        { selector: selectRemotePortsRpg, value: rpg },
                        { selector: selectTimeOffset, value: undefined },
                        { selector: selectAbout, value: { timezone: 'UTC' } }
                    ]
                }),
                { provide: RemoteProcessGroupPortService, useValue: service },
                {
                    provide: Client,
                    useValue: {
                        getClientId: () => 'client-1',
                        getRevision: (entity: RemoteProcessGroupEntity) => ({
                            clientId: 'client-1',
                            version: entity.revision.version
                        })
                    }
                },
                { provide: ClusterConnectionService, useValue: { isDisconnectionAcknowledged: () => false } }
            ]
        });

        const effects = TestBed.inject(RemotePortsEffects);
        const store = TestBed.inject(MockStore);
        return { actions$, effects, service, store };
    }

    describe('remoteProcessGroupLoaded$', () => {
        it('should merge input and output ports with their type', async () => {
            const { actions$, effects } = setup();
            const rpg = createRpg();

            actions$.next(RemotePortsActions.remoteProcessGroupLoaded({ response: { rpg } }));
            const result = await firstValueFrom(effects.remoteProcessGroupLoaded$);

            expect(result.type).toBe(RemotePortsActions.loadRemotePortsSuccess.type);
            const response = (result as ReturnType<typeof RemotePortsActions.loadRemotePortsSuccess>).response;
            expect(response.rpg).toBe(rpg);
            expect(response.ports.map((port) => [port.id, port.type])).toEqual([
                ['in-1', ComponentType.InputPort],
                ['out-1', ComponentType.OutputPort]
            ]);
            expect(response.loadedTimestamp).toMatch(/^\d{2}:\d{2}:\d{2} UTC$/);
        });
    });

    describe('configureRemotePort$', () => {
        const configuration = {
            id: 'in-1',
            concurrentlySchedulableTaskCount: 2,
            useCompression: true,
            batchSettings: { count: 5, size: '1 MB', duration: '1 sec' }
        };

        it('should send the loaded group revision and emit the updated port', async () => {
            const { actions$, effects, service } = setup();
            const updated = { ...createPortDto('in-1'), concurrentlySchedulableTaskCount: 2 };
            service.updateRemotePort.mockReturnValue(of({ revision: { version: 4 }, remoteProcessGroupPort: updated }));

            actions$.next(
                RemotePortsActions.configureRemotePort({
                    request: { rpgId: 'rpg-1', portType: ComponentType.InputPort, configuration }
                })
            );
            const result = await firstValueFrom(effects.configureRemotePort$);

            expect(service.updateRemotePort).toHaveBeenCalledWith('rpg-1', ComponentType.InputPort, 'in-1', {
                revision: { clientId: 'client-1', version: 3 },
                disconnectedNodeAcknowledged: false,
                remoteProcessGroupPort: configuration
            });
            expect(result).toEqual(
                RemotePortsActions.configureRemotePortSuccess({
                    response: { rpgId: 'rpg-1', portId: 'in-1', port: updated, revision: { version: 4 } }
                })
            );
        });

        it('should emit a null port when the response omits it', async () => {
            const { actions$, effects, service } = setup();
            service.updateRemotePort.mockReturnValue(of({ revision: { version: 4 } }));

            actions$.next(
                RemotePortsActions.configureRemotePort({
                    request: { rpgId: 'rpg-1', portType: ComponentType.InputPort, configuration }
                })
            );
            const result = await firstValueFrom(effects.configureRemotePort$);

            expect(result).toEqual(
                RemotePortsActions.configureRemotePortSuccess({
                    response: { rpgId: 'rpg-1', portId: 'in-1', port: null, revision: { version: 4 } }
                })
            );
        });

        it.each([
            ['another group is loaded', createRpg('rpg-other')],
            ['no group is loaded', null]
        ])('should not send a request when %s', (_label, rpg) => {
            const { actions$, effects, service } = setup({ rpg });
            const emitted: Action[] = [];
            effects.configureRemotePort$.subscribe((action) => emitted.push(action));

            actions$.next(
                RemotePortsActions.configureRemotePort({
                    request: { rpgId: 'rpg-1', portType: ComponentType.InputPort, configuration }
                })
            );

            expect(service.updateRemotePort).not.toHaveBeenCalled();
            expect(emitted).toEqual([]);
        });

        it('should drop an in-flight request when the state is reset', () => {
            const { actions$, effects, service } = setup();
            const pending = new Subject<RemoteProcessGroupPortEntity>();
            service.updateRemotePort.mockReturnValue(pending);
            const emitted: Action[] = [];
            effects.configureRemotePort$.subscribe((action) => emitted.push(action));

            actions$.next(
                RemotePortsActions.configureRemotePort({
                    request: { rpgId: 'rpg-1', portType: ComponentType.InputPort, configuration }
                })
            );
            actions$.next(RemotePortsActions.resetRemotePortsState());
            pending.next({ revision: { version: 4 } });

            expect(emitted).toEqual([]);
        });

        it('should emit a failure', async () => {
            const { actions$, effects, service } = setup();
            const errorResponse = new HttpErrorResponse({ status: 409 });
            service.updateRemotePort.mockReturnValue(throwError(() => errorResponse));

            actions$.next(
                RemotePortsActions.configureRemotePort({
                    request: { rpgId: 'rpg-1', portType: ComponentType.InputPort, configuration }
                })
            );
            const result = await firstValueFrom(effects.configureRemotePort$);

            expect(result).toEqual(
                RemotePortsActions.configureRemotePortFailure({
                    failure: { rpgId: 'rpg-1', portId: 'in-1', errorResponse }
                })
            );
        });
    });

    describe('updateRemotePortRunStatus$', () => {
        it('should emit the updated port and revision, then reload the group', async () => {
            const { actions$, effects, service } = setup();
            const updated = { ...createPortDto('out-1'), transmitting: true };
            service.updateRemotePortRunStatus.mockReturnValue(
                of({ revision: { version: 4 }, remoteProcessGroupPort: updated })
            );

            actions$.next(
                RemotePortsActions.updateRemotePortRunStatus({
                    request: {
                        rpgId: 'rpg-1',
                        portId: 'out-1',
                        portType: ComponentType.OutputPort,
                        state: 'TRANSMITTING'
                    }
                })
            );
            const result = await firstValueFrom(effects.updateRemotePortRunStatus$.pipe(take(2), toArray()));

            expect(service.updateRemotePortRunStatus).toHaveBeenCalledWith('rpg-1', ComponentType.OutputPort, 'out-1', {
                revision: { clientId: 'client-1', version: 3 },
                disconnectedNodeAcknowledged: false,
                state: 'TRANSMITTING'
            });
            expect(result).toEqual([
                RemotePortsActions.updateRemotePortRunStatusSuccess({
                    response: { rpgId: 'rpg-1', portId: 'out-1', port: updated, revision: { version: 4 } }
                }),
                RemotePortsActions.loadRemotePorts({ request: { rpgId: 'rpg-1' } })
            ]);
        });

        it('should apply toggles one at a time, reading the revision when each starts', () => {
            const { actions$, effects, service, store } = setup();
            const first = new Subject<RemoteProcessGroupPortEntity>();
            service.updateRemotePortRunStatus
                .mockReturnValueOnce(first)
                .mockReturnValueOnce(of({ revision: { version: 5 } }));
            effects.updateRemotePortRunStatus$.subscribe();

            actions$.next(
                RemotePortsActions.updateRemotePortRunStatus({
                    request: {
                        rpgId: 'rpg-1',
                        portId: 'in-1',
                        portType: ComponentType.InputPort,
                        state: 'TRANSMITTING'
                    }
                })
            );
            actions$.next(
                RemotePortsActions.updateRemotePortRunStatus({
                    request: {
                        rpgId: 'rpg-1',
                        portId: 'out-1',
                        portType: ComponentType.OutputPort,
                        state: 'TRANSMITTING'
                    }
                })
            );

            expect(service.updateRemotePortRunStatus).toHaveBeenCalledTimes(1);

            store.overrideSelector(selectRemotePortsRpg, { ...createRpg(), revision: { version: 4 } });
            store.refreshState();
            first.next({ revision: { version: 4 } });
            first.complete();

            expect(service.updateRemotePortRunStatus).toHaveBeenCalledTimes(2);
            expect(service.updateRemotePortRunStatus.mock.calls[1][3].revision).toEqual({
                clientId: 'client-1',
                version: 4
            });
        });

        it('should drop an in-flight toggle when the state is reset', () => {
            const { actions$, effects, service } = setup();
            const pending = new Subject<RemoteProcessGroupPortEntity>();
            service.updateRemotePortRunStatus.mockReturnValue(pending);
            const emitted: Action[] = [];
            effects.updateRemotePortRunStatus$.subscribe((action) => emitted.push(action));

            actions$.next(
                RemotePortsActions.updateRemotePortRunStatus({
                    request: { rpgId: 'rpg-1', portId: 'in-1', portType: ComponentType.InputPort, state: 'STOPPED' }
                })
            );
            actions$.next(RemotePortsActions.resetRemotePortsState());
            pending.next({ revision: { version: 4 } });

            expect(emitted).toEqual([]);
        });

        it('should not send a queued toggle once its group is no longer loaded', () => {
            const { actions$, effects, service, store } = setup();
            const first = new Subject<RemoteProcessGroupPortEntity>();
            service.updateRemotePortRunStatus.mockReturnValue(first);
            effects.updateRemotePortRunStatus$.subscribe();

            actions$.next(
                RemotePortsActions.updateRemotePortRunStatus({
                    request: {
                        rpgId: 'rpg-1',
                        portId: 'in-1',
                        portType: ComponentType.InputPort,
                        state: 'TRANSMITTING'
                    }
                })
            );
            actions$.next(
                RemotePortsActions.updateRemotePortRunStatus({
                    request: {
                        rpgId: 'rpg-1',
                        portId: 'out-1',
                        portType: ComponentType.OutputPort,
                        state: 'TRANSMITTING'
                    }
                })
            );
            store.overrideSelector(selectRemotePortsRpg, null);
            store.refreshState();
            first.next({ revision: { version: 4 } });
            first.complete();

            expect(service.updateRemotePortRunStatus).toHaveBeenCalledTimes(1);
        });

        it('should emit a failure', async () => {
            const { actions$, effects, service } = setup();
            const errorResponse = new HttpErrorResponse({ status: 409 });
            service.updateRemotePortRunStatus.mockReturnValue(throwError(() => errorResponse));

            actions$.next(
                RemotePortsActions.updateRemotePortRunStatus({
                    request: { rpgId: 'rpg-1', portId: 'out-1', portType: ComponentType.OutputPort, state: 'STOPPED' }
                })
            );
            const result = await firstValueFrom(effects.updateRemotePortRunStatus$);

            expect(result).toEqual(
                RemotePortsActions.updateRemotePortRunStatusFailure({ failure: { rpgId: 'rpg-1', errorResponse } })
            );
        });
    });
});
