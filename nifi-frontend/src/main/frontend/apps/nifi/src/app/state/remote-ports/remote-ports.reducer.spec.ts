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

import { HttpErrorResponse } from '@angular/common/http';
import { ComponentType, RemoteProcessGroupEntity, RemoteProcessGroupPortDTO } from '@nifi/shared';
import { initialRemotePortsState, RemotePort, RemotePortsState } from './index';
import { remotePortsReducer } from './remote-ports.reducer';
import {
    configureRemotePort,
    configureRemotePortFailure,
    configureRemotePortSuccess,
    loadRemotePorts,
    loadRemotePortsFailure,
    loadRemotePortsSuccess,
    resetRemotePortsState,
    updateRemotePortRunStatusSuccess
} from './remote-ports.actions';

describe('remotePortsReducer', () => {
    function createPort(overrides: Partial<RemotePort> = {}): RemotePort {
        return {
            id: 'port-1',
            groupId: 'rpg-1',
            name: 'Input',
            concurrentlySchedulableTaskCount: 1,
            transmitting: false,
            useCompression: false,
            exists: true,
            targetRunning: true,
            connected: true,
            batchSettings: { count: 1 },
            type: ComponentType.InputPort,
            ...overrides
        };
    }

    function createRpg(id = 'rpg-1'): RemoteProcessGroupEntity {
        return { id, revision: { version: 1 } } as RemoteProcessGroupEntity;
    }

    function setup(overrides: Partial<RemotePortsState> = {}) {
        const state: RemotePortsState = { ...initialRemotePortsState, ...overrides };
        return { state };
    }

    it('should start loading and keep data when reloading the same group', () => {
        const port = createPort();
        const { state } = setup({ rpgId: 'rpg-1', rpg: createRpg(), ports: [port], hasAttemptedLoad: true });

        const result = remotePortsReducer(state, loadRemotePorts({ request: { rpgId: 'rpg-1' } }));

        expect(result.status).toBe('loading');
        expect(result.ports).toEqual([port]);
        expect(result.hasAttemptedLoad).toBe(true);
    });

    it('should clear data when loading a different group', () => {
        const { state } = setup({ rpgId: 'rpg-1', rpg: createRpg(), ports: [createPort()], hasAttemptedLoad: true });

        const result = remotePortsReducer(state, loadRemotePorts({ request: { rpgId: 'rpg-2' } }));

        expect(result.rpgId).toBe('rpg-2');
        expect(result.rpg).toBeNull();
        expect(result.ports).toEqual([]);
        expect(result.hasAttemptedLoad).toBe(false);
    });

    it('should store a successful load for the current group', () => {
        const { state } = setup({ rpgId: 'rpg-1', status: 'loading' });
        const rpg = createRpg();
        const ports = [createPort()];

        const result = remotePortsReducer(
            state,
            loadRemotePortsSuccess({ response: { rpg, ports, loadedTimestamp: '10:00:00 UTC' } })
        );

        expect(result).toEqual({
            ...state,
            rpg,
            ports,
            loadedTimestamp: '10:00:00 UTC',
            status: 'success',
            hasAttemptedLoad: true
        });
    });

    it('should ignore a load response for another group', () => {
        const { state } = setup({ rpgId: 'rpg-2', status: 'loading' });

        const result = remotePortsReducer(
            state,
            loadRemotePortsSuccess({ response: { rpg: createRpg('rpg-1'), ports: [], loadedTimestamp: 'x' } })
        );

        expect(result).toBe(state);
    });

    it('should record a load failure for the current group', () => {
        const { state } = setup({ rpgId: 'rpg-1', status: 'loading' });

        const result = remotePortsReducer(
            state,
            loadRemotePortsFailure({
                failure: { rpgId: 'rpg-1', errorResponse: new HttpErrorResponse({ status: 500 }) }
            })
        );

        expect(result.status).toBe('error');
        expect(result.hasAttemptedLoad).toBe(true);
    });

    it('should mark saving while a configuration is in flight and clear it on failure', () => {
        const { state } = setup({ rpgId: 'rpg-1', rpg: createRpg() });

        const saving = remotePortsReducer(
            state,
            configureRemotePort({
                request: {
                    rpgId: 'rpg-1',
                    portType: ComponentType.InputPort,
                    configuration: {
                        id: 'port-1',
                        concurrentlySchedulableTaskCount: 2,
                        useCompression: true,
                        batchSettings: { count: 1 }
                    }
                }
            })
        );
        expect(saving.saving).toBe(true);

        const failed = remotePortsReducer(
            saving,
            configureRemotePortFailure({
                failure: { rpgId: 'rpg-1', portId: 'in-1', errorResponse: new HttpErrorResponse({ status: 409 }) }
            })
        );
        expect(failed.saving).toBe(false);
    });

    it('should not mark saving for a configuration whose Remote Process Group is not loaded', () => {
        const { state } = setup({ rpgId: 'rpg-1' });

        const result = remotePortsReducer(
            state,
            configureRemotePort({
                request: {
                    rpgId: 'rpg-1',
                    portType: ComponentType.InputPort,
                    configuration: {
                        id: 'port-1',
                        concurrentlySchedulableTaskCount: 2,
                        useCompression: true,
                        batchSettings: { count: 1 }
                    }
                }
            })
        );

        expect(result).toBe(state);
    });

    it('should patch the configured port and keep its type', () => {
        const untouched = createPort({ id: 'port-2', type: ComponentType.OutputPort });
        const { state } = setup({ rpgId: 'rpg-1', rpg: createRpg(), saving: true, ports: [createPort(), untouched] });
        const updated: RemoteProcessGroupPortDTO = {
            ...createPort(),
            concurrentlySchedulableTaskCount: 4,
            useCompression: true
        };

        const result = remotePortsReducer(
            state,
            configureRemotePortSuccess({
                response: { rpgId: 'rpg-1', portId: 'port-1', port: updated, revision: { version: 2 } }
            })
        );

        expect(result.saving).toBe(false);
        expect(result.rpg?.revision).toEqual({ version: 2 });
        expect(result.ports[0]).toEqual({ ...updated, type: ComponentType.InputPort });
        expect(result.ports[1]).toBe(untouched);
    });

    it('should leave ports unchanged when the response omits the port', () => {
        const port = createPort();
        const { state } = setup({ rpgId: 'rpg-1', saving: true, ports: [port] });

        const result = remotePortsReducer(
            state,
            configureRemotePortSuccess({
                response: { rpgId: 'rpg-1', portId: 'port-1', port: null, revision: { version: 2 } }
            })
        );

        expect(result.saving).toBe(false);
        expect(result.ports).toEqual([port]);
    });

    it('should apply the revision returned by a run status update', () => {
        const { state } = setup({ rpgId: 'rpg-1', rpg: createRpg() });

        const result = remotePortsReducer(
            state,
            updateRemotePortRunStatusSuccess({
                response: { rpgId: 'rpg-1', portId: 'port-1', port: null, revision: { version: 2 } }
            })
        );

        expect(result.rpg?.revision).toEqual({ version: 2 });
    });

    it('should patch the port returned by a run status update', () => {
        const untouched = createPort({ id: 'port-2' });
        const { state } = setup({ rpgId: 'rpg-1', rpg: createRpg(), ports: [createPort(), untouched] });
        const { type: _type, ...updated } = createPort({ transmitting: true });

        const result = remotePortsReducer(
            state,
            updateRemotePortRunStatusSuccess({
                response: { rpgId: 'rpg-1', portId: 'port-1', port: updated, revision: { version: 2 } }
            })
        );

        expect(result.ports[0]).toEqual(createPort({ transmitting: true }));
        expect(result.ports[1]).toBe(untouched);
    });

    it('should ignore a returned revision for another group', () => {
        const rpg = createRpg();
        const { state } = setup({ rpgId: 'rpg-1', rpg });

        const result = remotePortsReducer(
            state,
            updateRemotePortRunStatusSuccess({
                response: {
                    rpgId: 'rpg-2',
                    portId: 'port-1',
                    port: createPort({ transmitting: true }),
                    revision: { version: 2 }
                }
            })
        );

        expect(result.rpg).toBe(rpg);
        expect(result.ports).toBe(state.ports);
    });

    it('should reset to the initial state', () => {
        const { state } = setup({ rpgId: 'rpg-1', ports: [createPort()], saving: true });

        expect(remotePortsReducer(state, resetRemotePortsState())).toEqual(initialRemotePortsState);
    });
});
