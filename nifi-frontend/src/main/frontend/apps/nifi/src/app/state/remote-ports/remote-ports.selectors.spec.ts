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

import { ComponentType, RemoteProcessGroupEntity } from '@nifi/shared';
import { initialRemotePortsState, RemotePort, remotePortsFeatureKey, RemotePortsState } from './index';
import {
    selectRemotePort,
    selectRemotePorts,
    selectRemotePortsLoadedTimestamp,
    selectRemotePortsRpg,
    selectRemotePortsSaving,
    selectRemotePortsStatus
} from './remote-ports.selectors';

describe('remote-ports selectors', () => {
    function setup() {
        const port: RemotePort = {
            id: 'port-1',
            groupId: 'rpg-1',
            concurrentlySchedulableTaskCount: 1,
            transmitting: false,
            useCompression: false,
            exists: true,
            targetRunning: true,
            connected: true,
            batchSettings: { count: 1 },
            type: ComponentType.OutputPort
        };
        const rpg = { id: 'rpg-1', revision: { version: 2 } } as RemoteProcessGroupEntity;
        const remotePortsState: RemotePortsState = {
            ...initialRemotePortsState,
            rpgId: 'rpg-1',
            rpg,
            ports: [port],
            loadedTimestamp: '10:00:00 UTC',
            status: 'success',
            saving: true
        };
        const rootState = { [remotePortsFeatureKey]: remotePortsState };
        return { port, rpg, rootState };
    }

    it('should select the slice fields', () => {
        const { port, rpg, rootState } = setup();

        expect(selectRemotePorts(rootState)).toEqual([port]);
        expect(selectRemotePortsRpg(rootState)).toBe(rpg);
        expect(selectRemotePortsSaving(rootState)).toBe(true);
        expect(selectRemotePortsLoadedTimestamp(rootState)).toBe('10:00:00 UTC');
        expect(selectRemotePortsStatus(rootState)).toBe('success');
    });

    it('should select a port by id', () => {
        const { port, rootState } = setup();

        expect(selectRemotePort('port-1')(rootState)).toBe(port);
        expect(selectRemotePort('missing')(rootState)).toBeNull();
    });
});
