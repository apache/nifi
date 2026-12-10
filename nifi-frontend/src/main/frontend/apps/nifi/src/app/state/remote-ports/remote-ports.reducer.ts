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
import { RemoteProcessGroupPortDTO, Revision } from '@nifi/shared';
import { initialRemotePortsState, RemotePortsState } from './index';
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

/**
 * Port writes return the Remote Process Group's new revision. Applying it keeps a follow-up write valid before the
 * reload that refreshes the rest of the group lands.
 */
function withRevision(state: RemotePortsState, rpgId: string, revision: Revision): RemotePortsState['rpg'] {
    if (state.rpgId !== rpgId || state.rpg === null) {
        return state.rpg;
    }

    return { ...state.rpg, revision };
}

function withPort(
    state: RemotePortsState,
    rpgId: string,
    portId: string,
    updatedPort: RemoteProcessGroupPortDTO | null
): RemotePortsState['ports'] {
    if (state.rpgId !== rpgId || updatedPort === null) {
        return state.ports;
    }

    return state.ports.map((port) => (port.id === portId ? { ...port, ...updatedPort, type: port.type } : port));
}

export const remotePortsReducer = createReducer(
    initialRemotePortsState,

    on(loadRemotePorts, (state, { request }) => {
        const scopeChanged = state.rpgId !== request.rpgId;
        return {
            ...state,
            rpgId: request.rpgId,
            rpg: scopeChanged ? null : state.rpg,
            ports: scopeChanged ? [] : state.ports,
            hasAttemptedLoad: scopeChanged ? false : state.hasAttemptedLoad,
            status: 'loading' as const
        };
    }),

    on(loadRemotePortsSuccess, (state, { response }) => {
        if (state.rpgId !== response.rpg.id) {
            return state;
        }

        return {
            ...state,
            rpg: response.rpg,
            ports: response.ports,
            loadedTimestamp: response.loadedTimestamp,
            status: 'success' as const,
            hasAttemptedLoad: true
        };
    }),

    on(loadRemotePortsFailure, (state, { failure }) => {
        if (state.rpgId !== failure.rpgId) {
            return state;
        }

        return {
            ...state,
            status: 'error' as const,
            hasAttemptedLoad: true
        };
    }),

    on(configureRemotePort, (state, { request }) =>
        state.rpg?.id === request.rpgId ? { ...state, saving: true } : state
    ),

    on(configureRemotePortSuccess, (state, { response }) => ({
        ...state,
        rpg: withRevision(state, response.rpgId, response.revision),
        ports: withPort(state, response.rpgId, response.portId, response.port),
        saving: false
    })),

    on(configureRemotePortFailure, (state) => ({
        ...state,
        saving: false
    })),

    on(updateRemotePortRunStatusSuccess, (state, { response }) => ({
        ...state,
        rpg: withRevision(state, response.rpgId, response.revision),
        ports: withPort(state, response.rpgId, response.portId, response.port)
    })),

    on(resetRemotePortsState, () => initialRemotePortsState)
);
