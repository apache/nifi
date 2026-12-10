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
import { RemoteProcessGroupEntity, RemoteProcessGroupPortDTO, Revision } from '@nifi/shared';
import {
    RemotePortConfiguration,
    RemotePortRunStatus,
    RemotePortType
} from '../../service/remote-process-group-port.service';

/**
 * Remote Ports State
 *
 * Holds the remote input and output ports of a single Remote Process Group. The slice is page-agnostic: every action
 * carries the identifiers it needs, and failures are only emitted so each hosting page decides how to present them.
 */
export const remotePortsFeatureKey = 'remotePorts';

export type RemotePort = RemoteProcessGroupPortDTO & { type: RemotePortType };

/**
 * A remote port can be configured only while it still exists on the remote instance, has a connection, and is not
 * transmitting.
 */
export function isRemotePortConfigurable(port: RemotePort): boolean {
    return port.exists && port.connected && !port.transmitting;
}

export interface LoadRemotePortsRequest {
    rpgId: string;
}

export interface LoadRemotePortsResponse {
    rpg: RemoteProcessGroupEntity;
    ports: RemotePort[];
    loadedTimestamp: string;
}

export interface ConfigureRemotePortRequest {
    rpgId: string;
    portType: RemotePortType;
    configuration: RemotePortConfiguration;
}

export interface RemoteProcessGroupLoaded {
    rpg: RemoteProcessGroupEntity;
}

export interface ConfigureRemotePortSuccess {
    rpgId: string;
    portId: string;
    port: RemoteProcessGroupPortDTO | null;
    revision: Revision;
}

export interface UpdateRemotePortRunStatusRequest {
    rpgId: string;
    portId: string;
    portType: RemotePortType;
    state: RemotePortRunStatus;
}

export interface UpdateRemotePortRunStatusSuccess {
    rpgId: string;
    portId: string;
    port: RemoteProcessGroupPortDTO | null;
    revision: Revision;
}

export interface EditRemotePortDialogData {
    rpg: RemoteProcessGroupEntity;
    port: RemotePort;
}

export interface RemotePortsFailure {
    rpgId: string;
    errorResponse: HttpErrorResponse;
}

export interface ConfigureRemotePortFailure extends RemotePortsFailure {
    portId: string;
}

export interface RemotePortsState {
    rpgId: string | null;
    rpg: RemoteProcessGroupEntity | null;
    ports: RemotePort[];
    loadedTimestamp: string;
    status: 'pending' | 'loading' | 'success' | 'error';
    /**
     * Whether at least one load attempt has resolved, so a view can show a placeholder only for the very first load.
     */
    hasAttemptedLoad: boolean;
    /**
     * True while a remote port configuration update is in flight.
     */
    saving: boolean;
}

export const initialRemotePortsState: RemotePortsState = {
    rpgId: null,
    rpg: null,
    ports: [],
    loadedTimestamp: '',
    status: 'pending',
    hasAttemptedLoad: false,
    saving: false
};
