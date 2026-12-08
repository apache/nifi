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

import { Injectable, inject } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { defer, Observable } from 'rxjs';
import {
    ComponentType,
    RemoteProcessGroupEntity,
    RemoteProcessGroupPortDTO,
    RemoteProcessGroupPortEntity,
    RevisionRequest,
    safeApiPath
} from '@nifi/shared';

export type RemotePortType = ComponentType.InputPort | ComponentType.OutputPort;

export type RemotePortRunStatus = 'TRANSMITTING' | 'STOPPED';

export interface RemotePortConfiguration extends Pick<
    RemoteProcessGroupPortDTO,
    'id' | 'concurrentlySchedulableTaskCount' | 'useCompression'
> {
    batchSettings: {
        count?: number;
        size?: string;
        duration?: string;
    };
}

export interface UpdateRemotePortBody {
    revision: RevisionRequest;
    disconnectedNodeAcknowledged: boolean;
    remoteProcessGroupPort: RemotePortConfiguration;
}

export interface UpdateRemotePortRunStatusBody {
    revision: RevisionRequest;
    disconnectedNodeAcknowledged: boolean;
    state: RemotePortRunStatus;
}

/**
 * Reads and updates the remote ports of a Remote Process Group. Callers pass only identifiers and plain values so the
 * service can be shared by any page that manages remote ports.
 */
@Injectable({ providedIn: 'root' })
export class RemoteProcessGroupPortService {
    private static readonly API: string = '../nifi-api';

    private httpClient = inject(HttpClient);

    getRemoteProcessGroup(rpgId: string): Observable<RemoteProcessGroupEntity> {
        return defer(() =>
            this.httpClient.get<RemoteProcessGroupEntity>(
                `${RemoteProcessGroupPortService.API}/remote-process-groups/${safeApiPath(rpgId)}`
            )
        );
    }

    updateRemotePort(
        rpgId: string,
        portType: RemotePortType,
        portId: string,
        body: UpdateRemotePortBody
    ): Observable<RemoteProcessGroupPortEntity> {
        return defer(() =>
            this.httpClient.put<RemoteProcessGroupPortEntity>(
                `${RemoteProcessGroupPortService.API}/remote-process-groups/${safeApiPath(rpgId, this.getPortTypePath(portType), portId)}`,
                {
                    ...body,
                    remoteProcessGroupPort: {
                        ...body.remoteProcessGroupPort,
                        // the server locates the remote process group by the group id in the body
                        groupId: rpgId
                    }
                }
            )
        );
    }

    updateRemotePortRunStatus(
        rpgId: string,
        portType: RemotePortType,
        portId: string,
        body: UpdateRemotePortRunStatusBody
    ): Observable<RemoteProcessGroupPortEntity> {
        return defer(() =>
            this.httpClient.put<RemoteProcessGroupPortEntity>(
                `${RemoteProcessGroupPortService.API}/remote-process-groups/${safeApiPath(rpgId, this.getPortTypePath(portType), portId)}/run-status`,
                body
            )
        );
    }

    private getPortTypePath(portType: RemotePortType): string {
        return portType === ComponentType.InputPort ? 'input-ports' : 'output-ports';
    }
}
