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
import { HttpErrorResponse } from '@angular/common/http';
import { Actions, createEffect, ofType } from '@ngrx/effects';
import { concatLatestFrom } from '@ngrx/operators';
import { Store } from '@ngrx/store';
import { catchError, concatMap, defer, map, of, switchMap, take, takeUntil } from 'rxjs';
import { ComponentType, RemoteProcessGroupEntity } from '@nifi/shared';
import { RemoteProcessGroupPortService } from '../../service/remote-process-group-port.service';
import { Client } from '../../service/client.service';
import { ClusterConnectionService } from '../../service/cluster-connection.service';
import { selectTimeOffset } from '../flow-configuration/flow-configuration.selectors';
import { selectAbout } from '../about/about.selectors';
import { RemotePort } from './index';
import * as RemotePortsActions from './remote-ports.actions';
import { selectRemotePortsRpg } from './remote-ports.selectors';

@Injectable()
export class RemotePortsEffects {
    private actions$ = inject(Actions);
    private store = inject(Store);
    private remoteProcessGroupPortService = inject(RemoteProcessGroupPortService);
    private client = inject(Client);
    private clusterConnectionService = inject(ClusterConnectionService);

    /**
     * Each hosting page fetches the Remote Process Group from its own source in response to `loadRemotePorts` and
     * reports it with `remoteProcessGroupLoaded` or `loadRemotePortsFailure`.
     */
    remoteProcessGroupLoaded$ = createEffect(() =>
        this.actions$.pipe(
            ofType(RemotePortsActions.remoteProcessGroupLoaded),
            map((action) => action.response.rpg),
            concatLatestFrom(() => [this.store.select(selectTimeOffset), this.store.select(selectAbout)]),
            map(([rpg, timeOffset, about]) =>
                RemotePortsActions.loadRemotePortsSuccess({
                    response: {
                        rpg,
                        ports: this.getRemotePorts(rpg),
                        loadedTimestamp: this.formatLoadedTimestamp(timeOffset, about?.timezone)
                    }
                })
            )
        )
    );

    configureRemotePort$ = createEffect(() =>
        this.actions$.pipe(
            ofType(RemotePortsActions.configureRemotePort),
            map((action) => action.request),
            concatLatestFrom(() => this.store.select(selectRemotePortsRpg)),
            switchMap(([request, rpg]) =>
                this.remoteProcessGroupPortService
                    .updateRemotePort(request.rpgId, request.portType, request.configuration.id, {
                        revision: this.getRevision(rpg, request.rpgId),
                        disconnectedNodeAcknowledged: this.clusterConnectionService.isDisconnectionAcknowledged(),
                        remoteProcessGroupPort: request.configuration
                    })
                    .pipe(
                        map((response) =>
                            RemotePortsActions.configureRemotePortSuccess({
                                response: {
                                    rpgId: request.rpgId,
                                    portId: request.configuration.id,
                                    port: response.remoteProcessGroupPort ?? null,
                                    revision: response.revision
                                }
                            })
                        ),
                        catchError((errorResponse: HttpErrorResponse) =>
                            of(
                                RemotePortsActions.configureRemotePortFailure({
                                    failure: { rpgId: request.rpgId, errorResponse }
                                })
                            )
                        )
                    )
            )
        )
    );

    /**
     * Run status updates are applied one at a time, and each reads the Remote Process Group revision when it starts,
     * so a second toggle uses the revision returned by the first instead of a stale one.
     */
    updateRemotePortRunStatus$ = createEffect(() =>
        this.actions$.pipe(
            ofType(RemotePortsActions.updateRemotePortRunStatus),
            map((action) => action.request),
            concatMap((request) =>
                defer(() => this.store.select(selectRemotePortsRpg).pipe(take(1))).pipe(
                    switchMap((rpg) =>
                        this.remoteProcessGroupPortService.updateRemotePortRunStatus(
                            request.rpgId,
                            request.portType,
                            request.portId,
                            {
                                revision: this.getRevision(rpg, request.rpgId),
                                disconnectedNodeAcknowledged:
                                    this.clusterConnectionService.isDisconnectionAcknowledged(),
                                state: request.state
                            }
                        )
                    ),
                    switchMap((response) =>
                        of(
                            RemotePortsActions.updateRemotePortRunStatusSuccess({
                                response: {
                                    rpgId: request.rpgId,
                                    portId: request.portId,
                                    port: response.remoteProcessGroupPort ?? null,
                                    revision: response.revision
                                }
                            }),
                            RemotePortsActions.loadRemotePorts({ request: { rpgId: request.rpgId } })
                        )
                    ),
                    catchError((errorResponse: HttpErrorResponse) =>
                        of(
                            RemotePortsActions.updateRemotePortRunStatusFailure({
                                failure: { rpgId: request.rpgId, errorResponse }
                            })
                        )
                    ),
                    takeUntil(this.actions$.pipe(ofType(RemotePortsActions.resetRemotePortsState)))
                )
            )
        )
    );

    private getRemotePorts(rpg: RemoteProcessGroupEntity): RemotePort[] {
        const contents = rpg.component?.contents;
        if (!contents) {
            return [];
        }

        return [
            ...contents.inputPorts.map((port) => ({ ...port, type: ComponentType.InputPort as const })),
            ...contents.outputPorts.map((port) => ({ ...port, type: ComponentType.OutputPort as const }))
        ];
    }

    /**
     * The revision always belongs to the loaded Remote Process Group. A missing or different group falls back to
     * version 0 so the server rejects the request with a revision conflict instead of applying it blindly.
     */
    private getRevision(rpg: RemoteProcessGroupEntity | null, rpgId: string) {
        if (rpg?.id === rpgId) {
            return this.client.getRevision(rpg);
        }

        return { clientId: this.client.getClientId(), version: 0 };
    }

    private formatLoadedTimestamp(timeOffset: number | undefined, timezone: string | undefined): string {
        const now = new Date();
        const userTimeOffset = now.getTimezoneOffset() * 60 * 1000;
        const date = timeOffset === undefined ? now : new Date(Date.now() + userTimeOffset + timeOffset);
        const time = [date.getHours(), date.getMinutes(), date.getSeconds()]
            .map((value) => String(value).padStart(2, '0'))
            .join(':');

        return timezone ? `${time} ${timezone}` : time;
    }
}
