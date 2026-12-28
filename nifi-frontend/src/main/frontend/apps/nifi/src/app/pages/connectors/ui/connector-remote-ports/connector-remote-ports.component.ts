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

import { Component, OnDestroy, computed, inject, ChangeDetectionStrategy } from '@angular/core';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { Store } from '@ngrx/store';
import { combineLatest, distinctUntilChanged, filter, switchMap, take } from 'rxjs';
import { isConnectorInTroubleshooting, isDefinedAndNotNull } from '@nifi/shared';
import { ErrorContextKey } from '../../../../state/error';
import { RemotePort } from '../../../../state/remote-ports';
import {
    loadRemotePorts,
    resetRemotePortsState,
    updateRemotePortRunStatus
} from '../../../../state/remote-ports/remote-ports.actions';
import { selectRemotePort, selectRemotePortsState } from '../../../../state/remote-ports/remote-ports.selectors';
import { loadConnectorEntity } from '../../state/connector-canvas-entity/connector-canvas-entity.actions';
import { selectConnectorCanvasEntity } from '../../state/connector-canvas-entity/connector-canvas-entity.selectors';
import { selectConnectorIdFromRoute } from '../../state/connector-controller-services/connector-controller-services.selectors';
import {
    navigateToEditConnectorRemotePort,
    openEditConnectorRemotePortDialog,
    selectConnectorRemotePort,
    startConnectorRemotePortsEntityPolling,
    stopConnectorRemotePortsEntityPolling
} from '../../state/connector-remote-ports/connector-remote-ports.actions';
import {
    selectEditedRemotePortIdFromRoute,
    selectRemotePortIdFromRoute,
    selectRemotePortsRpgIdFromRoute
} from '../../state/connector-remote-ports/connector-remote-ports.selectors';

/**
 * Remote ports of a Remote Process Group in a Connector's flow. The listing is available in any Connector state;
 * changes are available only while the Connector is in troubleshooting.
 *
 * Route: /connectors/:id/canvas/:processGroupId/RemoteProcessGroup/:rpgId/manage-remote-ports
 */
@Component({
    selector: 'connector-remote-ports',
    templateUrl: './connector-remote-ports.component.html',
    changeDetection: ChangeDetectionStrategy.Eager,
    standalone: false
})
export class ConnectorRemotePortsComponent implements OnDestroy {
    private store = inject(Store);

    remotePortsState = this.store.selectSignal(selectRemotePortsState);
    selectedPortId = this.store.selectSignal(selectRemotePortIdFromRoute);
    private connectorEntity = this.store.selectSignal(selectConnectorCanvasEntity);
    readonly inTroubleshooting = computed(() => {
        const connectorEntity = this.connectorEntity();
        return connectorEntity !== null && isConnectorInTroubleshooting(connectorEntity);
    });

    readonly canModifyPorts = computed(
        () => this.inTroubleshooting() && !!this.remotePortsState().rpg?.permissions.canWrite
    );
    readonly canOperatePorts = computed(() => {
        const rpg = this.remotePortsState().rpg;
        return this.inTroubleshooting() && (!!rpg?.permissions.canWrite || !!rpg?.operatePermissions?.canWrite);
    });

    isInitialLoading = computed(() => !this.remotePortsState().hasAttemptedLoad);

    protected readonly ErrorContextKey = ErrorContextKey;

    private currentRpgId: string | null = null;

    constructor() {
        combineLatest([
            this.store.select(selectConnectorIdFromRoute),
            this.store.select(selectRemotePortsRpgIdFromRoute)
        ])
            .pipe(
                filter(([connectorId, rpgId]) => connectorId != null && rpgId != null),
                distinctUntilChanged(
                    ([prevConnectorId, prevRpgId], [currConnectorId, currRpgId]) =>
                        prevConnectorId === currConnectorId && prevRpgId === currRpgId
                ),
                takeUntilDestroyed()
            )
            .subscribe(([connectorId, rpgId]) => {
                this.currentRpgId = rpgId;
                this.store.dispatch(loadRemotePorts({ request: { rpgId: rpgId! } }));
                this.store.dispatch(loadConnectorEntity({ connectorId: connectorId! }));
                this.store.dispatch(startConnectorRemotePortsEntityPolling({ connectorId: connectorId! }));
            });

        this.store
            .select(selectEditedRemotePortIdFromRoute)
            .pipe(
                isDefinedAndNotNull(),
                switchMap((portId) =>
                    combineLatest([
                        this.store.select(selectRemotePort(portId)).pipe(isDefinedAndNotNull()),
                        this.store.select(selectConnectorCanvasEntity).pipe(isDefinedAndNotNull())
                    ]).pipe(take(1))
                ),
                takeUntilDestroyed()
            )
            .subscribe(([port]) => {
                this.store.dispatch(openEditConnectorRemotePortDialog({ request: { portId: port.id } }));
            });
    }

    ngOnDestroy(): void {
        this.store.dispatch(stopConnectorRemotePortsEntityPolling());
        this.store.dispatch(resetRemotePortsState());
    }

    refreshRemotePorts(): void {
        if (this.currentRpgId) {
            this.store.dispatch(loadRemotePorts({ request: { rpgId: this.currentRpgId } }));
        }
    }

    selectPort(port: RemotePort): void {
        this.store.dispatch(selectConnectorRemotePort({ request: { portId: port.id } }));
    }

    configurePort(port: RemotePort): void {
        this.store.dispatch(navigateToEditConnectorRemotePort({ request: { portId: port.id } }));
    }

    toggleTransmission(port: RemotePort): void {
        if (!this.currentRpgId) {
            return;
        }
        this.store.dispatch(
            updateRemotePortRunStatus({
                request: {
                    rpgId: this.currentRpgId,
                    portId: port.id,
                    portType: port.type,
                    state: port.transmitting ? 'STOPPED' : 'TRANSMITTING'
                }
            })
        );
    }
}
