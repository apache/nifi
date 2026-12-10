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
import { Router } from '@angular/router';
import { MatDialog } from '@angular/material/dialog';
import { Actions, createEffect, ofType } from '@ngrx/effects';
import { concatLatestFrom } from '@ngrx/operators';
import { Action, Store } from '@ngrx/store';
import { HttpErrorResponse } from '@angular/common/http';
import { asyncScheduler, from, interval, of } from 'rxjs';
import {
    catchError,
    distinctUntilChanged,
    filter,
    map,
    pairwise,
    startWith,
    switchMap,
    take,
    takeUntil,
    tap
} from 'rxjs/operators';
import { ComponentType, isConnectorInTroubleshooting, MEDIUM_DIALOG } from '@nifi/shared';
import { ErrorContextKey } from '../../../../state/error';
import * as ErrorActions from '../../../../state/error/error.actions';
import { ErrorHelper } from '../../../../service/error-helper.service';
import { DocumentVisibility } from '../../../../state/document-visibility';
import { selectDocumentVisibilityState } from '../../../../state/document-visibility/document-visibility.selectors';
import * as RemotePortsActions from '../../../../state/remote-ports/remote-ports.actions';
import {
    selectRemotePorts,
    selectRemotePortsRpg,
    selectRemotePortsSaving
} from '../../../../state/remote-ports/remote-ports.selectors';
import { ConfigureRemotePortRequest, isRemotePortConfigurable } from '../../../../state/remote-ports';
import { EditRemotePortDialog } from '../../../../ui/common/component-dialogs/edit-remote-port/edit-remote-port.component';
import { ConnectorService } from '../../service/connector.service';
import { TroubleshootingDialogsService } from '../../service/troubleshooting-dialogs.service';
import { CONNECTOR_ENTITY_POLL_MS } from '../connector-canvas-entity';
import {
    loadConnectorEntity,
    loadConnectorEntitySuccess
} from '../connector-canvas-entity/connector-canvas-entity.actions';
import { selectConnectorCanvasEntity } from '../connector-canvas-entity/connector-canvas-entity.selectors';
import {
    selectConnectorIdFromRoute,
    selectProcessGroupIdFromRoute
} from '../connector-controller-services/connector-controller-services.selectors';
import * as ConnectorRemotePortsActions from './connector-remote-ports.actions';
import { selectEditedRemotePortIdFromRoute, selectRemotePortsRpgIdFromRoute } from './connector-remote-ports.selectors';

/**
 * Connector-specific handling for the shared remote ports state: loading from the Connector's flow, routing, error
 * presentation, the edit dialog, entity polling and Troubleshooting changes. Effects that react to shared actions only act while the current route
 * is the Connector remote ports page for the same Remote Process Group.
 */
@Injectable()
export class ConnectorRemotePortsEffects {
    private actions$ = inject(Actions);
    private store = inject(Store);
    private router = inject(Router);
    private dialog = inject(MatDialog);
    private errorHelper = inject(ErrorHelper);
    private connectorService = inject(ConnectorService);
    private troubleshootingDialogs = inject(TroubleshootingDialogsService);

    private readonly routeContext = () => [
        this.store.select(selectConnectorIdFromRoute),
        this.store.select(selectProcessGroupIdFromRoute),
        this.store.select(selectRemotePortsRpgIdFromRoute)
    ];

    /**
     * Loads the Remote Process Group from the Connector's flow, which is readable whether or not the Connector is in
     * Troubleshooting. Writes still go through the Remote Process Group endpoints, which require Troubleshooting.
     */
    loadConnectorRemotePorts$ = createEffect(() =>
        this.actions$.pipe(
            ofType(RemotePortsActions.loadRemotePorts),
            map((action) => action.request),
            concatLatestFrom(() => this.routeContext()),
            filter(
                ([request, connectorId, processGroupId, rpgId]) =>
                    !!connectorId && !!processGroupId && request.rpgId === rpgId
            ),
            switchMap(([request, connectorId, processGroupId]) =>
                this.connectorService.getConnectorFlow(connectorId!, processGroupId!).pipe(
                    map((flowResponse) => {
                        const rpg = flowResponse.processGroupFlow.flow.remoteProcessGroups.find(
                            (candidate) => candidate.id === request.rpgId
                        );
                        if (!rpg) {
                            return RemotePortsActions.loadRemotePortsFailure({
                                failure: {
                                    rpgId: request.rpgId,
                                    errorResponse: new HttpErrorResponse({
                                        status: 404,
                                        error: `Unable to find remote process group with id '${request.rpgId}'.`
                                    })
                                }
                            });
                        }
                        return RemotePortsActions.remoteProcessGroupLoaded({ response: { rpg } });
                    }),
                    catchError((errorResponse: HttpErrorResponse) =>
                        of(
                            RemotePortsActions.loadRemotePortsFailure({
                                failure: { rpgId: request.rpgId, errorResponse }
                            })
                        )
                    ),
                    takeUntil(this.actions$.pipe(ofType(RemotePortsActions.resetRemotePortsState)))
                )
            )
        )
    );

    /**
     * Shows a configure failure in the edit dialog's banner while that port's dialog is open, and every other load,
     * configure and run status failure in the page banner. A 409 on a write means the Connector likely left
     * Troubleshooting, so the connector entity is reloaded to notice the exit without waiting for the poll.
     */
    remotePortsFailure$ = createEffect(() =>
        this.actions$.pipe(
            ofType(
                RemotePortsActions.loadRemotePortsFailure,
                RemotePortsActions.configureRemotePortFailure,
                RemotePortsActions.updateRemotePortRunStatusFailure
            ),
            map((action) => action.failure),
            concatLatestFrom(() => this.routeContext()),
            filter(([failure, connectorId, , rpgId]) => !!connectorId && failure.rpgId === rpgId),
            switchMap(([failure, connectorId]) => {
                const inEditDialog = 'portId' in failure && this.dialog.getDialogById(failure.portId) !== undefined;
                const actions: Action[] = [
                    ErrorActions.addBannerError({
                        errorContext: {
                            errors: [this.errorHelper.getErrorString(failure.errorResponse)],
                            context: inEditDialog
                                ? ErrorContextKey.EDIT_REMOTE_PORT
                                : ErrorContextKey.MANAGE_REMOTE_PORTS
                        }
                    })
                ];
                if (failure.errorResponse.status === 409) {
                    actions.push(loadConnectorEntity({ connectorId: connectorId! }));
                }
                return from(actions);
            })
        )
    );

    /**
     * Selecting a remote port updates the route so the selection can be deep linked. Uses replaceUrl so back
     * navigation is not polluted with each intermediate selection.
     */
    selectConnectorRemotePort$ = createEffect(
        () =>
            this.actions$.pipe(
                ofType(ConnectorRemotePortsActions.selectConnectorRemotePort),
                concatLatestFrom(() => this.routeContext()),
                tap(([action, connectorId, processGroupId, rpgId]) => {
                    this.router.navigate(
                        [...this.remotePortsRoute(connectorId, processGroupId, rpgId), action.request.portId],
                        { replaceUrl: true }
                    );
                })
            ),
        { dispatch: false }
    );

    navigateToEditConnectorRemotePort$ = createEffect(
        () =>
            this.actions$.pipe(
                ofType(ConnectorRemotePortsActions.navigateToEditConnectorRemotePort),
                concatLatestFrom(() => this.routeContext()),
                tap(([action, connectorId, processGroupId, rpgId]) => {
                    this.router.navigate(
                        [...this.remotePortsRoute(connectorId, processGroupId, rpgId), action.request.portId, 'edit'],
                        { replaceUrl: true }
                    );
                })
            ),
        { dispatch: false }
    );

    /**
     * Opens the edit dialog for a loaded remote port. A port that cannot be edited, because the Connector is not in
     * Troubleshooting, the Remote Process Group is not writable, or the port itself is not configurable, returns to
     * the port listing instead. Closing the dialog returns to the port's listing route only while the edit route for
     * that port is still active.
     */
    openEditConnectorRemotePortDialog$ = createEffect(
        () =>
            this.actions$.pipe(
                ofType(ConnectorRemotePortsActions.openEditConnectorRemotePortDialog),
                map((action) => action.request.portId),
                filter((portId) => this.dialog.getDialogById(portId) === undefined),
                concatLatestFrom(() => [
                    this.store.select(selectRemotePortsRpg),
                    this.store.select(selectRemotePorts),
                    this.store.select(selectConnectorCanvasEntity)
                ]),
                tap(([portId, rpg, ports, connectorEntity]) => {
                    const port = ports.find((candidate) => candidate.id === portId);
                    if (!rpg || !port) {
                        return;
                    }

                    const canModify =
                        connectorEntity !== null &&
                        isConnectorInTroubleshooting(connectorEntity) &&
                        rpg.permissions.canWrite &&
                        isRemotePortConfigurable(port);
                    if (!canModify) {
                        this.store.dispatch(
                            ConnectorRemotePortsActions.selectConnectorRemotePort({ request: { portId } })
                        );
                        return;
                    }

                    const dialogRef = this.dialog.open(EditRemotePortDialog, {
                        ...MEDIUM_DIALOG,
                        data: { rpg, port },
                        id: portId
                    });
                    this.troubleshootingDialogs.closeOnTroubleshootingExit(dialogRef);

                    dialogRef.componentInstance.saving$ = this.store.select(selectRemotePortsSaving);
                    dialogRef.componentInstance.editRemotePort
                        .pipe(takeUntil(dialogRef.afterClosed()))
                        .subscribe((request: ConfigureRemotePortRequest) => {
                            this.store.dispatch(RemotePortsActions.configureRemotePort({ request }));
                        });

                    dialogRef
                        .afterClosed()
                        .pipe(
                            take(1),
                            concatLatestFrom(() => this.store.select(selectEditedRemotePortIdFromRoute))
                        )
                        .subscribe(([, editedPortId]) => {
                            if (editedPortId === portId) {
                                this.store.dispatch(
                                    ConnectorRemotePortsActions.selectConnectorRemotePort({ request: { portId } })
                                );
                            }
                        });
                })
            ),
        { dispatch: false }
    );

    /**
     * Closes the edit dialog and reloads the Remote Process Group so the listing and revision are current.
     */
    configureRemotePortSuccess$ = createEffect(() =>
        this.actions$.pipe(
            ofType(RemotePortsActions.configureRemotePortSuccess),
            map((action) => action.response),
            concatLatestFrom(() => this.routeContext()),
            filter(([response, connectorId, , rpgId]) => !!connectorId && response.rpgId === rpgId),
            tap(([response]) => this.dialog.getDialogById(response.portId)?.close()),
            map(([response]) => RemotePortsActions.loadRemotePorts({ request: { rpgId: response.rpgId } }))
        )
    );

    /**
     * Poll the connector entity every {@link CONNECTOR_ENTITY_POLL_MS} so the Troubleshooting state stays current on
     * this route, where the canvas component's own polling is not active. Ticks are skipped while the document is
     * hidden.
     */
    startConnectorRemotePortsEntityPolling$ = createEffect(() =>
        this.actions$.pipe(
            ofType(ConnectorRemotePortsActions.startConnectorRemotePortsEntityPolling),
            switchMap(({ connectorId }) =>
                interval(CONNECTOR_ENTITY_POLL_MS, asyncScheduler).pipe(
                    takeUntil(
                        this.actions$.pipe(ofType(ConnectorRemotePortsActions.stopConnectorRemotePortsEntityPolling))
                    ),
                    concatLatestFrom(() => this.store.select(selectDocumentVisibilityState)),
                    filter(([, visibility]) => visibility.documentVisibility === DocumentVisibility.Visible),
                    map(() => loadConnectorEntity({ connectorId }))
                )
            )
        )
    );

    /**
     * Leaving Troubleshooting reverts the changes made during the session, so the Remote Process Group is reloaded
     * whenever a fresh load of this page's Connector shows its Troubleshooting state changed. The edit dialog is
     * closed by {@link TroubleshootingDialogsService} when Troubleshooting ends.
     */
    reloadOnTroubleshootingChange$ = createEffect(() =>
        this.actions$.pipe(
            ofType(ConnectorRemotePortsActions.startConnectorRemotePortsEntityPolling),
            concatLatestFrom(() => this.store.select(selectConnectorCanvasEntity)),
            switchMap(([{ connectorId }, cachedEntity]) =>
                this.actions$.pipe(
                    ofType(loadConnectorEntitySuccess),
                    takeUntil(
                        this.actions$.pipe(ofType(ConnectorRemotePortsActions.stopConnectorRemotePortsEntityPolling))
                    ),
                    map((action) => action.connectorEntity),
                    filter((connectorEntity) => connectorEntity.id === connectorId),
                    map((connectorEntity) => isConnectorInTroubleshooting(connectorEntity)),
                    startWith(cachedEntity?.id === connectorId ? isConnectorInTroubleshooting(cachedEntity) : null),
                    distinctUntilChanged(),
                    pairwise(),
                    filter(([previous]) => previous !== null)
                )
            ),
            concatLatestFrom(() => this.store.select(selectRemotePortsRpgIdFromRoute)),
            filter(([, rpgId]) => !!rpgId),
            map(([, rpgId]) => RemotePortsActions.loadRemotePorts({ request: { rpgId: rpgId! } }))
        )
    );

    private remotePortsRoute(connectorId: string | null, processGroupId: string | null, rpgId: string | null) {
        return [
            '/connectors',
            connectorId,
            'canvas',
            processGroupId,
            ComponentType.RemoteProcessGroup,
            rpgId,
            'manage-remote-ports'
        ];
    }
}
