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
import { firstValueFrom } from 'rxjs';
import { Store } from '@ngrx/store';
import { ComponentType, Position } from '@nifi/shared';
import { Client } from '../../../../service/client.service';
import { CopyPasteService } from '../../../../service/flow/copy-paste.service';
import { ContextMenuContext } from '../../../../ui/common/canvas/canvas.types';
import { AlignAxis, buildAlignUpdates } from '../../../../ui/common/canvas/utils/align.utils';
import { ClearBulletinsRequest } from '../../../../state/shared';
import { ChangeColorRequest, ClearBulletinsForGroupRequest } from '../../../../state/flow-shared';
import { CopyResponseEntity } from '../../../../state/copy';
import { ErrorContextKey } from '../../../../state/error';
import * as ErrorActions from '../../../../state/error/error.actions';
import {
    isConnectionTarget,
    isProcessorTarget,
    SelectionTarget
} from '../../../../ui/common/canvas/utils/selection.utils';
import { buildCopyRequestEntity } from '../../../../ui/common/canvas/utils/copy-request.utils';
import { isClipboardAvailable } from '../../../../ui/common/utils/clipboard.utils';
import {
    getDisableable,
    getEnableable,
    getStartable,
    getStoppable
} from '../../../../ui/common/canvas/utils/run-status.utils';
import * as ConnectorCanvasActions from '../../state/connector-canvas/connector-canvas.actions';
import { SelectedComponent } from '../../state/connector-canvas/connector-canvas.actions';
import { selectProcessGroupId } from '../../state/connector-canvas/connector-canvas.selectors';
import { ConnectorCanvasViewportService } from '../../service/connector-canvas-viewport.service';

@Injectable()
export class ConnectorCanvasCommands {
    private readonly store = inject(Store);
    private readonly client = inject(Client);
    private readonly copyPasteService = inject(CopyPasteService);
    private readonly canvasViewport = inject(ConnectorCanvasViewportService);
    private readonly processGroupId = this.store.selectSignal(selectProcessGroupId);

    startComponents(candidates: SelectionTarget[]): void {
        if (candidates.length === 0) {
            const id = this.processGroupId();
            if (id) {
                this.store.dispatch(ConnectorCanvasActions.startCurrentProcessGroup());
            }
            return;
        }
        const components = getStartable(candidates).map((candidate) => ({
            id: candidate.entity.id,
            type: candidate.ui.componentType,
            revision: this.client.getRevision(candidate.entity),
            errorStrategy: 'banner' as const
        }));
        if (components.length > 0) {
            this.store.dispatch(ConnectorCanvasActions.startComponents({ request: { components } }));
        }
    }

    stopComponents(candidates: SelectionTarget[]): void {
        if (candidates.length === 0) {
            const id = this.processGroupId();
            if (id) {
                this.store.dispatch(ConnectorCanvasActions.stopCurrentProcessGroup());
            }
            return;
        }
        const components = getStoppable(candidates).map((candidate) => ({
            id: candidate.entity.id,
            type: candidate.ui.componentType,
            revision: this.client.getRevision(candidate.entity),
            errorStrategy: 'banner' as const
        }));
        if (components.length > 0) {
            this.store.dispatch(ConnectorCanvasActions.stopComponents({ request: { components } }));
        }
    }

    enableComponents(candidates: SelectionTarget[]): void {
        if (candidates.length === 0) {
            const id = this.processGroupId();
            if (id) {
                this.store.dispatch(
                    ConnectorCanvasActions.enableComponent({
                        request: {
                            id,
                            type: ComponentType.ProcessGroup,
                            errorStrategy: 'banner'
                        }
                    })
                );
            }
            return;
        }
        if (getEnableable(candidates).length !== candidates.length) {
            return;
        }
        const components = candidates.map((candidate) => ({
            id: candidate.entity.id,
            type: candidate.ui.componentType,
            revision: this.client.getRevision(candidate.entity),
            errorStrategy: 'banner' as const
        }));
        if (components.length > 0) {
            this.store.dispatch(ConnectorCanvasActions.enableComponents({ request: { components } }));
        }
    }

    disableComponents(candidates: SelectionTarget[]): void {
        if (candidates.length === 0) {
            const id = this.processGroupId();
            if (id) {
                this.store.dispatch(
                    ConnectorCanvasActions.disableComponent({
                        request: {
                            id,
                            type: ComponentType.ProcessGroup,
                            errorStrategy: 'banner'
                        }
                    })
                );
            }
            return;
        }
        if (getDisableable(candidates).length !== candidates.length) {
            return;
        }
        const components = candidates.map((candidate) => ({
            id: candidate.entity.id,
            type: candidate.ui.componentType,
            revision: this.client.getRevision(candidate.entity),
            errorStrategy: 'banner' as const
        }));
        if (components.length > 0) {
            this.store.dispatch(ConnectorCanvasActions.disableComponents({ request: { components } }));
        }
    }

    runOnce(candidates: SelectionTarget[]): void {
        const runOnceTypes = [ComponentType.Processor, ComponentType.InputPort, ComponentType.OutputPort];
        if (candidates.length === 1 && runOnceTypes.includes(candidates[0].ui.componentType)) {
            this.store.dispatch(
                ConnectorCanvasActions.runOnceComponent({
                    request: {
                        id: candidates[0].entity.id,
                        type: candidates[0].ui.componentType,
                        revision: this.client.getRevision(candidates[0].entity)
                    }
                })
            );
        }
    }

    terminateThreads(candidates: SelectionTarget[]): void {
        if (candidates.length === 1 && candidates[0].ui.componentType === ComponentType.Processor) {
            this.store.dispatch(
                ConnectorCanvasActions.terminateComponentThreads({
                    request: { id: candidates[0].entity.id, uri: candidates[0].entity.uri }
                })
            );
        }
    }

    delete(candidates: SelectionTarget[]): void {
        if (candidates.length === 0) {
            return;
        }
        this.store.dispatch(
            ConnectorCanvasActions.deleteSelectedComponents({
                request: candidates.map((candidate) => ({
                    id: candidate.entity.id,
                    type: candidate.ui.componentType,
                    revision: this.client.getRevision(candidate.entity)
                }))
            })
        );
    }

    openAdvancedProcessor(id: string): void {
        this.store.dispatch(ConnectorCanvasActions.navigateToAdvancedProcessorUi({ id }));
    }

    refreshRemote(connectorId: string, processGroupId: string, id: string, refreshTimestamp?: string): void {
        this.store.dispatch(
            ConnectorCanvasActions.requestRefreshRemoteProcessGroup({
                request: { connectorId, processGroupId, id, refreshTimestamp }
            })
        );
    }

    align(context: ContextMenuContext, axis: AlignAxis): void {
        if (!context.processGroupId) {
            return;
        }
        const updates = buildAlignUpdates(
            context.selectedComponents,
            context.allConnections,
            context.processGroupId,
            axis,
            (entity) => this.client.getRevision(entity)
        );
        if (updates.length > 0) {
            this.store.dispatch(
                ConnectorCanvasActions.updateComponentPositionsBulk({
                    processGroupId: context.processGroupId,
                    updates,
                    delta: { x: 0, y: 0 }
                })
            );
        }
    }

    clearBulletinsForComponent(request: ClearBulletinsRequest): void {
        this.store.dispatch(ConnectorCanvasActions.clearBulletinsForComponent({ request }));
    }

    clearBulletinsForProcessGroup(request: ClearBulletinsForGroupRequest): void {
        this.store.dispatch(ConnectorCanvasActions.clearBulletinsForProcessGroup({ request }));
    }

    stopSources(processGroupId: string): void {
        this.store.dispatch(ConnectorCanvasActions.stopSources({ processGroupId }));
    }

    enableAllControllerServices(processGroupId: string): void {
        this.store.dispatch(ConnectorCanvasActions.enableAllControllerServices({ processGroupId }));
    }

    disableAllControllerServices(processGroupId: string): void {
        this.store.dispatch(ConnectorCanvasActions.disableAllControllerServices({ processGroupId }));
    }

    /**
     * Copies the selection to the clipboard and records the copy session on the mounted canvas, so
     * pasting it back into this process group is offset from the original.
     */
    copy(candidates: SelectionTarget[]): void {
        const processGroupId = this.processGroupId();
        if (candidates.length === 0 || !processGroupId) {
            return;
        }
        if (!isClipboardAvailable()) {
            this.copyFailed();
            return;
        }
        const copyRequestContext = { copyRequestEntity: buildCopyRequestEntity(candidates), processGroupId };
        let copyResponse: CopyResponseEntity | null = null;

        // Safari only permits clipboard writes that begin synchronously within the user gesture, so the
        // clipboard item is created now and its content resolves once the copy request completes.
        const clipboardItem = new ClipboardItem({
            'text/plain': firstValueFrom(this.copyPasteService.copy(copyRequestContext)).then((response) => {
                copyResponse = response;
                return new Blob([JSON.stringify(response, null, 2)], { type: 'text/plain' });
            })
        });
        navigator.clipboard
            .write([clipboardItem])
            .then(() => {
                if (copyResponse) {
                    this.canvasViewport.get()?.registerOwnCopySession(copyResponse.id, processGroupId);
                } else {
                    this.copyFailed();
                }
            })
            .catch(() => this.copyFailed());
    }

    moveToParent(candidates: SelectionTarget[]): void {
        if (candidates.length === 0) {
            return;
        }
        this.store.dispatch(
            ConnectorCanvasActions.moveToParentGroup({
                components: candidates.map((candidate) => ({
                    id: candidate.entity.id,
                    type: candidate.ui.componentType,
                    revision: this.client.getRevision(candidate.entity)
                }))
            })
        );
    }

    /**
     * Opens the group dialog. The new process group is placed at the origin of the selection, the
     * smallest x and y of its positioned components.
     */
    group(candidates: SelectionTarget[]): void {
        if (candidates.length === 0 || !this.processGroupId()) {
            return;
        }
        this.store.dispatch(
            ConnectorCanvasActions.openGroupComponentsDialog({
                request: {
                    request: {
                        position: this.getOrigin(candidates),
                        moveComponents: candidates.map((candidate) => ({
                            id: candidate.entity.id,
                            uri: candidate.entity.uri,
                            type: candidate.ui.componentType,
                            entity: candidate.entity
                        }))
                    },
                    parameterContexts: []
                }
            })
        );
    }

    moveToFront(candidates: SelectionTarget[]): void {
        if (candidates.length !== 1) {
            return;
        }
        const target = candidates[0];
        if (target.ui.componentType !== ComponentType.Connection && target.ui.componentType !== ComponentType.Label) {
            return;
        }
        const entity = target.entity as { id: string; zIndex?: number };
        this.store.dispatch(
            ConnectorCanvasActions.moveToFront({
                request: {
                    componentType: target.ui.componentType,
                    id: entity.id,
                    revision: this.client.getRevision(target.entity),
                    zIndex: entity.zIndex ?? 0
                }
            })
        );
    }

    changeColor(candidates: SelectionTarget[]): void {
        const requests: ChangeColorRequest[] = candidates.flatMap((candidate) => {
            if (
                candidate.ui.componentType !== ComponentType.Processor &&
                candidate.ui.componentType !== ComponentType.Label
            ) {
                return [];
            }
            const entity = candidate.entity as {
                id: string;
                uri: string;
                component?: { style?: Record<string, string> };
            };
            const style = entity.component?.style ?? null;
            return [
                {
                    id: entity.id,
                    uri: entity.uri,
                    type: candidate.ui.componentType,
                    color: style?.['background-color'] ?? null,
                    revision: this.client.getRevision(candidate.entity),
                    style
                }
            ];
        });
        if (requests.length > 0) {
            this.store.dispatch(ConnectorCanvasActions.openChangeColorDialog({ request: requests }));
        }
    }

    changeProcessorVersion(candidates: SelectionTarget[]): void {
        if (candidates.length !== 1) {
            return;
        }
        const target = candidates[0];
        if (!isProcessorTarget(target) || !target.entity.component) {
            return;
        }
        this.store.dispatch(
            ConnectorCanvasActions.openChangeProcessorVersionDialog({
                request: {
                    id: target.entity.id,
                    uri: target.entity.uri,
                    revision: this.client.getRevision(target.entity),
                    type: target.entity.component.type,
                    bundle: target.entity.component.bundle
                }
            })
        );
    }

    selectAll(components: SelectedComponent[]): void {
        if (components.length > 0) {
            this.store.dispatch(ConnectorCanvasActions.selectComponents({ request: { components } }));
        }
    }

    private getOrigin(candidates: SelectionTarget[]): Position {
        const positions = candidates
            .filter((candidate) => !isConnectionTarget(candidate))
            .map((candidate) => (candidate.entity as { position: Position }).position);
        if (positions.length === 0) {
            return { x: 0, y: 0 };
        }
        return {
            x: Math.min(...positions.map((position) => position.x)),
            y: Math.min(...positions.map((position) => position.y))
        };
    }

    private copyFailed(): void {
        this.store.dispatch(
            ErrorActions.addBannerError({
                errorContext: { errors: ['Copy failed'], context: ErrorContextKey.CONNECTOR_CANVAS }
            })
        );
    }
}
