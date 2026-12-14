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

import { Injectable, computed, inject } from '@angular/core';
import { Store } from '@ngrx/store';
import {
    BulletinEntity,
    canOperateConnector,
    ComponentType,
    ConnectionEntity,
    isConnectorActionAllowed,
    isConnectorInTroubleshooting,
    NiFiCommon,
    ProcessGroupEntity,
    ProcessorEntity
} from '@nifi/shared';
import { selectCurrentUser } from '../../../../state/current-user/current-user.selectors';
import { getComponentStateAndOpenDialog } from '../../../../state/component-state/component-state.actions';
import { getStatusHistoryAndOpenDialog } from '../../../../state/status-history/status-history.actions';
import * as EmptyQueueActions from '../../../../state/empty-queue/empty-queue.actions';
import { navigateToComponentDocumentation } from '../../../../state/documentation/documentation.actions';
import {
    CanvasConnection,
    CanvasDatum,
    CanvasRemoteProcessGroup,
    ContextMenuContext,
    isProcessorDatum,
    isRemoteProcessGroupDatum
} from '../../../../ui/common/canvas/canvas.types';
import {
    ContextMenuDefinition,
    ContextMenuDefinitionProvider,
    ContextMenuItemDefinition
} from '../../../../ui/common/context-menu/context-menu.component';
import {
    canAlign,
    canChangeProcessorVersion,
    isCopyableTargets,
    isSelectionDisconnected,
    SelectionTarget
} from '../../../../ui/common/canvas/utils/selection.utils';
import { isClipboardAvailable } from '../../../../ui/common/utils/clipboard.utils';
import { AlignAxis } from '../../../../ui/common/canvas/utils/align.utils';
import {
    areAllDisableable,
    areAllEnableable,
    areAllRemoteProcessGroups,
    areAllStartTransmitting,
    areAllStopTransmitting,
    areAnyRunnable,
    areAnyStoppable,
    canRunOnce,
    canTerminate,
    getStartable,
    getStoppable
} from '../../../../ui/common/canvas/utils/run-status.utils';
import * as ConnectorCanvasActions from '../../state/connector-canvas/connector-canvas.actions';
import {
    selectAllPorts,
    selectBreadcrumbs,
    selectCanvasRunnables,
    selectConnectorCanvasPermissions,
    selectProcessGroups,
    selectProcessors,
    selectRefreshingRemoteProcessGroupId,
    selectRemoteProcessGroups,
    selectResolvedExecutionEngine,
    selectSaving
} from '../../state/connector-canvas/connector-canvas.selectors';
import { CONNECTOR_CANVAS_STATUS_HISTORY_SOURCE, REFRESHING_REMOTE_PROCESS_GROUP } from '../../state/connector-canvas';
import * as ConnectorCanvasEntityActions from '../../state/connector-canvas-entity/connector-canvas-entity.actions';
import {
    selectConnectorCanvasEntity,
    selectConnectorCanvasEntitySaving
} from '../../state/connector-canvas-entity/connector-canvas-entity.selectors';
import { areDeletable } from '../../../../ui/common/canvas/utils/deletion.utils';
import { ConnectorCanvasCommands } from './connector-canvas-commands.service';
import {
    isComponentConfigurable,
    isCurrentProcessGroupConfigurable
} from '../../state/connector-canvas/component-configuration';
import { ConnectorCanvasComponentEntity } from '../../state/connector-canvas';
import {
    getComponentTypeForDestination,
    getComponentTypeForSource,
    getConnectableTypeForDestination,
    getConnectableTypeForSource
} from '../../../../ui/common/utils/component-state.utils';

/**
 * A component to select and bring into view, possibly in another process group.
 */
export interface ConnectorCanvasComponentLocation {
    id: string;
    type: ComponentType;
    groupId: string;
}

/**
 * View-side state the menu cannot derive from the store. The page component
 * tracks the route-resolved connector and process group and owns the canvas view child.
 */
export interface ConnectorCanvasContextMenuHost {
    connectorId(): string;
    processGroupId(): string | null;
    canNavigateToParent(): boolean;
    centerOnSelection(): void;
    goToComponent(location: ConnectorCanvasComponentLocation): void;
}

/**
 * Context menu provider for the connector canvas. Component-scoped so each
 * `<connector-canvas>` owns its own context and host.
 */
@Injectable()
export class ConnectorCanvasContextMenu implements ContextMenuDefinitionProvider {
    private store = inject(Store);
    private commands = inject(ConnectorCanvasCommands);
    private nifiCommon = inject(NiFiCommon);

    private host: ConnectorCanvasContextMenuHost | null = null;
    private currentContext: ContextMenuContext | null = null;

    private canvasPermissions = this.store.selectSignal(selectConnectorCanvasPermissions);
    private connectorEntity = this.store.selectSignal(selectConnectorCanvasEntity);
    private entitySaving = this.store.selectSignal(selectConnectorCanvasEntitySaving);
    private canvasSaving = this.store.selectSignal(selectSaving);
    private refreshingRemoteProcessGroupId = this.store.selectSignal(selectRefreshingRemoteProcessGroupId);
    private currentUser = this.store.selectSignal(selectCurrentUser);
    private processors = this.store.selectSignal(selectProcessors);
    private canvasRunnables = this.store.selectSignal(selectCanvasRunnables);
    private ports = this.store.selectSignal(selectAllPorts);
    private processGroups = this.store.selectSignal(selectProcessGroups);
    private remoteProcessGroups = this.store.selectSignal(selectRemoteProcessGroups);
    private resolvedExecutionEngine = this.store.selectSignal(selectResolvedExecutionEngine);
    private breadcrumb = this.store.selectSignal(selectBreadcrumbs);

    inTroubleshooting = computed(() => {
        const entity = this.connectorEntity();
        return entity ? isConnectorInTroubleshooting(entity) : false;
    });
    canEdit = computed(() => this.inTroubleshooting() && this.canvasPermissions()?.canWrite === true);
    canAccessProvenance = computed(() => this.currentUser().provenancePermissions.canRead);

    setHost(host: ConnectorCanvasContextMenuHost): void {
        this.host = host;
    }

    setContext(context: ContextMenuContext): void {
        this.currentContext = context;
    }

    getMenu(menuId: string): ContextMenuDefinition | undefined {
        if (menuId === 'download') {
            return {
                id: menuId,
                menuItems: [
                    {
                        text: 'Without External Services',
                        clazz: 'fa',
                        action: () => this.downloadFlowAction(false)
                    },
                    {
                        text: 'With External Services',
                        clazz: 'fa',
                        action: () => this.downloadFlowAction(true)
                    }
                ]
            };
        }

        if (menuId === 'align') {
            return {
                id: menuId,
                menuItems: [
                    {
                        text: 'Horizontally',
                        clazz: 'fa fa-align-center fa-rotate-90',
                        condition: () => this.canAlignSelection(),
                        action: () => this.alignAction('horizontal')
                    },
                    {
                        text: 'Vertically',
                        clazz: 'fa fa-align-center',
                        condition: () => this.canAlignSelection(),
                        action: () => this.alignAction('vertical')
                    }
                ]
            };
        }

        if (menuId !== 'root') {
            return undefined;
        }

        const context = this.currentContext;
        let menuItems: ContextMenuItemDefinition[] = [];

        if (context?.targetType === 'canvas') {
            menuItems = this.getCanvasMenuItems();
        } else if (context?.targetType === 'component') {
            menuItems = this.getComponentMenuItems(context);
        }

        return { id: menuId, menuItems };
    }

    filterMenuItem(menuItem: ContextMenuItemDefinition): boolean {
        return menuItem.condition ? menuItem.condition(null) : true;
    }

    menuItemClicked(menuItem: ContextMenuItemDefinition, event: MouseEvent): void {
        menuItem.action?.(null, event);
    }

    hasDeletableSelection(targets: SelectionTarget[]): boolean {
        return areDeletable(targets, this.host?.processGroupId() ?? null, this.canvasRunnables());
    }

    private getCanvasMenuItems(): ContextMenuItemDefinition[] {
        return [
            {
                text: 'Refresh',
                clazz: 'fa fa-refresh',
                condition: () => true,
                action: () => this.refreshAction(),
                shortcut: { control: true, code: 'R' }
            },
            {
                text: 'Leave Group',
                clazz: 'fa fa-level-up',
                condition: () => this.canNavigateToParent(),
                action: () => this.leaveGroupAction(),
                shortcut: { code: 'ESC' }
            },
            { isSeparator: true },
            {
                text: isCurrentProcessGroupConfigurable(this.canvasPermissions(), this.connectorEntity())
                    ? 'Configure'
                    : 'View Configuration',
                clazz: 'fa fa-gear',
                condition: () => !!this.processGroupId() && this.canvasPermissions()?.canRead === true,
                action: () => this.viewCurrentProcessGroupConfigAction()
            },
            {
                text: 'Controller Services',
                clazz: 'fa fa-list',
                condition: () => !!this.processGroupId(),
                action: () => this.controllerServicesAction(this.processGroupId()!)
            },
            { isSeparator: true },
            {
                text: 'Start',
                clazz: 'fa fa-play',
                condition: () => this.inTroubleshooting() && this.processGroupId() !== null,
                action: () => this.commands.startComponents([])
            },
            {
                text: 'Stop',
                clazz: 'fa fa-stop',
                condition: () => this.inTroubleshooting() && this.processGroupId() !== null,
                action: () => this.commands.stopComponents([])
            },
            {
                text: 'Stop Sources',
                clazz: 'fa fa-stop-circle-o',
                condition: () =>
                    this.inTroubleshooting() &&
                    this.processGroupId() !== null &&
                    this.resolvedExecutionEngine() === 'STANDARD',
                action: () => this.commands.stopSources(this.processGroupId()!)
            },
            {
                text: 'Enable',
                clazz: 'fa fa-flash',
                condition: () => this.inTroubleshooting() && this.processGroupId() !== null,
                action: () => this.commands.enableComponents([])
            },
            {
                text: 'Disable',
                clazz: 'icon icon-enable-false',
                condition: () => this.inTroubleshooting() && this.processGroupId() !== null,
                action: () => this.commands.disableComponents([])
            },
            { isSeparator: true },
            {
                text: 'Enable All Controller Services',
                clazz: 'fa fa-flash',
                condition: () => this.inTroubleshooting() && this.processGroupId() !== null,
                action: () => this.commands.enableAllControllerServices(this.processGroupId()!)
            },
            {
                text: 'Disable All Controller Services',
                clazz: 'icon icon-enable-false',
                condition: () => this.inTroubleshooting() && this.processGroupId() !== null,
                action: () => this.commands.disableAllControllerServices(this.processGroupId()!)
            },
            { isSeparator: true },
            {
                text: 'View Status History',
                clazz: 'fa fa-area-chart',
                condition: () => this.canViewCurrentGroupStatusHistory(),
                action: () => this.viewCurrentGroupStatusHistoryAction()
            },
            { isSeparator: true },
            {
                text: 'Clear Bulletins',
                clazz: 'fa fa-eraser',
                condition: () => this.canEdit() && this.hasBulletinsInCurrentGroup(),
                action: () => this.clearBulletinsForCurrentGroupAction()
            },
            { isSeparator: true },
            {
                text: 'Download Flow Definition',
                clazz: 'fa',
                subMenuId: 'download',
                condition: () => this.canDownloadFlow()
            },
            { isSeparator: true },
            {
                text: 'Empty All Queues',
                clazz: 'fa fa-minus-circle',
                condition: () => this.inTroubleshooting() && !!this.processGroupId(),
                action: () => this.emptyAllQueuesAction(this.processGroupId()!)
            },
            { isSeparator: true },
            {
                text: 'Drain',
                clazz: 'fa',
                condition: () => this.canDrain(),
                action: () => this.drainConnectorAction()
            },
            {
                text: 'Cancel Drain',
                clazz: 'fa',
                condition: () => this.canCancelDrain(),
                action: () => this.cancelDrainConnectorAction()
            }
        ];
    }

    private getComponentMenuItems(context: ContextMenuContext): ContextMenuItemDefinition[] {
        const clicked = context.clickedComponent;
        const isSingleSelection = context.selectedComponents.length <= 1;
        const isProcessGroup = clicked?.ui.componentType === ComponentType.ProcessGroup;
        const isConnection = clicked?.ui.componentType === ComponentType.Connection;
        const isFunnel = clicked?.ui.componentType === ComponentType.Funnel;
        const isProvenanceTarget =
            !!clicked &&
            isSingleSelection &&
            !isProcessGroup &&
            !isConnection &&
            clicked.ui.componentType !== ComponentType.RemoteProcessGroup &&
            clicked.ui.componentType !== ComponentType.Label;
        const isConfigurable =
            !!clicked &&
            isComponentConfigurable(
                clicked.entity,
                clicked.ui.componentType,
                this.connectorEntity(),
                this.processGroupId(),
                this.canvasRunnables()
            );
        // A read-only Label dialog shows nothing beyond what the canvas already renders.
        const isConfigurationTarget =
            !!clicked &&
            isSingleSelection &&
            !isFunnel &&
            clicked.entity.permissions.canRead === true &&
            (clicked.ui.componentType !== ComponentType.Label || isConfigurable);
        const operationCandidates = (
            clicked && !context.selectedComponents.some((selected) => selected.entity.id === clicked.entity.id)
                ? [clicked]
                : context.selectedComponents
        ) as SelectionTarget[];

        return [
            {
                text: isConfigurable ? 'Configure' : 'View Configuration',
                clazz: 'fa fa-gear',
                condition: () => isConfigurationTarget,
                action: () => this.viewConfigurationAction(clicked!.entity, clicked!.ui.componentType)
            },
            {
                text: 'Advanced',
                clazz: 'fa fa-cog',
                condition: () =>
                    this.inTroubleshooting() &&
                    !!clicked &&
                    isProcessorDatum(clicked) &&
                    isSingleSelection &&
                    clicked.entity.permissions.canRead === true &&
                    clicked.entity.component?.extensionMissing !== true &&
                    !!clicked.entity.component?.config?.customUiUrl,
                action: () => this.commands.openAdvancedProcessor(clicked!.entity.id)
            },
            {
                text: 'Controller Services',
                clazz: 'fa fa-list',
                condition: () => isProcessGroup && isSingleSelection,
                action: () => this.controllerServicesAction(clicked!.entity.id)
            },
            { isSeparator: true },
            {
                text: 'Enter Group',
                clazz: 'fa fa-sign-in',
                condition: () => isProcessGroup && isSingleSelection,
                action: () => this.enterGroupAction(clicked!.entity.id)
            },
            { isSeparator: true },
            {
                text: 'Start',
                clazz: 'fa fa-play',
                // When every startable component is a Remote Process Group, Enable Transmission is offered instead.
                condition: () =>
                    this.inTroubleshooting() &&
                    areAnyRunnable(operationCandidates) &&
                    !areAllRemoteProcessGroups(getStartable(operationCandidates)),
                action: () => this.commands.startComponents(operationCandidates)
            },
            {
                text: 'Stop',
                clazz: 'fa fa-stop',
                // When every stoppable component is a Remote Process Group, Disable Transmission is offered instead.
                condition: () =>
                    this.inTroubleshooting() &&
                    areAnyStoppable(operationCandidates) &&
                    !areAllRemoteProcessGroups(getStoppable(operationCandidates)),
                action: () => this.commands.stopComponents(operationCandidates)
            },
            {
                text: 'Stop Sources',
                clazz: 'fa fa-stop-circle-o',
                condition: () =>
                    this.inTroubleshooting() &&
                    isProcessGroup &&
                    isSingleSelection &&
                    (clicked!.entity as ProcessGroupEntity).resolvedExecutionEngine === 'STANDARD',
                action: () => this.commands.stopSources(clicked!.entity.id)
            },
            {
                text: 'Run Once',
                clazz: 'fa fa-caret-right',
                condition: () => this.inTroubleshooting() && canRunOnce(operationCandidates),
                action: () => this.commands.runOnce(operationCandidates)
            },
            {
                text: 'Terminate',
                clazz: 'fa fa-hourglass-end',
                condition: () => this.inTroubleshooting() && canTerminate(operationCandidates),
                action: () => this.commands.terminateThreads(operationCandidates)
            },
            {
                text: 'Enable',
                clazz: 'fa fa-flash',
                condition: () => this.inTroubleshooting() && areAllEnableable(operationCandidates),
                action: () => this.commands.enableComponents(operationCandidates)
            },
            {
                text: 'Disable',
                clazz: 'icon icon-enable-false',
                condition: () => this.inTroubleshooting() && areAllDisableable(operationCandidates),
                action: () => this.commands.disableComponents(operationCandidates)
            },
            {
                text: 'Enable Transmission',
                clazz: 'fa fa-bullseye',
                condition: () => this.inTroubleshooting() && areAllStartTransmitting(operationCandidates),
                action: () => this.commands.startComponents(operationCandidates)
            },
            {
                text: 'Disable Transmission',
                clazz: 'icon icon-transmit-false',
                condition: () => this.inTroubleshooting() && areAllStopTransmitting(operationCandidates),
                action: () => this.commands.stopComponents(operationCandidates)
            },
            { isSeparator: true },
            {
                text: 'Enable All Controller Services',
                clazz: 'fa fa-flash',
                condition: () => this.inTroubleshooting() && isProcessGroup && isSingleSelection,
                action: () => this.commands.enableAllControllerServices(clicked!.entity.id)
            },
            {
                text: 'Disable All Controller Services',
                clazz: 'icon icon-enable-false',
                condition: () => this.inTroubleshooting() && isProcessGroup && isSingleSelection,
                action: () => this.commands.disableAllControllerServices(clicked!.entity.id)
            },
            { isSeparator: true },
            {
                text: 'View Data Provenance',
                clazz: 'icon icon-provenance',
                condition: () => isProvenanceTarget && this.canAccessProvenance(),
                action: () => this.viewDataProvenanceAction(clicked!.entity.id, clicked!.ui.componentType)
            },
            { isSeparator: true },
            {
                text: 'View Status History',
                clazz: 'fa fa-area-chart',
                condition: () => isSingleSelection && this.canViewStatusHistory(clicked),
                action: () => this.viewComponentStatusHistoryAction(clicked!)
            },
            {
                text: 'View State',
                clazz: 'fa fa-tasks',
                condition: () =>
                    clicked != null &&
                    isProcessorDatum(clicked) &&
                    isSingleSelection &&
                    clicked.entity.component?.persistsState === true &&
                    clicked.entity.permissions.canRead === true &&
                    clicked.entity.permissions.canWrite === true,
                action: () => this.viewProcessorStateAction(clicked!.entity as ProcessorEntity)
            },
            {
                text: 'List Queue',
                clazz: 'fa fa-list',
                condition: () => isConnection && isSingleSelection,
                action: () => this.listQueueAction(clicked!.entity.id)
            },
            {
                text: 'View Documentation',
                clazz: 'fa fa-book',
                condition: () =>
                    !!clicked &&
                    isProcessorDatum(clicked) &&
                    isSingleSelection &&
                    clicked.entity.permissions.canRead === true,
                action: () => this.viewProcessorDocumentationAction(clicked!.entity as ProcessorEntity)
            },
            { isSeparator: true },
            {
                text: 'Refresh Remote',
                clazz: 'fa fa-refresh',
                condition: () => isSingleSelection && this.canRefreshRemote(clicked),
                action: () => this.refreshRemoteAction(clicked as CanvasRemoteProcessGroup)
            },
            {
                text: 'Remote Ports',
                clazz: 'fa fa-cloud',
                condition: () => isSingleSelection && this.canManageRemotePorts(clicked),
                action: () => this.manageRemotePortsAction(clicked as CanvasRemoteProcessGroup)
            },
            {
                text: 'Change Version',
                clazz: 'fa fa-exchange',
                condition: () => this.canEdit() && canChangeProcessorVersion(operationCandidates),
                action: () => this.commands.changeProcessorVersion(operationCandidates)
            },
            { isSeparator: true },
            {
                text: 'Go To Source',
                clazz: 'fa fa-long-arrow-left',
                condition: () => isConnection && isSingleSelection,
                action: () => this.goToSourceAction((clicked as CanvasConnection).entity)
            },
            {
                text: 'Go To Destination',
                clazz: 'fa fa-long-arrow-right',
                condition: () => isConnection && isSingleSelection,
                action: () => this.goToDestinationAction((clicked as CanvasConnection).entity)
            },
            { isSeparator: true },
            {
                text: 'Align',
                clazz: 'fa',
                subMenuId: 'align',
                condition: () => this.canAlignSelection()
            },
            {
                text: 'Bring To Front',
                clazz: 'fa fa-clone',
                condition: () => this.canEdit() && this.canMoveToFront(operationCandidates),
                action: () => this.commands.moveToFront(operationCandidates)
            },
            {
                text: 'Center In View',
                clazz: 'fa fa-crosshairs',
                condition: () => true,
                action: () => this.centerInViewAction()
            },
            {
                text: 'Change Color',
                clazz: 'fa fa-paint-brush',
                condition: () => this.canEdit() && this.canChangeColor(operationCandidates),
                action: () => this.commands.changeColor(operationCandidates)
            },
            {
                text: 'Clear Bulletins',
                clazz: 'fa fa-eraser',
                condition: () =>
                    this.canEdit() &&
                    isSingleSelection &&
                    !!clicked &&
                    this.canClearBulletins(clicked as SelectionTarget),
                action: () => this.clearBulletinsAction(clicked as SelectionTarget)
            },
            {
                text: 'Go To',
                clazz: 'fa fa-external-link',
                condition: () => isSingleSelection && this.canGoToRemoteProcessGroup(clicked),
                action: () => this.goToRemoteProcessGroupAction(clicked as CanvasRemoteProcessGroup)
            },
            { isSeparator: true },
            {
                text: 'Move To Parent Group',
                clazz: 'fa fa-arrows',
                condition: () => this.canEdit() && this.canMoveToParent(context, operationCandidates),
                action: () => this.commands.moveToParent(operationCandidates)
            },
            {
                text: 'Group',
                clazz: 'fa icon-group',
                condition: () => this.canEdit() && this.canGroup(context, operationCandidates),
                action: () => this.commands.group(operationCandidates)
            },
            { isSeparator: true },
            {
                text: 'Download Flow Definition',
                clazz: 'fa',
                subMenuId: 'download',
                condition: () => this.canDownloadFlow()
            },
            { isSeparator: true },
            {
                text: 'Copy',
                clazz: 'fa fa-copy',
                condition: () => this.inTroubleshooting() && this.canCopy(operationCandidates),
                action: () => this.commands.copy(operationCandidates),
                shortcut: { control: true, code: 'C' }
            },
            { isSeparator: true },
            {
                text: 'Empty Queue',
                clazz: 'fa fa-minus-circle',
                condition: () => this.inTroubleshooting() && isConnection && isSingleSelection,
                action: () => this.emptyQueueAction(clicked!.entity.id)
            },
            {
                text: 'Empty All Queues',
                clazz: 'fa fa-minus-circle',
                condition: () => this.inTroubleshooting() && isProcessGroup && isSingleSelection,
                action: () => this.emptyAllQueuesAction(clicked!.entity.id)
            },
            {
                text: 'Delete',
                clazz: 'fa fa-trash',
                condition: () => this.canEdit() && this.hasDeletableSelection(operationCandidates),
                action: () => this.commands.delete(operationCandidates),
                shortcut: { code: 'DEL' }
            }
        ];
    }

    // =========================================================================
    // Actions shared by the context menu, keyboard shortcuts, and the page
    // =========================================================================

    refreshAction(): void {
        const connectorId = this.connectorId();
        const processGroupId = this.processGroupId();
        if (connectorId && processGroupId) {
            this.store.dispatch(ConnectorCanvasActions.loadConnectorFlow({ connectorId, processGroupId }));
        }
    }

    leaveGroupAction(): void {
        if (this.canNavigateToParent()) {
            this.store.dispatch(ConnectorCanvasActions.leaveProcessGroup());
        }
    }

    enterGroupAction(processGroupId: string): void {
        this.store.dispatch(ConnectorCanvasActions.enterProcessGroup({ request: { id: processGroupId } }));
    }

    viewConfigurationAction(entity: ConnectorCanvasComponentEntity, componentType: ComponentType): void {
        this.store.dispatch(
            ConnectorCanvasActions.viewComponentConfiguration({
                request: { entity, componentType }
            })
        );
    }

    private viewCurrentProcessGroupConfigAction(): void {
        const processGroupId = this.processGroupId();
        if (processGroupId) {
            this.store.dispatch(ConnectorCanvasActions.viewCurrentProcessGroupConfig({ processGroupId }));
        }
    }

    viewDataProvenanceAction(componentId: string, componentType: ComponentType): void {
        this.store.dispatch(
            ConnectorCanvasActions.navigateToProvenanceForComponent({ id: componentId, componentType })
        );
    }

    viewProcessorStateAction(processorEntity: ProcessorEntity): void {
        this.store.dispatch(
            getComponentStateAndOpenDialog({
                request: {
                    componentName: processorEntity.component?.name ?? processorEntity.id,
                    componentId: processorEntity.id,
                    componentType: ComponentType.Processor,
                    canClear: this.canClearProcessorState(processorEntity),
                    connectorId: this.connectorId()
                }
            })
        );
    }

    centerInViewAction(): void {
        this.host?.centerOnSelection();
    }

    viewProcessorDocumentationAction(processorEntity: ProcessorEntity): void {
        const processGroupId = this.processGroupId();
        const component = processorEntity.component;
        if (!processGroupId || !component) {
            return;
        }
        this.store.dispatch(
            navigateToComponentDocumentation({
                request: {
                    parameters: {
                        componentType: ComponentType.Processor,
                        type: component.type,
                        group: component.bundle.group,
                        artifact: component.bundle.artifact,
                        version: component.bundle.version
                    },
                    backNavigation: {
                        route: [
                            '/connectors',
                            this.connectorId(),
                            'canvas',
                            processGroupId,
                            ComponentType.Processor,
                            processorEntity.id
                        ],
                        routeBoundary: ['/documentation'],
                        context: 'Processor'
                    }
                }
            })
        );
    }

    /**
     * Selects a connection's source. A source port inside a Remote Process Group is drawn as the
     * Remote Process Group in the current group.
     */
    goToSourceAction(connection: ConnectionEntity): void {
        const processGroupId = this.processGroupId();
        if (connection.sourceType === getConnectableTypeForSource(ComponentType.RemoteProcessGroup)) {
            if (processGroupId) {
                this.host?.goToComponent({
                    id: connection.sourceGroupId,
                    type: ComponentType.RemoteProcessGroup,
                    groupId: processGroupId
                });
            }
            return;
        }
        const type = getComponentTypeForSource(connection.sourceType);
        if (type) {
            this.host?.goToComponent({ id: connection.sourceId, type, groupId: connection.sourceGroupId });
        }
    }

    /**
     * Selects a connection's destination. See {@link goToSourceAction}.
     */
    goToDestinationAction(connection: ConnectionEntity): void {
        const processGroupId = this.processGroupId();
        if (connection.destinationType === getConnectableTypeForDestination(ComponentType.RemoteProcessGroup)) {
            if (processGroupId) {
                this.host?.goToComponent({
                    id: connection.destinationGroupId,
                    type: ComponentType.RemoteProcessGroup,
                    groupId: processGroupId
                });
            }
            return;
        }
        const type = getComponentTypeForDestination(connection.destinationType);
        if (type) {
            this.host?.goToComponent({
                id: connection.destinationId,
                type,
                groupId: connection.destinationGroupId
            });
        }
    }

    refreshRemoteAction(remoteProcessGroup: CanvasRemoteProcessGroup): void {
        const processGroupId = this.processGroupId();
        if (processGroupId) {
            this.commands.refreshRemote(
                this.connectorId(),
                processGroupId,
                remoteProcessGroup.entity.id,
                remoteProcessGroup.entity.component?.flowRefreshed
            );
        }
    }

    manageRemotePortsAction(remoteProcessGroup: CanvasRemoteProcessGroup): void {
        this.store.dispatch(
            ConnectorCanvasActions.navigateToManageRemotePorts({ request: { rpgId: remoteProcessGroup.entity.id } })
        );
    }

    viewComponentStatusHistoryAction(clicked: CanvasDatum): void {
        this.store.dispatch(
            getStatusHistoryAndOpenDialog({
                request: {
                    source: CONNECTOR_CANVAS_STATUS_HISTORY_SOURCE,
                    componentType: clicked.ui.componentType,
                    componentId: clicked.entity.id,
                    connectorId: this.connectorId()
                }
            })
        );
    }

    viewCurrentGroupStatusHistoryAction(): void {
        const processGroupId = this.processGroupId();
        if (processGroupId) {
            this.store.dispatch(
                getStatusHistoryAndOpenDialog({
                    request: {
                        source: CONNECTOR_CANVAS_STATUS_HISTORY_SOURCE,
                        componentType: ComponentType.ProcessGroup,
                        componentId: processGroupId,
                        connectorId: this.connectorId()
                    }
                })
            );
        }
    }

    goToRemoteProcessGroupAction(remoteProcessGroup: CanvasRemoteProcessGroup): void {
        const uri = remoteProcessGroup.entity.component?.targetUri;
        if (uri) {
            this.store.dispatch(ConnectorCanvasActions.goToRemoteProcessGroup({ request: { uri } }));
        }
    }

    /**
     * Clears the bulletins shown for the target, up to the most recent one the user has seen.
     * A Process Group is cleared as a whole, since its bulletins aggregate those of its descendants.
     */
    clearBulletinsAction(target: SelectionTarget): void {
        const fromTimestamp = this.nifiCommon.getMostRecentBulletinTimestamp(this.bulletinsOf(target));
        if (!fromTimestamp) {
            return;
        }
        if (target.ui.componentType === ComponentType.ProcessGroup) {
            this.commands.clearBulletinsForProcessGroup({ processGroupId: target.entity.id, fromTimestamp });
        } else {
            this.commands.clearBulletinsForComponent({
                uri: target.entity.uri,
                fromTimestamp,
                componentId: target.entity.id,
                componentType: target.ui.componentType
            });
        }
    }

    clearBulletinsForCurrentGroupAction(): void {
        const processGroupId = this.processGroupId();
        const fromTimestamp = this.nifiCommon.getMostRecentBulletinTimestamp(this.bulletinsInCurrentGroup());
        if (processGroupId && fromTimestamp) {
            this.commands.clearBulletinsForProcessGroup({ processGroupId, fromTimestamp });
        }
    }

    alignAction(axis: AlignAxis): void {
        const context = this.currentContext;
        if (context?.targetType === 'component') {
            this.commands.align(context, axis);
        }
    }

    controllerServicesAction(processGroupId: string): void {
        this.store.dispatch(ConnectorCanvasActions.navigateToControllerServices({ processGroupId }));
    }

    downloadFlowAction(includeReferencedServices: boolean): void {
        const connectorId = this.connectorId();
        const processGroupId = this.getDownloadProcessGroupId();
        if (connectorId && processGroupId) {
            this.store.dispatch(
                ConnectorCanvasActions.downloadFlow({
                    request: {
                        connectorId,
                        processGroupId,
                        includeReferencedServices
                    }
                })
            );
        }
    }

    canDrain(): boolean {
        const entity = this.connectorEntity();
        if (!entity || this.entitySaving()) {
            return false;
        }
        return canOperateConnector(entity) && isConnectorActionAllowed(entity, 'DRAIN_FLOWFILES');
    }

    canCancelDrain(): boolean {
        const entity = this.connectorEntity();
        if (!entity || this.entitySaving()) {
            return false;
        }
        return canOperateConnector(entity) && isConnectorActionAllowed(entity, 'CANCEL_DRAIN_FLOWFILES');
    }

    drainConnectorAction(): void {
        const entity = this.connectorEntity();
        if (entity) {
            this.store.dispatch(ConnectorCanvasEntityActions.promptDrainConnector({ connector: entity }));
        }
    }

    cancelDrainConnectorAction(): void {
        const entity = this.connectorEntity();
        if (entity) {
            this.store.dispatch(ConnectorCanvasEntityActions.cancelConnectorDrain({ connector: entity }));
        }
    }

    listQueueAction(connectionId: string): void {
        this.store.dispatch(ConnectorCanvasActions.navigateToQueueListing({ request: { connectionId } }));
    }

    emptyQueueAction(connectionId: string): void {
        this.store.dispatch(
            EmptyQueueActions.promptEmptyQueueRequest({
                request: { connectionId, source: 'connector-canvas' }
            })
        );
    }

    emptyAllQueuesAction(processGroupId: string): void {
        this.store.dispatch(
            EmptyQueueActions.promptEmptyQueuesRequest({
                request: { processGroupId, source: 'connector-canvas' }
            })
        );
    }

    private connectorId(): string {
        return this.host?.connectorId() ?? '';
    }

    private processGroupId(): string | null {
        return this.host?.processGroupId() ?? null;
    }

    private canNavigateToParent(): boolean {
        return this.host?.canNavigateToParent() ?? false;
    }

    /**
     * State can be cleared in troubleshooting, for a processor that is not running and has no
     * active threads.
     */
    private canClearProcessorState(processorEntity: ProcessorEntity): boolean {
        const runStatus = processorEntity.status?.aggregateSnapshot?.runStatus;
        const activeThreadCount = processorEntity.status?.aggregateSnapshot?.activeThreadCount || 0;
        return this.inTroubleshooting() && runStatus !== 'Running' && activeThreadCount === 0;
    }

    private canMoveToFront(targets: SelectionTarget[]): boolean {
        if (targets.length !== 1) {
            return false;
        }
        const target = targets[0];
        return (
            target.entity.permissions.canWrite === true &&
            (target.ui.componentType === ComponentType.Connection || target.ui.componentType === ComponentType.Label)
        );
    }

    private canChangeColor(targets: SelectionTarget[]): boolean {
        if (targets.length !== 1) {
            return false;
        }
        const target = targets[0];
        return (
            target.entity.permissions.canRead === true &&
            target.entity.permissions.canWrite === true &&
            (target.ui.componentType === ComponentType.Processor || target.ui.componentType === ComponentType.Label)
        );
    }

    /**
     * Components can move to the parent group when the current group has a writable parent and the
     * writable selection carries every connection to or from its components.
     */
    private canMoveToParent(context: ContextMenuContext, targets: SelectionTarget[]): boolean {
        return (
            this.canNavigateToParent() &&
            this.breadcrumb()?.parentBreadcrumb?.permissions.canWrite === true &&
            this.canGroup(context, targets)
        );
    }

    private canGroup(context: ContextMenuContext, targets: SelectionTarget[]): boolean {
        return (
            targets.length > 0 &&
            targets.every((target) => target.entity.permissions.canWrite === true) &&
            isSelectionDisconnected(targets, context.allConnections, this.processGroupId())
        );
    }

    private canCopy(targets: SelectionTarget[]): boolean {
        return isClipboardAvailable() && isCopyableTargets(targets, this.processGroupId());
    }

    /**
     * A refresh can start for a readable Remote Process Group that is not already refreshing.
     * Starting a second session while one is active would record the `Refreshing...`
     * placeholder as the original timestamp.
     */
    private canRefreshRemote(clicked: CanvasDatum | undefined): clicked is CanvasRemoteProcessGroup {
        if (!this.inTroubleshooting() || !clicked || !isRemoteProcessGroupDatum(clicked)) {
            return false;
        }
        return (
            clicked.entity.permissions.canRead === true &&
            clicked.entity.component?.flowRefreshed !== REFRESHING_REMOTE_PROCESS_GROUP &&
            this.refreshingRemoteProcessGroupId() !== clicked.entity.id
        );
    }

    /**
     * Remote ports can be listed for a readable Remote Process Group whether or not the Connector is in
     * troubleshooting. The page offers changes only in troubleshooting.
     */
    private canManageRemotePorts(clicked: CanvasDatum | undefined): clicked is CanvasRemoteProcessGroup {
        return !!clicked && isRemoteProcessGroupDatum(clicked) && clicked.entity.permissions.canRead === true;
    }

    /**
     * Status history is read-only telemetry, available whether or not the Connector is in
     * troubleshooting. Only components the user can read are offered.
     */
    private canViewStatusHistory(clicked: CanvasDatum | undefined): boolean {
        if (!clicked || clicked.entity.permissions.canRead !== true) {
            return false;
        }
        switch (clicked.ui.componentType) {
            case ComponentType.Processor:
            case ComponentType.Connection:
            case ComponentType.ProcessGroup:
            case ComponentType.RemoteProcessGroup:
                return true;
            default:
                return false;
        }
    }

    private canViewCurrentGroupStatusHistory(): boolean {
        return !!this.processGroupId() && this.canvasPermissions()?.canRead === true;
    }

    private canGoToRemoteProcessGroup(clicked: CanvasDatum | undefined): clicked is CanvasRemoteProcessGroup {
        return (
            !!clicked &&
            isRemoteProcessGroupDatum(clicked) &&
            clicked.entity.permissions.canRead === true &&
            !!clicked.entity.component?.targetUri
        );
    }

    /**
     * A target's bulletins can be cleared when it carries any and the user can write it. A
     * Process Group is cleared through an endpoint that also requires read access.
     */
    private canClearBulletins(target: SelectionTarget): boolean {
        if (this.bulletinsOf(target).length === 0 || target.entity.permissions.canWrite !== true) {
            return false;
        }
        return target.ui.componentType !== ComponentType.ProcessGroup || target.entity.permissions.canRead === true;
    }

    private hasBulletinsInCurrentGroup(): boolean {
        return !!this.processGroupId() && this.bulletinsInCurrentGroup().length > 0;
    }

    private bulletinsOf(target: SelectionTarget): BulletinEntity[] {
        return target.entity.bulletins ?? [];
    }

    private bulletinsInCurrentGroup(): BulletinEntity[] {
        return [...this.processors(), ...this.ports(), ...this.processGroups(), ...this.remoteProcessGroups()].flatMap(
            (entity) => entity.bulletins ?? []
        );
    }

    private canAlignSelection(): boolean {
        const context = this.currentContext;
        return (
            context?.targetType === 'component' &&
            this.canEdit() &&
            !this.canvasSaving() &&
            canAlign(context.selectedComponents as SelectionTarget[])
        );
    }

    private canDownloadFlow(): boolean {
        return this.connectorEntity()?.permissions.canRead === true && this.getDownloadProcessGroupId() !== null;
    }

    private getDownloadProcessGroupId(): string | null {
        const context = this.currentContext;
        if (context?.targetType === 'canvas') {
            return this.processGroupId();
        }

        if (context?.targetType === 'component') {
            const clicked = context.clickedComponent;
            if (context.selectedComponents.length <= 1 && clicked?.ui.componentType === ComponentType.ProcessGroup) {
                return clicked.entity.id;
            }
        }

        return null;
    }
}
