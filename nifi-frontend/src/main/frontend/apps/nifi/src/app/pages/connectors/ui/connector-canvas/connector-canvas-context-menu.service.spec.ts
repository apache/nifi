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

import { TestBed } from '@angular/core/testing';
import { MockStore, provideMockStore } from '@ngrx/store/testing';
import { BulletinEntity, ComponentType, Permissions, ResolvedExecutionEngine } from '@nifi/shared';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { selectCurrentUser } from '../../../../state/current-user/current-user.selectors';
import { BreadcrumbEntity } from '../../../../state/shared';
import { CanvasConnection, ContextMenuContext } from '../../../../ui/common/canvas/canvas.types';
import { ContextMenuItemDefinition } from '../../../../ui/common/context-menu/context-menu.component';
import { SelectionTarget } from '../../../../ui/common/canvas/utils/selection.utils';
import { getStatusHistoryAndOpenDialog } from '../../../../state/status-history/status-history.actions';
import * as ConnectorCanvasActions from '../../state/connector-canvas/connector-canvas.actions';
import { navigateToComponentDocumentation } from '../../../../state/documentation/documentation.actions';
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
import { CanvasRunnables } from '../../../../ui/common/canvas/utils/deletion.utils';
import {
    selectConnectorCanvasEntity,
    selectConnectorCanvasEntitySaving
} from '../../state/connector-canvas-entity/connector-canvas-entity.selectors';
import { ConnectorCanvasCommands } from './connector-canvas-commands.service';
import { ConnectorCanvasContextMenu } from './connector-canvas-context-menu.service';

interface SetupOptions {
    state?: string;
    canvasPermissions?: Permissions | null;
    saving?: boolean;
    refreshingRemoteProcessGroupId?: string | null;
    /** Bulletins carried by the components of the current process group. */
    currentGroupBulletins?: BulletinEntity[];
    canvasRunnables?: CanvasRunnables;
    resolvedExecutionEngine?: ResolvedExecutionEngine | null;
    breadcrumb?: BreadcrumbEntity | null;
    canNavigateToParent?: boolean;
}

function target(id: string, componentType: ComponentType, canWrite = true): SelectionTarget {
    return {
        entity: {
            id,
            permissions: { canRead: true, canWrite },
            revision: { version: 1 },
            component: {}
        },
        ui: { componentType }
    } as SelectionTarget;
}

function componentContext(clicked: SelectionTarget, selectedComponents: SelectionTarget[]): ContextMenuContext {
    return {
        targetType: 'component',
        clickedComponent: clicked,
        selectedComponents,
        processGroupId: 'pg-1',
        allConnections: []
    } as unknown as ContextMenuContext;
}

function canvasContext(): ContextMenuContext {
    return {
        targetType: 'canvas',
        clickedComponent: undefined,
        selectedComponents: [],
        processGroupId: 'pg-1',
        allConnections: []
    } as unknown as ContextMenuContext;
}

async function setup(options: SetupOptions = {}) {
    const commands = {
        delete: vi.fn(),
        align: vi.fn(),
        refreshRemote: vi.fn(),
        startComponents: vi.fn(),
        stopComponents: vi.fn(),
        clearBulletinsForComponent: vi.fn(),
        clearBulletinsForProcessGroup: vi.fn(),
        stopSources: vi.fn(),
        enableAllControllerServices: vi.fn(),
        disableAllControllerServices: vi.fn(),
        copy: vi.fn(),
        group: vi.fn(),
        moveToParent: vi.fn(),
        moveToFront: vi.fn(),
        changeColor: vi.fn(),
        changeProcessorVersion: vi.fn()
    };
    await TestBed.configureTestingModule({
        providers: [
            ConnectorCanvasContextMenu,
            { provide: ConnectorCanvasCommands, useValue: commands },
            provideMockStore({
                selectors: [
                    {
                        selector: selectConnectorCanvasEntity,
                        value: {
                            permissions: { canRead: true },
                            component: { state: options.state ?? 'TROUBLESHOOTING' }
                        }
                    },
                    { selector: selectConnectorCanvasEntitySaving, value: false },
                    { selector: selectSaving, value: options.saving ?? false },
                    {
                        selector: selectRefreshingRemoteProcessGroupId,
                        value: options.refreshingRemoteProcessGroupId ?? null
                    },
                    {
                        selector: selectConnectorCanvasPermissions,
                        value:
                            options.canvasPermissions === undefined
                                ? { canRead: true, canWrite: true }
                                : options.canvasPermissions
                    },
                    { selector: selectCurrentUser, value: { provenancePermissions: { canRead: true } } },
                    {
                        selector: selectProcessors,
                        value: options.currentGroupBulletins
                            ? [{ id: 'proc-in-group', bulletins: options.currentGroupBulletins }]
                            : []
                    },
                    { selector: selectAllPorts, value: [] },
                    {
                        selector: selectCanvasRunnables,
                        value: options.canvasRunnables ?? { processors: [], inputPorts: [], outputPorts: [] }
                    },
                    { selector: selectProcessGroups, value: [] },
                    { selector: selectRemoteProcessGroups, value: [] },
                    { selector: selectResolvedExecutionEngine, value: options.resolvedExecutionEngine ?? null },
                    { selector: selectBreadcrumbs, value: options.breadcrumb ?? null }
                ]
            })
        ]
    }).compileComponents();

    const contextMenu = TestBed.inject(ConnectorCanvasContextMenu);
    const dispatch = vi.spyOn(TestBed.inject(MockStore), 'dispatch');
    const host = {
        connectorId: () => 'connector-1',
        processGroupId: () => 'pg-1',
        canNavigateToParent: () => options.canNavigateToParent ?? false,
        centerOnSelection: vi.fn(),
        goToComponent: vi.fn()
    };
    contextMenu.setHost(host);

    const visibleItems = (context: ContextMenuContext): ContextMenuItemDefinition[] => {
        contextMenu.setContext(context);
        return (contextMenu.getMenu('root')?.menuItems ?? []).filter(
            (item) => !item.isSeparator && contextMenu.filterMenuItem(item)
        );
    };
    const deleteItem = (context: ContextMenuContext) => visibleItems(context).find((item) => item.text === 'Delete');
    const alignItem = (context: ContextMenuContext) => visibleItems(context).find((item) => item.text === 'Align');
    const refreshRemoteItem = (context: ContextMenuContext) =>
        visibleItems(context).find((item) => item.text === 'Refresh Remote');
    const itemTexts = (context: ContextMenuContext) => visibleItems(context).map((item) => item.text);
    const itemNamed = (context: ContextMenuContext, text: string) =>
        visibleItems(context).find((item) => item.text === text);

    return { contextMenu, commands, dispatch, host, deleteItem, alignItem, refreshRemoteItem, itemTexts, itemNamed };
}

describe('ConnectorCanvasContextMenu', () => {
    beforeEach(() => {
        TestBed.resetTestingModule();
        vi.clearAllMocks();
    });

    describe('Delete', () => {
        it('deletes the selection when editable and every selected component is writable', async () => {
            const { commands, deleteItem } = await setup();
            const selection = [target('proc-1', ComponentType.Processor), target('funnel-1', ComponentType.Funnel)];

            const item = deleteItem(componentContext(selection[0], selection));
            item?.action?.(null, new MouseEvent('click'));

            expect(item).toBeDefined();
            expect(commands.delete).toHaveBeenCalledWith(selection);
        });

        it('offers delete for an existing remote process group', async () => {
            const { deleteItem } = await setup();
            const rpg = target('rpg-1', ComponentType.RemoteProcessGroup);

            expect(deleteItem(componentContext(rpg, [rpg]))).toBeDefined();
        });

        it('deletes the clicked component when it is outside the selection', async () => {
            const { commands, deleteItem } = await setup();
            const clicked = target('proc-2', ComponentType.Processor);

            deleteItem(componentContext(clicked, [target('proc-1', ComponentType.Processor)]))?.action?.(
                null,
                new MouseEvent('click')
            );

            expect(commands.delete).toHaveBeenCalledWith([clicked]);
        });

        it('hides delete when any selected component is not writable', async () => {
            const { deleteItem } = await setup();
            const selection = [
                target('proc-1', ComponentType.Processor),
                target('proc-2', ComponentType.Processor, false)
            ];

            expect(deleteItem(componentContext(selection[0], selection))).toBeUndefined();
        });

        it('hides delete when a selected processor is running', async () => {
            const { deleteItem } = await setup();
            const running = {
                ...target('proc-1', ComponentType.Processor),
                entity: {
                    ...target('proc-1', ComponentType.Processor).entity,
                    status: { aggregateSnapshot: { runStatus: 'Running', activeThreadCount: 0 } }
                }
            } as SelectionTarget;

            expect(deleteItem(componentContext(running, [running]))).toBeUndefined();
        });

        it('hides delete for a connection whose source is running on the canvas', async () => {
            const { deleteItem } = await setup({
                canvasRunnables: {
                    processors: [
                        { id: 'proc-1', status: { aggregateSnapshot: { runStatus: 'Running', activeThreadCount: 0 } } }
                    ],
                    inputPorts: [],
                    outputPorts: []
                } as unknown as CanvasRunnables
            });
            const connection = {
                ...target('conn-1', ComponentType.Connection),
                entity: {
                    ...target('conn-1', ComponentType.Connection).entity,
                    component: {
                        source: { id: 'proc-1', type: 'PROCESSOR', groupId: 'pg-1', running: false },
                        destination: { id: 'proc-2', type: 'PROCESSOR', groupId: 'pg-1', running: false }
                    }
                }
            } as SelectionTarget;

            expect(deleteItem(componentContext(connection, [connection]))).toBeUndefined();
        });

        it('hides delete outside troubleshooting', async () => {
            const { deleteItem } = await setup({ state: 'RUNNING' });
            const processor = target('proc-1', ComponentType.Processor);

            expect(deleteItem(componentContext(processor, [processor]))).toBeUndefined();
        });

        it('hides delete when the process group is not writable', async () => {
            const { deleteItem } = await setup({ canvasPermissions: { canRead: true, canWrite: false } });
            const processor = target('proc-1', ComponentType.Processor);

            expect(deleteItem(componentContext(processor, [processor]))).toBeUndefined();
        });
    });

    describe('Align', () => {
        const pair = () => [target('proc-1', ComponentType.Processor), target('funnel-1', ComponentType.Funnel)];

        it('offers align for two writable components while editable', async () => {
            const { alignItem } = await setup();
            const selection = pair();

            const item = alignItem(componentContext(selection[0], selection));

            expect(item?.subMenuId).toBe('align');
        });

        it.each([
            ['outside troubleshooting', { state: 'RUNNING' }],
            ['when the process group is not writable', { canvasPermissions: { canRead: true, canWrite: false } }],
            ['while positions are saving', { saving: true }]
        ])('hides align %s', async (_label, options: SetupOptions) => {
            const { alignItem } = await setup(options);
            const selection = pair();

            expect(alignItem(componentContext(selection[0], selection))).toBeUndefined();
        });

        it('hides align for a single component', async () => {
            const { alignItem } = await setup();
            const processor = target('proc-1', ComponentType.Processor);

            expect(alignItem(componentContext(processor, [processor]))).toBeUndefined();
        });

        it('hides align when any selected item is not writable', async () => {
            const { alignItem } = await setup();
            const selection = [
                target('proc-1', ComponentType.Processor),
                target('proc-2', ComponentType.Processor, false)
            ];

            expect(alignItem(componentContext(selection[0], selection))).toBeUndefined();
        });

        it.each([
            ['Horizontally', 'horizontal'],
            ['Vertically', 'vertical']
        ])('aligns %s through the commands', async (text, axis) => {
            const { contextMenu, commands } = await setup();
            const selection = pair();
            const context = componentContext(selection[0], selection);
            contextMenu.setContext(context);

            const item = contextMenu.getMenu('align')?.menuItems.find((menuItem) => menuItem.text === text);
            item?.action?.(null, new MouseEvent('click'));

            expect(contextMenu.filterMenuItem(item!)).toBe(true);
            expect(commands.align).toHaveBeenCalledWith(context, axis);
        });
    });

    describe('Refresh Remote', () => {
        function remoteProcessGroup(id = 'rpg-1', flowRefreshed: string | null = 'T1', canRead = true) {
            return {
                entity: {
                    id,
                    permissions: { canRead, canWrite: true },
                    revision: { version: 1 },
                    component: { flowRefreshed: flowRefreshed ?? undefined }
                },
                ui: { componentType: ComponentType.RemoteProcessGroup }
            } as unknown as SelectionTarget;
        }

        it('refreshes a single readable Remote Process Group through the commands', async () => {
            const { commands, refreshRemoteItem } = await setup();
            const rpg = remoteProcessGroup();

            refreshRemoteItem(componentContext(rpg, [rpg]))?.action?.(null, new MouseEvent('click'));

            expect(commands.refreshRemote).toHaveBeenCalledWith('connector-1', 'pg-1', 'rpg-1', 'T1');
        });

        it('refreshes a Remote Process Group that has never been refreshed', async () => {
            const { commands, refreshRemoteItem } = await setup();
            const rpg = remoteProcessGroup('rpg-1', null);

            refreshRemoteItem(componentContext(rpg, [rpg]))?.action?.(null, new MouseEvent('click'));

            expect(commands.refreshRemote).toHaveBeenCalledWith('connector-1', 'pg-1', 'rpg-1', undefined);
        });

        it('hides refresh outside troubleshooting', async () => {
            const { refreshRemoteItem } = await setup({ state: 'RUNNING' });
            const rpg = remoteProcessGroup();

            expect(refreshRemoteItem(componentContext(rpg, [rpg]))).toBeUndefined();
        });

        it('hides refresh for a multi-selection', async () => {
            const { refreshRemoteItem } = await setup();
            const rpg = remoteProcessGroup();

            expect(refreshRemoteItem(componentContext(rpg, [rpg, remoteProcessGroup('rpg-2')]))).toBeUndefined();
        });

        it('hides refresh for a component that is not a Remote Process Group', async () => {
            const { refreshRemoteItem } = await setup();
            const processor = target('proc-1', ComponentType.Processor);

            expect(refreshRemoteItem(componentContext(processor, [processor]))).toBeUndefined();
        });

        it.each([
            ['is not readable', remoteProcessGroup('rpg-1', 'T1', false)],
            ['is already refreshing', remoteProcessGroup('rpg-1', 'Refreshing...')]
        ])('hides refresh when the Remote Process Group %s', async (_label, rpg) => {
            const { refreshRemoteItem } = await setup();

            expect(refreshRemoteItem(componentContext(rpg, [rpg]))).toBeUndefined();
        });

        it('hides refresh while a session is active for the Remote Process Group', async () => {
            const { refreshRemoteItem } = await setup({ refreshingRemoteProcessGroupId: 'rpg-1' });
            const rpg = remoteProcessGroup();

            expect(refreshRemoteItem(componentContext(rpg, [rpg]))).toBeUndefined();
        });
    });

    describe('Remote Process Group transmission', () => {
        function remoteProcessGroup(transmissionStatus: string, id = 'rpg-1') {
            return {
                entity: {
                    id,
                    permissions: { canRead: true, canWrite: true },
                    revision: { version: 1 },
                    status: { transmissionStatus, aggregateSnapshot: { activeThreadCount: 0 } },
                    component: {}
                },
                ui: { componentType: ComponentType.RemoteProcessGroup }
            } as unknown as SelectionTarget;
        }

        function processor(id = 'proc-1') {
            return {
                entity: {
                    id,
                    permissions: { canRead: true, canWrite: true },
                    revision: { version: 1 },
                    status: { aggregateSnapshot: { runStatus: 'Stopped', activeThreadCount: 0 } },
                    component: {}
                },
                ui: { componentType: ComponentType.Processor }
            } as unknown as SelectionTarget;
        }

        it('offers Enable Transmission instead of Start for a Remote Process Group that is not transmitting', async () => {
            const { itemTexts, itemNamed, commands } = await setup();
            const rpg = remoteProcessGroup('NotTransmitting');
            const context = componentContext(rpg, [rpg]);

            expect(itemTexts(context)).toContain('Enable Transmission');
            expect(itemTexts(context)).not.toContain('Start');
            expect(itemTexts(context)).not.toContain('Disable Transmission');

            itemNamed(context, 'Enable Transmission')?.action?.(null, new MouseEvent('click'));

            expect(commands.startComponents).toHaveBeenCalledWith([rpg]);
        });

        it('offers Disable Transmission instead of Stop for a Remote Process Group that is transmitting', async () => {
            const { itemTexts, itemNamed, commands } = await setup();
            const rpg = remoteProcessGroup('Transmitting');
            const context = componentContext(rpg, [rpg]);

            expect(itemTexts(context)).toContain('Disable Transmission');
            expect(itemTexts(context)).not.toContain('Stop');
            expect(itemTexts(context)).not.toContain('Enable Transmission');

            itemNamed(context, 'Disable Transmission')?.action?.(null, new MouseEvent('click'));

            expect(commands.stopComponents).toHaveBeenCalledWith([rpg]);
        });

        it('offers Enable Transmission for a selection of Remote Process Groups', async () => {
            const { itemTexts } = await setup();
            const first = remoteProcessGroup('NotTransmitting', 'rpg-1');
            const second = remoteProcessGroup('NotTransmitting', 'rpg-2');

            const texts = itemTexts(componentContext(first, [first, second]));

            expect(texts).toContain('Enable Transmission');
            expect(texts).not.toContain('Start');
        });

        it('offers Start but not Enable Transmission for a mixed selection', async () => {
            const { itemTexts } = await setup();
            const rpg = remoteProcessGroup('NotTransmitting');
            const stoppedProcessor = processor();

            const texts = itemTexts(componentContext(rpg, [rpg, stoppedProcessor]));

            expect(texts).toContain('Start');
            expect(texts).not.toContain('Enable Transmission');
        });

        it('offers Start and not the transmission entries for a processor', async () => {
            const { itemTexts } = await setup();
            const stoppedProcessor = processor();

            const texts = itemTexts(componentContext(stoppedProcessor, [stoppedProcessor]));

            expect(texts).toContain('Start');
            expect(texts).not.toContain('Enable Transmission');
            expect(texts).not.toContain('Disable Transmission');
        });

        it('hides the transmission entries outside troubleshooting', async () => {
            const { itemTexts } = await setup({ state: 'RUNNING' });
            const rpg = remoteProcessGroup('NotTransmitting');

            const texts = itemTexts(componentContext(rpg, [rpg]));

            expect(texts).not.toContain('Enable Transmission');
            expect(texts).not.toContain('Disable Transmission');
        });
    });

    describe('View Status History', () => {
        function readable(componentType: ComponentType, id = 'component-1', canRead = true) {
            return {
                entity: { id, permissions: { canRead, canWrite: false }, revision: { version: 1 }, component: {} },
                ui: { componentType }
            } as unknown as SelectionTarget;
        }

        it.each([
            ComponentType.Processor,
            ComponentType.Connection,
            ComponentType.ProcessGroup,
            ComponentType.RemoteProcessGroup
        ])('is offered for a readable %s outside troubleshooting', async (componentType) => {
            const { itemTexts } = await setup({ state: 'RUNNING' });
            const clicked = readable(componentType);

            expect(itemTexts(componentContext(clicked, [clicked]))).toContain('View Status History');
        });

        it.each([ComponentType.Label, ComponentType.Funnel, ComponentType.InputPort])(
            'is not offered for a %s',
            async (componentType) => {
                const { itemTexts } = await setup();
                const clicked = readable(componentType);

                expect(itemTexts(componentContext(clicked, [clicked]))).not.toContain('View Status History');
            }
        );

        it('is not offered for a component that cannot be read', async () => {
            const { itemTexts } = await setup();
            const clicked = readable(ComponentType.Processor, 'component-1', false);

            expect(itemTexts(componentContext(clicked, [clicked]))).not.toContain('View Status History');
        });

        it('is not offered for a multiple selection', async () => {
            const { itemTexts } = await setup();
            const first = readable(ComponentType.Processor, 'a');
            const second = readable(ComponentType.Processor, 'b');

            expect(itemTexts(componentContext(first, [first, second]))).not.toContain('View Status History');
        });

        it('opens the status history of the clicked component through the Connector endpoint', async () => {
            const { itemNamed, dispatch } = await setup();
            const clicked = readable(ComponentType.Processor, 'proc-1');

            itemNamed(componentContext(clicked, [clicked]), 'View Status History')!.action!(
                null,
                new MouseEvent('click')
            );

            expect(dispatch).toHaveBeenCalledWith(
                getStatusHistoryAndOpenDialog({
                    request: {
                        source: 'connector-canvas',
                        componentType: ComponentType.Processor,
                        componentId: 'proc-1',
                        connectorId: 'connector-1'
                    }
                })
            );
        });

        it('opens the status history of the current process group from the canvas background', async () => {
            const { itemNamed, dispatch } = await setup({ state: 'RUNNING' });

            itemNamed(canvasContext(), 'View Status History')!.action!(null, new MouseEvent('click'));

            expect(dispatch).toHaveBeenCalledWith(
                getStatusHistoryAndOpenDialog({
                    request: {
                        source: 'connector-canvas',
                        componentType: ComponentType.ProcessGroup,
                        componentId: 'pg-1',
                        connectorId: 'connector-1'
                    }
                })
            );
        });

        it('is not offered on the canvas background without read permission', async () => {
            const { itemTexts } = await setup({ canvasPermissions: { canRead: false, canWrite: false } });

            expect(itemTexts(canvasContext())).not.toContain('View Status History');
        });
    });

    describe('Go To', () => {
        function remoteProcessGroup(targetUri: string | undefined, canRead = true) {
            return {
                entity: {
                    id: 'rpg-1',
                    permissions: { canRead, canWrite: true },
                    revision: { version: 1 },
                    component: { targetUri }
                },
                ui: { componentType: ComponentType.RemoteProcessGroup }
            } as unknown as SelectionTarget;
        }

        it('opens the target URI of a readable Remote Process Group', async () => {
            const { itemNamed, dispatch } = await setup({ state: 'RUNNING' });
            const rpg = remoteProcessGroup('https://remote.example.com/nifi');

            itemNamed(componentContext(rpg, [rpg]), 'Go To')!.action!(null, new MouseEvent('click'));

            expect(dispatch).toHaveBeenCalledWith(
                ConnectorCanvasActions.goToRemoteProcessGroup({ request: { uri: 'https://remote.example.com/nifi' } })
            );
        });

        it('is not offered without a target URI', async () => {
            const { itemTexts } = await setup();
            const rpg = remoteProcessGroup(undefined);

            expect(itemTexts(componentContext(rpg, [rpg]))).not.toContain('Go To');
        });

        it('is not offered when the Remote Process Group cannot be read', async () => {
            const { itemTexts } = await setup();
            const rpg = remoteProcessGroup('https://remote.example.com/nifi', false);

            expect(itemTexts(componentContext(rpg, [rpg]))).not.toContain('Go To');
        });

        it('is not offered for other components', async () => {
            const { itemTexts } = await setup();
            const clicked = target('proc-1', ComponentType.Processor);

            expect(itemTexts(componentContext(clicked, [clicked]))).not.toContain('Go To');
        });
    });

    describe('Remote Ports', () => {
        function remoteProcessGroup(id = 'rpg-1', canRead = true) {
            return {
                entity: {
                    id,
                    permissions: { canRead, canWrite: true },
                    revision: { version: 1 },
                    component: {}
                },
                ui: { componentType: ComponentType.RemoteProcessGroup }
            } as unknown as SelectionTarget;
        }

        it('navigates to the remote ports of a single readable Remote Process Group', async () => {
            const { itemNamed, dispatch } = await setup();
            const rpg = remoteProcessGroup();

            itemNamed(componentContext(rpg, [rpg]), 'Remote Ports')!.action!(null, new MouseEvent('click'));

            expect(dispatch).toHaveBeenCalledWith(
                ConnectorCanvasActions.navigateToManageRemotePorts({ request: { rpgId: 'rpg-1' } })
            );
        });

        it('is offered after Refresh Remote', async () => {
            const { itemTexts } = await setup();
            const rpg = remoteProcessGroup();
            const texts = itemTexts(componentContext(rpg, [rpg]));

            expect(texts.indexOf('Remote Ports')).toBe(texts.indexOf('Refresh Remote') + 1);
        });

        it('is offered outside troubleshooting', async () => {
            const { itemTexts } = await setup({ state: 'RUNNING' });
            const rpg = remoteProcessGroup();

            expect(itemTexts(componentContext(rpg, [rpg]))).toContain('Remote Ports');
        });

        it('is not offered for a multi-selection', async () => {
            const { itemTexts } = await setup();
            const rpg = remoteProcessGroup();

            expect(itemTexts(componentContext(rpg, [rpg, remoteProcessGroup('rpg-2')]))).not.toContain('Remote Ports');
        });

        it('is not offered when the Remote Process Group cannot be read', async () => {
            const { itemTexts } = await setup();
            const rpg = remoteProcessGroup('rpg-1', false);

            expect(itemTexts(componentContext(rpg, [rpg]))).not.toContain('Remote Ports');
        });

        it('is not offered for other components', async () => {
            const { itemTexts } = await setup();
            const clicked = target('proc-1', ComponentType.Processor);

            expect(itemTexts(componentContext(clicked, [clicked]))).not.toContain('Remote Ports');
        });
    });

    describe('Clear Bulletins', () => {
        const older: BulletinEntity = { id: 1, timestampIso: '2026-01-01T10:00:00.000Z' } as BulletinEntity;
        const newer: BulletinEntity = { id: 2, timestampIso: '2026-01-01T11:00:00.000Z' } as BulletinEntity;

        function withBulletins(
            componentType: ComponentType,
            bulletins: BulletinEntity[] | undefined,
            options: { id?: string; canWrite?: boolean } = {}
        ) {
            const { id = 'component-1', canWrite = true } = options;
            return {
                entity: {
                    id,
                    uri: `https://nifi/nifi-api/components/${id}`,
                    permissions: { canRead: true, canWrite },
                    revision: { version: 1 },
                    bulletins,
                    component: {}
                },
                ui: { componentType }
            } as unknown as SelectionTarget;
        }

        it('clears the bulletins of a component up to its most recent bulletin', async () => {
            const { itemNamed, commands } = await setup();
            const clicked = withBulletins(ComponentType.Processor, [older, newer], { id: 'proc-1' });

            itemNamed(componentContext(clicked, [clicked]), 'Clear Bulletins')!.action!(null, new MouseEvent('click'));

            expect(commands.clearBulletinsForComponent).toHaveBeenCalledWith({
                uri: 'https://nifi/nifi-api/components/proc-1',
                fromTimestamp: newer.timestampIso,
                componentId: 'proc-1',
                componentType: ComponentType.Processor
            });
        });

        it('clears a process group as a whole', async () => {
            const { itemNamed, commands } = await setup();
            const clicked = withBulletins(ComponentType.ProcessGroup, [older], { id: 'child-pg' });

            itemNamed(componentContext(clicked, [clicked]), 'Clear Bulletins')!.action!(null, new MouseEvent('click'));

            expect(commands.clearBulletinsForProcessGroup).toHaveBeenCalledWith({
                processGroupId: 'child-pg',
                fromTimestamp: older.timestampIso
            });
            expect(commands.clearBulletinsForComponent).not.toHaveBeenCalled();
        });

        it('is not offered when the component has no bulletins', async () => {
            const { itemTexts } = await setup();
            const clicked = withBulletins(ComponentType.Processor, []);

            expect(itemTexts(componentContext(clicked, [clicked]))).not.toContain('Clear Bulletins');
        });

        it('is not offered outside troubleshooting', async () => {
            const { itemTexts } = await setup({ state: 'RUNNING' });
            const clicked = withBulletins(ComponentType.Processor, [older]);

            expect(itemTexts(componentContext(clicked, [clicked]))).not.toContain('Clear Bulletins');
        });

        it.each([ComponentType.Processor, ComponentType.ProcessGroup])(
            'is not offered for a %s the user cannot write',
            async (componentType) => {
                const { itemTexts } = await setup();
                const clicked = withBulletins(componentType, [older], { canWrite: false });

                expect(itemTexts(componentContext(clicked, [clicked]))).not.toContain('Clear Bulletins');
            }
        );

        it('is not offered for a multiple selection', async () => {
            const { itemTexts } = await setup();
            const first = withBulletins(ComponentType.Processor, [older], { id: 'proc-1' });
            const second = withBulletins(ComponentType.Processor, [newer], { id: 'proc-2' });

            expect(itemTexts(componentContext(first, [first, second]))).not.toContain('Clear Bulletins');
        });

        it('clears the current process group from the canvas background', async () => {
            const { itemNamed, commands } = await setup({ currentGroupBulletins: [older, newer] });

            itemNamed(canvasContext(), 'Clear Bulletins')!.action!(null, new MouseEvent('click'));

            expect(commands.clearBulletinsForProcessGroup).toHaveBeenCalledWith({
                processGroupId: 'pg-1',
                fromTimestamp: newer.timestampIso
            });
        });

        it('is not offered on the canvas background when no component has bulletins', async () => {
            const { itemTexts } = await setup();

            expect(itemTexts(canvasContext())).not.toContain('Clear Bulletins');
        });
    });

    describe('Configure', () => {
        function connectionTarget(): SelectionTarget {
            const connection = target('conn-1', ComponentType.Connection);
            return {
                ...connection,
                entity: {
                    ...connection.entity,
                    component: {
                        source: { id: 'proc-1', type: 'PROCESSOR', groupId: 'pg-1', running: false },
                        destination: { id: 'proc-2', type: 'PROCESSOR', groupId: 'pg-1', running: false }
                    }
                }
            } as SelectionTarget;
        }

        function running(selectionTarget: SelectionTarget): SelectionTarget {
            return {
                ...selectionTarget,
                entity: {
                    ...selectionTarget.entity,
                    status: { aggregateSnapshot: { runStatus: 'Running', activeThreadCount: 1 } }
                }
            } as SelectionTarget;
        }

        it('offers Configure for a writable processor while troubleshooting', async () => {
            const { dispatch, itemNamed } = await setup();
            const processor = target('proc-1', ComponentType.Processor);

            itemNamed(componentContext(processor, [processor]), 'Configure')?.action?.(null, new MouseEvent('click'));

            expect(dispatch).toHaveBeenCalledWith(
                ConnectorCanvasActions.viewComponentConfiguration({
                    request: { entity: processor.entity, componentType: ComponentType.Processor }
                })
            );
        });

        it('offers View Configuration for a running processor', async () => {
            const { itemTexts } = await setup();
            const processor = running(target('proc-1', ComponentType.Processor));

            const texts = itemTexts(componentContext(processor, [processor]));

            expect(texts).toContain('View Configuration');
            expect(texts).not.toContain('Configure');
        });

        it('offers View Configuration outside of troubleshooting', async () => {
            const { itemTexts } = await setup({ state: 'RUNNING' });
            const port = target('port-1', ComponentType.InputPort);

            expect(itemTexts(componentContext(port, [port]))).toContain('View Configuration');
        });

        it('offers View Configuration for a component the user cannot write', async () => {
            const { itemTexts } = await setup();
            const processGroup = target('pg-2', ComponentType.ProcessGroup, false);

            expect(itemTexts(componentContext(processGroup, [processGroup]))).toContain('View Configuration');
        });

        it('offers Configure for a label only while it is configurable', async () => {
            const troubleshooting = await setup();
            const label = target('label-1', ComponentType.Label);
            expect(troubleshooting.itemTexts(componentContext(label, [label]))).toContain('Configure');

            TestBed.resetTestingModule();
            const running = await setup({ state: 'RUNNING' });
            const texts = running.itemTexts(componentContext(label, [label]));
            expect(texts).not.toContain('Configure');
            expect(texts).not.toContain('View Configuration');
        });

        it('offers Configure for a connection between stopped components', async () => {
            const { itemTexts } = await setup();
            const connection = connectionTarget();

            expect(itemTexts(componentContext(connection, [connection]))).toContain('Configure');
        });

        it('offers View Configuration for a connection whose source is running on the canvas', async () => {
            const { itemTexts } = await setup({
                canvasRunnables: {
                    processors: [
                        { id: 'proc-1', status: { aggregateSnapshot: { runStatus: 'Running', activeThreadCount: 0 } } }
                    ],
                    inputPorts: [],
                    outputPorts: []
                } as unknown as CanvasRunnables
            });
            const connection = connectionTarget();

            const texts = itemTexts(componentContext(connection, [connection]));

            expect(texts).toContain('View Configuration');
            expect(texts).not.toContain('Configure');
        });

        it('offers Configure for the current process group while troubleshooting', async () => {
            const { dispatch, itemNamed } = await setup();

            itemNamed(canvasContext(), 'Configure')?.action?.(null, new MouseEvent('click'));

            expect(dispatch).toHaveBeenCalledWith(
                ConnectorCanvasActions.viewCurrentProcessGroupConfig({ processGroupId: 'pg-1' })
            );
        });

        it('offers View Configuration for the current process group outside of troubleshooting', async () => {
            const { itemTexts } = await setup({ state: 'RUNNING' });

            const texts = itemTexts(canvasContext());

            expect(texts).toContain('View Configuration');
            expect(texts).not.toContain('Configure');
        });

        it('hides the current process group configuration when the group is not readable', async () => {
            const { itemTexts } = await setup({ canvasPermissions: { canRead: false, canWrite: false } });

            const texts = itemTexts(canvasContext());

            expect(texts).not.toContain('Configure');
            expect(texts).not.toContain('View Configuration');
        });
    });

    describe('host', () => {
        it('centers on the selection through the host', async () => {
            const { contextMenu, host } = await setup();

            contextMenu.centerInViewAction();

            expect(host.centerOnSelection).toHaveBeenCalled();
        });
    });

    describe('Flow Designer parity actions', () => {
        function withEntity(base: SelectionTarget, entity: Record<string, unknown>): SelectionTarget {
            return { ...base, entity: { ...base.entity, ...entity } } as SelectionTarget;
        }

        function connectionBetween(id: string, sourceId: string, destinationId: string): CanvasConnection {
            return {
                entity: {
                    id,
                    sourceId,
                    sourceGroupId: 'pg-1',
                    sourceType: 'PROCESSOR',
                    destinationId,
                    destinationGroupId: 'pg-1',
                    destinationType: 'PROCESSOR',
                    permissions: { canRead: true, canWrite: true }
                },
                ui: { componentType: ComponentType.Connection }
            } as unknown as CanvasConnection;
        }

        function withConnections(context: ContextMenuContext, allConnections: CanvasConnection[]): ContextMenuContext {
            return { ...context, allConnections };
        }

        describe('Stop Sources', () => {
            it('stops the sources of the current process group on the standard engine', async () => {
                const { commands, itemNamed } = await setup({ resolvedExecutionEngine: 'STANDARD' });

                itemNamed(canvasContext(), 'Stop Sources')?.action?.(null, new MouseEvent('click'));

                expect(commands.stopSources).toHaveBeenCalledWith('pg-1');
            });

            it.each<[string, SetupOptions]>([
                ['on the stateless engine', { resolvedExecutionEngine: 'STATELESS' }],
                ['outside troubleshooting', { resolvedExecutionEngine: 'STANDARD', state: 'RUNNING' }]
            ])('is not offered on the canvas background %s', async (_label, options: SetupOptions) => {
                const { itemNamed } = await setup(options);

                expect(itemNamed(canvasContext(), 'Stop Sources')).toBeUndefined();
            });

            it('stops the sources of a selected process group on the standard engine', async () => {
                const { commands, itemNamed } = await setup();
                const group = withEntity(target('pg-child', ComponentType.ProcessGroup), {
                    resolvedExecutionEngine: 'STANDARD'
                });

                itemNamed(componentContext(group, [group]), 'Stop Sources')?.action?.(null, new MouseEvent('click'));

                expect(commands.stopSources).toHaveBeenCalledWith('pg-child');
            });

            it('is not offered for a process group on the stateless engine', async () => {
                const { itemNamed } = await setup();
                const group = withEntity(target('pg-child', ComponentType.ProcessGroup), {
                    resolvedExecutionEngine: 'STATELESS'
                });

                expect(itemNamed(componentContext(group, [group]), 'Stop Sources')).toBeUndefined();
            });
        });

        describe.each([
            ['Enable All Controller Services', 'enableAllControllerServices'],
            ['Disable All Controller Services', 'disableAllControllerServices']
        ] as const)('%s', (text, command) => {
            it('applies to the current process group from the canvas background', async () => {
                const { commands, itemNamed } = await setup();

                itemNamed(canvasContext(), text)?.action?.(null, new MouseEvent('click'));

                expect(commands[command]).toHaveBeenCalledWith('pg-1');
            });

            it('applies to a selected process group', async () => {
                const { commands, itemNamed } = await setup();
                const group = target('pg-child', ComponentType.ProcessGroup);

                itemNamed(componentContext(group, [group]), text)?.action?.(null, new MouseEvent('click'));

                expect(commands[command]).toHaveBeenCalledWith('pg-child');
            });

            it('is not offered for other components', async () => {
                const { itemNamed } = await setup();
                const processor = target('proc-1', ComponentType.Processor);

                expect(itemNamed(componentContext(processor, [processor]), text)).toBeUndefined();
            });

            it('is not offered outside troubleshooting', async () => {
                const { itemNamed } = await setup({ state: 'RUNNING' });
                const group = target('pg-child', ComponentType.ProcessGroup);

                expect(itemNamed(canvasContext(), text)).toBeUndefined();
                expect(itemNamed(componentContext(group, [group]), text)).toBeUndefined();
            });
        });

        describe('Copy', () => {
            beforeEach(() => {
                vi.stubGlobal('isSecureContext', true);
                vi.stubGlobal('ClipboardItem', class {});
            });

            afterEach(() => {
                vi.unstubAllGlobals();
            });

            it('copies a readable selection through the commands', async () => {
                const { commands, itemNamed } = await setup();
                const processor = target('proc-1', ComponentType.Processor);

                const item = itemNamed(componentContext(processor, [processor]), 'Copy');
                item?.action?.(null, new MouseEvent('click'));

                expect(item?.shortcut).toEqual({ control: true, code: 'C' });
                expect(commands.copy).toHaveBeenCalledWith([processor]);
            });

            it('is offered while troubleshooting when the process group is not writable', async () => {
                const { itemNamed } = await setup({ canvasPermissions: { canRead: true, canWrite: false } });
                const processor = target('proc-1', ComponentType.Processor, false);

                expect(itemNamed(componentContext(processor, [processor]), 'Copy')).toBeDefined();
            });

            it('is not offered for a connection whose endpoints are not selected', async () => {
                const { itemNamed } = await setup();
                const connection = connectionBetween('conn-1', 'proc-1', 'proc-2');
                const connectionTarget = connection as unknown as SelectionTarget;

                expect(itemNamed(componentContext(connectionTarget, [connectionTarget]), 'Copy')).toBeUndefined();
            });

            it('is not offered outside troubleshooting', async () => {
                const { itemNamed } = await setup({ state: 'RUNNING' });
                const processor = target('proc-1', ComponentType.Processor);

                expect(itemNamed(componentContext(processor, [processor]), 'Copy')).toBeUndefined();
            });

            it('is not offered when the clipboard is unavailable', async () => {
                vi.stubGlobal('isSecureContext', false);
                const { itemNamed } = await setup();
                const processor = target('proc-1', ComponentType.Processor);

                expect(itemNamed(componentContext(processor, [processor]), 'Copy')).toBeUndefined();
            });
        });

        describe('Select All', () => {
            it('is not offered on the canvas background', async () => {
                const { itemNamed } = await setup();

                expect(itemNamed(canvasContext(), 'Select All')).toBeUndefined();
            });
        });

        describe('Group', () => {
            it('groups a writable selection that carries its connections', async () => {
                const { commands, itemNamed } = await setup();
                const selection = [
                    target('proc-1', ComponentType.Processor),
                    target('proc-2', ComponentType.Processor)
                ];
                const connection = connectionBetween('conn-1', 'proc-1', 'proc-2');
                const context = withConnections(componentContext(selection[0], [...selection, connection as never]), [
                    connection
                ]);

                const item = itemNamed(context, 'Group');
                item?.action?.(null, new MouseEvent('click'));

                expect(item?.clazz).toBe('fa icon-group');
                expect(commands.group).toHaveBeenCalledWith([...selection, connection]);
            });

            it('is not offered when a connection to a selected component is left behind', async () => {
                const { itemNamed } = await setup();
                const processor = target('proc-1', ComponentType.Processor);
                const context = withConnections(componentContext(processor, [processor]), [
                    connectionBetween('conn-1', 'proc-1', 'proc-2')
                ]);

                expect(itemNamed(context, 'Group')).toBeUndefined();
            });

            it('is not offered when a selected component is not writable', async () => {
                const { itemNamed } = await setup();
                const processor = target('proc-1', ComponentType.Processor, false);

                expect(itemNamed(componentContext(processor, [processor]), 'Group')).toBeUndefined();
            });
        });

        describe('Move To Parent Group', () => {
            const writableParent = {
                breadcrumb: {
                    parentBreadcrumb: { permissions: { canRead: true, canWrite: true } }
                } as BreadcrumbEntity,
                canNavigateToParent: true
            };

            it('moves a disconnected writable selection to the parent group', async () => {
                const { commands, itemNamed } = await setup(writableParent);
                const processor = target('proc-1', ComponentType.Processor);

                const item = itemNamed(componentContext(processor, [processor]), 'Move To Parent Group');
                item?.action?.(null, new MouseEvent('click'));

                expect(item?.clazz).toBe('fa fa-arrows');
                expect(commands.moveToParent).toHaveBeenCalledWith([processor]);
            });

            it.each([
                ['in the root process group', { ...writableParent, canNavigateToParent: false }],
                [
                    'when the parent group is not writable',
                    {
                        ...writableParent,
                        breadcrumb: {
                            parentBreadcrumb: { permissions: { canRead: true, canWrite: false } }
                        } as BreadcrumbEntity
                    }
                ]
            ])('is not offered %s', async (_label, options: SetupOptions) => {
                const { itemNamed } = await setup(options);
                const processor = target('proc-1', ComponentType.Processor);

                expect(itemNamed(componentContext(processor, [processor]), 'Move To Parent Group')).toBeUndefined();
            });
        });

        describe('Bring To Front', () => {
            it.each([ComponentType.Label, ComponentType.Connection])(
                'brings a writable %s to the front',
                async (type) => {
                    const { commands, itemNamed } = await setup();
                    const component = withEntity(target('component-1', type), {
                        component: {
                            source: { id: 'proc-1', type: 'PROCESSOR', groupId: 'pg-1', running: false },
                            destination: { id: 'proc-2', type: 'PROCESSOR', groupId: 'pg-1', running: false }
                        }
                    });

                    itemNamed(componentContext(component, [component]), 'Bring To Front')?.action?.(
                        null,
                        new MouseEvent('click')
                    );

                    expect(commands.moveToFront).toHaveBeenCalledWith([component]);
                }
            );

            it('is not offered for a processor', async () => {
                const { itemNamed } = await setup();
                const processor = target('proc-1', ComponentType.Processor);

                expect(itemNamed(componentContext(processor, [processor]), 'Bring To Front')).toBeUndefined();
            });
        });

        describe('Change Color', () => {
            it.each([ComponentType.Processor, ComponentType.Label])('changes the color of a %s', async (type) => {
                const { commands, itemNamed } = await setup();
                const component = target('component-1', type);

                itemNamed(componentContext(component, [component]), 'Change Color')?.action?.(
                    null,
                    new MouseEvent('click')
                );

                expect(commands.changeColor).toHaveBeenCalledWith([component]);
            });

            it('is not offered for a multiple selection', async () => {
                const { itemNamed } = await setup();
                const selection = [target('proc-1', ComponentType.Processor), target('label-1', ComponentType.Label)];

                expect(itemNamed(componentContext(selection[0], selection), 'Change Color')).toBeUndefined();
            });

            it('is not offered for a funnel', async () => {
                const { itemNamed } = await setup();
                const funnel = target('funnel-1', ComponentType.Funnel);

                expect(itemNamed(componentContext(funnel, [funnel]), 'Change Color')).toBeUndefined();
            });
        });

        describe('Change Version', () => {
            it('changes the version of a stopped processor with other versions available', async () => {
                const { commands, itemNamed } = await setup();
                const processor = withEntity(target('proc-1', ComponentType.Processor), {
                    component: { multipleVersionsAvailable: true }
                });

                itemNamed(componentContext(processor, [processor]), 'Change Version')?.action?.(
                    null,
                    new MouseEvent('click')
                );

                expect(commands.changeProcessorVersion).toHaveBeenCalledWith([processor]);
            });

            it('is not offered when no other version is available', async () => {
                const { itemNamed } = await setup();
                const processor = target('proc-1', ComponentType.Processor);

                expect(itemNamed(componentContext(processor, [processor]), 'Change Version')).toBeUndefined();
            });
        });

        describe('View Documentation', () => {
            it('navigates to the documentation of a readable processor', async () => {
                const { dispatch, itemNamed } = await setup({ state: 'RUNNING' });
                const processor = withEntity(target('proc-1', ComponentType.Processor), {
                    component: {
                        type: 'org.example.Processor',
                        bundle: { group: 'org.example', artifact: 'example-nar', version: '1.0.0' }
                    }
                });

                itemNamed(componentContext(processor, [processor]), 'View Documentation')?.action?.(
                    null,
                    new MouseEvent('click')
                );

                expect(dispatch).toHaveBeenCalledWith(
                    navigateToComponentDocumentation({
                        request: {
                            parameters: {
                                componentType: ComponentType.Processor,
                                type: 'org.example.Processor',
                                group: 'org.example',
                                artifact: 'example-nar',
                                version: '1.0.0'
                            },
                            backNavigation: {
                                route: [
                                    '/connectors',
                                    'connector-1',
                                    'canvas',
                                    'pg-1',
                                    ComponentType.Processor,
                                    'proc-1'
                                ],
                                routeBoundary: ['/documentation'],
                                context: 'Processor'
                            }
                        }
                    })
                );
            });
        });

        describe('Go To Source and Go To Destination', () => {
            function connectionTarget(entity: Record<string, unknown>): SelectionTarget {
                return withEntity(target('conn-1', ComponentType.Connection), entity);
            }

            it('goes to a source processor in its group', async () => {
                const { host, itemNamed } = await setup({ state: 'RUNNING' });
                const connection = connectionTarget({
                    sourceId: 'proc-1',
                    sourceGroupId: 'pg-1',
                    sourceType: 'PROCESSOR'
                });

                itemNamed(componentContext(connection, [connection]), 'Go To Source')?.action?.(
                    null,
                    new MouseEvent('click')
                );

                expect(host.goToComponent).toHaveBeenCalledWith({
                    id: 'proc-1',
                    type: ComponentType.Processor,
                    groupId: 'pg-1'
                });
            });

            it('goes to the Remote Process Group of a remote destination port', async () => {
                const { host, itemNamed } = await setup({ state: 'RUNNING' });
                const connection = connectionTarget({
                    destinationId: 'remote-port-1',
                    destinationGroupId: 'rpg-1',
                    destinationType: 'REMOTE_INPUT_PORT'
                });

                itemNamed(componentContext(connection, [connection]), 'Go To Destination')?.action?.(
                    null,
                    new MouseEvent('click')
                );

                expect(host.goToComponent).toHaveBeenCalledWith({
                    id: 'rpg-1',
                    type: ComponentType.RemoteProcessGroup,
                    groupId: 'pg-1'
                });
            });

            it('is not offered for other components', async () => {
                const { itemNamed } = await setup();
                const processor = target('proc-1', ComponentType.Processor);
                const context = componentContext(processor, [processor]);

                expect(itemNamed(context, 'Go To Source')).toBeUndefined();
                expect(itemNamed(context, 'Go To Destination')).toBeUndefined();
            });
        });
    });
});
