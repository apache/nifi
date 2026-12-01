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
import { BulletinEntity, ComponentType, Permissions } from '@nifi/shared';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { selectCurrentUser } from '../../../../state/current-user/current-user.selectors';
import { ContextMenuContext } from '../../../../ui/common/canvas/canvas.types';
import { ContextMenuItemDefinition } from '../../../../ui/common/context-menu/context-menu.component';
import { SelectionTarget } from '../../../../ui/common/canvas/utils/selection.utils';
import { getStatusHistoryAndOpenDialog } from '../../../../state/status-history/status-history.actions';
import * as ConnectorCanvasActions from '../../state/connector-canvas/connector-canvas.actions';
import {
    selectAllPorts,
    selectConnectorCanvasPermissions,
    selectProcessGroups,
    selectProcessors,
    selectRefreshingRemoteProcessGroupId,
    selectRemoteProcessGroups,
    selectSaving
} from '../../state/connector-canvas/connector-canvas.selectors';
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
        processGroupId: 'pg-1'
    } as unknown as ContextMenuContext;
}

function canvasContext(): ContextMenuContext {
    return {
        targetType: 'canvas',
        clickedComponent: undefined,
        selectedComponents: [],
        processGroupId: 'pg-1'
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
        clearBulletinsForProcessGroup: vi.fn()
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
                    { selector: selectProcessGroups, value: [] },
                    { selector: selectRemoteProcessGroups, value: [] }
                ]
            })
        ]
    }).compileComponents();

    const contextMenu = TestBed.inject(ConnectorCanvasContextMenu);
    const dispatch = vi.spyOn(TestBed.inject(MockStore), 'dispatch');
    const host = {
        connectorId: () => 'connector-1',
        processGroupId: () => 'pg-1',
        canNavigateToParent: () => false,
        centerOnSelection: vi.fn()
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

    describe('host', () => {
        it('centers on the selection through the host', async () => {
            const { contextMenu, host } = await setup();

            contextMenu.centerInViewAction();

            expect(host.centerOnSelection).toHaveBeenCalled();
        });
    });
});
