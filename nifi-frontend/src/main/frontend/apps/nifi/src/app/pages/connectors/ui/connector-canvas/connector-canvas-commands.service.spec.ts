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
import { ComponentType } from '@nifi/shared';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { Client } from '../../../../service/client.service';
import { CanvasDatum, ContextMenuContext } from '../../../../ui/common/canvas/canvas.types';
import { SelectionTarget } from '../../../../ui/common/canvas/utils/selection.utils';
import * as ConnectorCanvasActions from '../../state/connector-canvas/connector-canvas.actions';
import { selectProcessGroupId } from '../../state/connector-canvas/connector-canvas.selectors';
import { ConnectorCanvasCommands } from './connector-canvas-commands.service';

function processor(runStatus = 'Stopped', activeThreadCount = 0, id = 'processor-1'): SelectionTarget {
    return {
        entity: {
            id,
            permissions: { canRead: true, canWrite: true },
            revision: { version: 4 },
            status: { aggregateSnapshot: { runStatus, activeThreadCount } },
            component: {}
        },
        ui: { componentType: ComponentType.Processor }
    } as SelectionTarget;
}

async function setup() {
    await TestBed.configureTestingModule({
        providers: [
            ConnectorCanvasCommands,
            provideMockStore({
                selectors: [{ selector: selectProcessGroupId, value: 'pg-1' }]
            }),
            { provide: Client, useValue: { getRevision: vi.fn(() => ({ version: 4 })) } }
        ]
    }).compileComponents();
    const store = TestBed.inject(MockStore);
    const dispatch = vi.spyOn(store, 'dispatch');
    return { commands: TestBed.inject(ConnectorCanvasCommands), dispatch };
}

describe('ConnectorCanvasCommands', () => {
    beforeEach(() => {
        TestBed.resetTestingModule();
        vi.clearAllMocks();
    });

    it('builds a typed start request with the current revision', async () => {
        const { commands, dispatch } = await setup();

        commands.startComponents([processor()]);

        expect(dispatch).toHaveBeenCalledWith(
            ConnectorCanvasActions.startComponents({
                request: {
                    components: [
                        {
                            id: 'processor-1',
                            type: ComponentType.Processor,
                            revision: { version: 4 },
                            errorStrategy: 'banner'
                        }
                    ]
                }
            })
        );
    });

    it('targets the current process group for an empty selection', async () => {
        const { commands, dispatch } = await setup();

        commands.startComponents([]);

        expect(dispatch).toHaveBeenCalledWith(ConnectorCanvasActions.startCurrentProcessGroup());
    });

    it('dispatches only the eligible subset of a mixed start selection', async () => {
        const { commands, dispatch } = await setup();

        commands.startComponents([processor('Stopped', 0, 'stopped'), processor('Running', 0, 'running')]);

        expect(dispatch).toHaveBeenCalledWith(
            ConnectorCanvasActions.startComponents({
                request: {
                    components: [
                        {
                            id: 'stopped',
                            type: ComponentType.Processor,
                            revision: { version: 4 },
                            errorStrategy: 'banner'
                        }
                    ]
                }
            })
        );
    });

    it('dispatches stop, enable, disable, run-once, and terminate requests', async () => {
        const { commands, dispatch } = await setup();
        const stopped = processor();
        const running = processor('Running');
        const disabled = processor('Disabled');
        const threaded = processor('Stopped', 1);

        commands.stopComponents([running]);
        commands.enableComponents([disabled]);
        commands.disableComponents([stopped]);
        commands.runOnce([stopped]);
        commands.terminateThreads([threaded]);

        expect(dispatch).toHaveBeenCalledWith(expect.objectContaining({ type: '[Connector Canvas] Stop Components' }));
        expect(dispatch).toHaveBeenCalledWith(
            expect.objectContaining({ type: '[Connector Canvas] Enable Components' })
        );
        expect(dispatch).toHaveBeenCalledWith(
            expect.objectContaining({ type: '[Connector Canvas] Disable Components' })
        );
        expect(dispatch).toHaveBeenCalledWith(
            expect.objectContaining({ type: '[Connector Canvas] Run Once Component' })
        );
        expect(dispatch).toHaveBeenCalledWith(
            expect.objectContaining({ type: '[Connector Canvas] Terminate Component Threads' })
        );
    });

    it('does not dispatch for a mixed enableable and non-enableable selection', async () => {
        const { commands, dispatch } = await setup();

        commands.enableComponents([processor('Disabled', 0, 'disabled'), processor('Stopped', 0, 'stopped')]);

        expect(dispatch).not.toHaveBeenCalled();
    });

    it('deletes every selected component with its current revision', async () => {
        const { commands, dispatch } = await setup();

        commands.delete([processor('Stopped', 0, 'processor-1'), processor('Stopped', 0, 'processor-2')]);

        expect(dispatch).toHaveBeenCalledWith(
            ConnectorCanvasActions.deleteSelectedComponents({
                request: [
                    { id: 'processor-1', type: ComponentType.Processor, revision: { version: 4 } },
                    { id: 'processor-2', type: ComponentType.Processor, revision: { version: 4 } }
                ]
            })
        );
    });

    it('does not delete an empty selection', async () => {
        const { commands, dispatch } = await setup();

        commands.delete([]);

        expect(dispatch).not.toHaveBeenCalled();
    });

    it('requests a Remote Process Group refresh for the session', async () => {
        const { commands, dispatch } = await setup();

        commands.refreshRemote('connector-1', 'pg-1', 'rpg-1', 'T1');

        expect(dispatch).toHaveBeenCalledWith(
            ConnectorCanvasActions.requestRefreshRemoteProcessGroup({
                request: { connectorId: 'connector-1', processGroupId: 'pg-1', id: 'rpg-1', refreshTimestamp: 'T1' }
            })
        );
    });

    describe('align', () => {
        function positioned(id: string, x: number, y: number): CanvasDatum {
            return {
                entity: {
                    id,
                    permissions: { canRead: true, canWrite: true },
                    revision: { version: 4 },
                    position: { x, y }
                },
                ui: { componentType: ComponentType.Funnel, dimensions: { width: 50, height: 50 } }
            } as unknown as CanvasDatum;
        }

        function alignContext(selectedComponents: CanvasDatum[], processGroupId: string | null = 'pg-1') {
            return {
                processGroupId,
                targetType: 'component',
                selectedComponents,
                allConnections: []
            } as ContextMenuContext;
        }

        it('dispatches a bulk position update for the misaligned components', async () => {
            const { commands, dispatch } = await setup();

            commands.align(alignContext([positioned('a', 0, 0), positioned('b', 100, 100)]), 'horizontal');

            expect(dispatch).toHaveBeenCalledWith(
                ConnectorCanvasActions.updateComponentPositionsBulk({
                    processGroupId: 'pg-1',
                    updates: [
                        {
                            componentId: 'a',
                            componentType: ComponentType.Funnel,
                            revision: { version: 4 },
                            position: { x: 0, y: 50 }
                        },
                        {
                            componentId: 'b',
                            componentType: ComponentType.Funnel,
                            revision: { version: 4 },
                            position: { x: 100, y: 50 }
                        }
                    ],
                    delta: { x: 0, y: 0 }
                })
            );
        });

        it('does not dispatch when the components are already aligned', async () => {
            const { commands, dispatch } = await setup();

            commands.align(alignContext([positioned('a', 0, 0), positioned('b', 100, 0)]), 'horizontal');

            expect(dispatch).not.toHaveBeenCalled();
        });

        it('does not dispatch without a process group', async () => {
            const { commands, dispatch } = await setup();

            commands.align(alignContext([positioned('a', 0, 0), positioned('b', 100, 100)], null), 'horizontal');

            expect(dispatch).not.toHaveBeenCalled();
        });
    });

    describe('clear bulletins', () => {
        it('dispatches a component clear', async () => {
            const { commands, dispatch } = await setup();
            const request = {
                uri: 'https://nifi/nifi-api/processors/processor-1',
                fromTimestamp: '2026-01-01T11:00:00.000Z',
                componentId: 'processor-1',
                componentType: ComponentType.Processor
            };

            commands.clearBulletinsForComponent(request);

            expect(dispatch).toHaveBeenCalledWith(ConnectorCanvasActions.clearBulletinsForComponent({ request }));
        });

        it('dispatches a process group clear', async () => {
            const { commands, dispatch } = await setup();
            const request = { processGroupId: 'pg-1', fromTimestamp: '2026-01-01T11:00:00.000Z' };

            commands.clearBulletinsForProcessGroup(request);

            expect(dispatch).toHaveBeenCalledWith(ConnectorCanvasActions.clearBulletinsForProcessGroup({ request }));
        });
    });
});
