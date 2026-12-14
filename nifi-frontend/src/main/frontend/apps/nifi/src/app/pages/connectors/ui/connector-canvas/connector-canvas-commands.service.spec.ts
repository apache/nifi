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
import { of, throwError } from 'rxjs';
import { MockStore, provideMockStore } from '@ngrx/store/testing';
import { ComponentType } from '@nifi/shared';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Client } from '../../../../service/client.service';
import { CopyPasteService } from '../../../../service/flow/copy-paste.service';
import { ErrorContextKey } from '../../../../state/error';
import * as ErrorActions from '../../../../state/error/error.actions';
import { CanvasDatum, ContextMenuContext } from '../../../../ui/common/canvas/canvas.types';
import { SelectionTarget } from '../../../../ui/common/canvas/utils/selection.utils';
import * as ConnectorCanvasActions from '../../state/connector-canvas/connector-canvas.actions';
import { selectProcessGroupId } from '../../state/connector-canvas/connector-canvas.selectors';
import { CopySessionViewport } from '../../../../ui/common/canvas/canvas-viewport';
import { ConnectorCanvasViewportService } from '../../service/connector-canvas-viewport.service';
import { ConnectorCanvasCommands } from './connector-canvas-commands.service';

function component(id: string, componentType: ComponentType, entity: Record<string, unknown> = {}): SelectionTarget {
    return {
        entity: {
            id,
            uri: `https://localhost/nifi-api/${id}`,
            permissions: { canRead: true, canWrite: true },
            revision: { version: 4 },
            ...entity
        },
        ui: { componentType }
    } as unknown as SelectionTarget;
}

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
    const copyPasteService = { copy: vi.fn() };
    await TestBed.configureTestingModule({
        providers: [
            ConnectorCanvasCommands,
            provideMockStore({
                selectors: [{ selector: selectProcessGroupId, value: 'pg-1' }]
            }),
            { provide: Client, useValue: { getRevision: vi.fn(() => ({ version: 4 })) } },
            { provide: CopyPasteService, useValue: copyPasteService }
        ]
    }).compileComponents();
    const store = TestBed.inject(MockStore);
    const dispatch = vi.spyOn(store, 'dispatch');
    return {
        commands: TestBed.inject(ConnectorCanvasCommands),
        dispatch,
        copyPasteService,
        canvasViewport: TestBed.inject(ConnectorCanvasViewportService)
    };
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

    describe('process group actions', () => {
        it('dispatches stop sources and the controller service bulk actions for the given process group', async () => {
            const { commands, dispatch } = await setup();

            commands.stopSources('pg-child');
            commands.enableAllControllerServices('pg-child');
            commands.disableAllControllerServices('pg-child');

            expect(dispatch).toHaveBeenCalledWith(ConnectorCanvasActions.stopSources({ processGroupId: 'pg-child' }));
            expect(dispatch).toHaveBeenCalledWith(
                ConnectorCanvasActions.enableAllControllerServices({ processGroupId: 'pg-child' })
            );
            expect(dispatch).toHaveBeenCalledWith(
                ConnectorCanvasActions.disableAllControllerServices({ processGroupId: 'pg-child' })
            );
        });
    });

    describe('copy', () => {
        let clipboardItemContent: Promise<Blob> | undefined;
        let write: ReturnType<typeof vi.fn>;

        beforeEach(() => {
            clipboardItemContent = undefined;
            vi.stubGlobal('isSecureContext', true);
            vi.stubGlobal(
                'ClipboardItem',
                class {
                    constructor(items: Record<string, Promise<Blob>>) {
                        clipboardItemContent = items['text/plain'];
                    }
                }
            );
            write = vi.fn(async () => {
                await clipboardItemContent;
            });
            Object.defineProperty(navigator, 'clipboard', { value: { write }, configurable: true });
        });

        afterEach(() => {
            vi.unstubAllGlobals();
        });

        function attachViewport(canvasViewport: ConnectorCanvasViewportService) {
            const viewport = { registerOwnCopySession: vi.fn() } as unknown as CopySessionViewport;
            canvasViewport.attach(viewport);
            return viewport;
        }

        it('writes the copy response to the clipboard and records the copy session', async () => {
            const { commands, copyPasteService, canvasViewport } = await setup();
            const viewport = attachViewport(canvasViewport);
            const response = { id: 'copy-1', processors: [{ id: 'processor-1' }] };
            copyPasteService.copy.mockReturnValue(of(response));

            commands.copy([processor()]);
            await vi.waitFor(() => expect(viewport.registerOwnCopySession).toHaveBeenCalledWith('copy-1', 'pg-1'));

            expect(copyPasteService.copy).toHaveBeenCalledWith({
                copyRequestEntity: { processors: ['processor-1'] },
                processGroupId: 'pg-1'
            });
            expect(await (await clipboardItemContent!).text()).toBe(JSON.stringify(response, null, 2));
        });

        it('shows a banner error when the copy request fails', async () => {
            const { commands, dispatch, copyPasteService, canvasViewport } = await setup();
            const viewport = attachViewport(canvasViewport);
            copyPasteService.copy.mockReturnValue(throwError(() => new Error('copy failed')));

            commands.copy([processor()]);
            await vi.waitFor(() =>
                expect(dispatch).toHaveBeenCalledWith(
                    ErrorActions.addBannerError({
                        errorContext: { errors: ['Copy failed'], context: ErrorContextKey.CONNECTOR_CANVAS }
                    })
                )
            );

            expect(viewport.registerOwnCopySession).not.toHaveBeenCalled();
        });

        it('does nothing for an empty selection', async () => {
            const { commands, copyPasteService } = await setup();

            commands.copy([]);

            expect(copyPasteService.copy).not.toHaveBeenCalled();
            expect(write).not.toHaveBeenCalled();
        });

        it('shows a banner error when the clipboard write is rejected', async () => {
            const { commands, dispatch, copyPasteService, canvasViewport } = await setup();
            const viewport = attachViewport(canvasViewport);
            copyPasteService.copy.mockReturnValue(of({ id: 'copy-1' }));
            write.mockRejectedValue(new Error('denied'));

            commands.copy([processor()]);
            await vi.waitFor(() =>
                expect(dispatch).toHaveBeenCalledWith(
                    ErrorActions.addBannerError({
                        errorContext: { errors: ['Copy failed'], context: ErrorContextKey.CONNECTOR_CANVAS }
                    })
                )
            );

            expect(viewport.registerOwnCopySession).not.toHaveBeenCalled();
        });

        it('shows a banner error without copying when the clipboard is unavailable', async () => {
            const { commands, dispatch, copyPasteService } = await setup();
            vi.stubGlobal('isSecureContext', false);

            commands.copy([processor()]);

            expect(copyPasteService.copy).not.toHaveBeenCalled();
            expect(write).not.toHaveBeenCalled();
            expect(dispatch).toHaveBeenCalledWith(
                ErrorActions.addBannerError({
                    errorContext: { errors: ['Copy failed'], context: ErrorContextKey.CONNECTOR_CANVAS }
                })
            );
        });
    });

    describe('edit gestures', () => {
        it('moves the selection to the parent group with current revisions', async () => {
            const { commands, dispatch } = await setup();

            commands.moveToParent([component('funnel-1', ComponentType.Funnel)]);

            expect(dispatch).toHaveBeenCalledWith(
                ConnectorCanvasActions.moveToParentGroup({
                    components: [{ id: 'funnel-1', type: ComponentType.Funnel, revision: { version: 4 } }]
                })
            );
        });

        it('opens the group dialog at the smallest position of the non-connection components', async () => {
            const { commands, dispatch } = await setup();
            const selection = [
                component('processor-1', ComponentType.Processor, { position: { x: 200, y: 40 } }),
                component('funnel-1', ComponentType.Funnel, { position: { x: 80, y: 120 } }),
                component('connection-1', ComponentType.Connection, { sourceId: 'processor-1' })
            ];

            commands.group(selection);

            expect(dispatch).toHaveBeenCalledWith(
                ConnectorCanvasActions.openGroupComponentsDialog({
                    request: {
                        request: {
                            position: { x: 80, y: 40 },
                            moveComponents: selection.map((target) => ({
                                id: target.entity.id,
                                uri: target.entity.uri,
                                type: target.ui.componentType,
                                entity: target.entity
                            }))
                        },
                        parameterContexts: []
                    }
                })
            );
        });

        it('brings a label to the front with its current z-index', async () => {
            const { commands, dispatch } = await setup();

            commands.moveToFront([component('label-1', ComponentType.Label, { zIndex: 3 })]);

            expect(dispatch).toHaveBeenCalledWith(
                ConnectorCanvasActions.moveToFront({
                    request: {
                        componentType: ComponentType.Label,
                        id: 'label-1',
                        revision: { version: 4 },
                        zIndex: 3
                    }
                })
            );
        });

        it('does not bring a processor to the front', async () => {
            const { commands, dispatch } = await setup();

            commands.moveToFront([component('processor-1', ComponentType.Processor)]);

            expect(dispatch).not.toHaveBeenCalled();
        });

        it('opens the change color dialog with the current background color', async () => {
            const { commands, dispatch } = await setup();
            const style = { 'background-color': '#ff0000' };

            commands.changeColor([component('processor-1', ComponentType.Processor, { component: { style } })]);

            expect(dispatch).toHaveBeenCalledWith(
                ConnectorCanvasActions.openChangeColorDialog({
                    request: [
                        {
                            id: 'processor-1',
                            uri: 'https://localhost/nifi-api/processor-1',
                            type: ComponentType.Processor,
                            color: '#ff0000',
                            revision: { version: 4 },
                            style
                        }
                    ]
                })
            );
        });

        it('opens the change version dialog for a processor', async () => {
            const { commands, dispatch } = await setup();
            const bundle = { group: 'org.example', artifact: 'example-nar', version: '1.0.0' };

            commands.changeProcessorVersion([
                component('processor-1', ComponentType.Processor, {
                    component: { type: 'org.example.Processor', bundle }
                })
            ]);

            expect(dispatch).toHaveBeenCalledWith(
                ConnectorCanvasActions.openChangeProcessorVersionDialog({
                    request: {
                        id: 'processor-1',
                        uri: 'https://localhost/nifi-api/processor-1',
                        revision: { version: 4 },
                        type: 'org.example.Processor',
                        bundle
                    }
                })
            );
        });

        it('selects every given component', async () => {
            const { commands, dispatch } = await setup();
            const components = [
                { id: 'processor-1', componentType: ComponentType.Processor },
                { id: 'label-1', componentType: ComponentType.Label }
            ];

            commands.selectAll(components);

            expect(dispatch).toHaveBeenCalledWith(ConnectorCanvasActions.selectComponents({ request: { components } }));
        });
    });
});
