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

import { ComponentType, ConnectionEntity, Position, Revision } from '@nifi/shared';
import { describe, expect, it } from 'vitest';
import {
    makeConnection,
    makeFunnel,
    makeProcessor
} from '../../../../pages/connectors/testing/connector-canvas-entity-fixtures';
import { CanvasConnection, CanvasDatum } from '../canvas.types';
import { buildAlignUpdates } from './align.utils';

const PG = 'pg-current';

function processor(id: string, x: number, y: number, currentPosition?: Position): CanvasDatum {
    return {
        entity: makeProcessor(id, { position: { x, y } }),
        ui: { componentType: ComponentType.Processor, dimensions: { width: 100, height: 50 }, currentPosition }
    } as CanvasDatum;
}

function funnel(id: string, x: number, y: number): CanvasDatum {
    return {
        entity: makeFunnel(id, { position: { x, y } }),
        ui: { componentType: ComponentType.Funnel, dimensions: { width: 50, height: 50 } }
    } as CanvasDatum;
}

function connection(
    id: string,
    overrides: Partial<ConnectionEntity>,
    options: { canWrite?: boolean; uiBends?: Position[] } = {}
): CanvasConnection {
    return {
        entity: makeConnection(id, {
            permissions: { canRead: true, canWrite: options.canWrite ?? true },
            bends: [{ x: 10, y: 10 }],
            ...overrides
        }),
        ui: { componentType: ComponentType.Connection, bends: options.uiBends }
    } as CanvasConnection;
}

function getRevision(entity: { revision: Revision }) {
    return { clientId: 'client-1', version: entity.revision.version };
}

describe('buildAlignUpdates', () => {
    describe('horizontal', () => {
        it('centers every component on the horizontal midline', () => {
            const updates = buildAlignUpdates(
                [processor('a', 0, 0), processor('b', 200, 100)],
                [],
                PG,
                'horizontal',
                getRevision
            );

            expect(updates).toEqual([
                {
                    componentId: 'a',
                    componentType: ComponentType.Processor,
                    revision: { clientId: 'client-1', version: 1 },
                    position: { x: 0, y: 50 }
                },
                {
                    componentId: 'b',
                    componentType: ComponentType.Processor,
                    revision: { clientId: 'client-1', version: 1 },
                    position: { x: 200, y: 50 }
                }
            ]);
        });

        it('centers components of different sizes', () => {
            const updates = buildAlignUpdates(
                [processor('a', 0, 0), funnel('f', 0, 200)],
                [],
                PG,
                'vertical',
                getRevision
            );

            expect(updates).toEqual([expect.objectContaining({ componentId: 'f', position: { x: 25, y: 200 } })]);
        });

        it('emits nothing when the components are already aligned', () => {
            expect(
                buildAlignUpdates([processor('a', 0, 0), processor('b', 200, 0)], [], PG, 'horizontal', getRevision)
            ).toEqual([]);
        });
    });

    describe('vertical', () => {
        it('centers every component on the vertical midline', () => {
            const updates = buildAlignUpdates(
                [processor('a', 0, 0), processor('b', 100, 200)],
                [],
                PG,
                'vertical',
                getRevision
            );

            expect(updates.map((update) => update.position)).toEqual([
                { x: 50, y: 0 },
                { x: 50, y: 200 }
            ]);
        });
    });

    it('uses the in-flight drag position over the entity position', () => {
        const updates = buildAlignUpdates(
            [processor('a', 0, 0, { x: 0, y: 100 }), processor('b', 200, 100)],
            [],
            PG,
            'horizontal',
            getRevision
        );

        expect(updates).toEqual([]);
    });

    it('returns nothing when only connections are selected', () => {
        const conn = connection('c', { sourceId: 'a', destinationId: 'b' });

        expect(buildAlignUpdates([conn], [conn], PG, 'horizontal', getRevision)).toEqual([]);
    });

    describe('connection bends', () => {
        const moving = () => [processor('a', 0, 0), processor('b', 200, 100)];

        it('moves the bends of a self-loop on a moving component', () => {
            const loop = connection('loop', { sourceId: 'a', destinationId: 'a' });

            const updates = buildAlignUpdates(moving(), [loop], PG, 'horizontal', getRevision);

            expect(updates).toContainEqual({
                componentId: 'loop',
                componentType: ComponentType.Connection,
                revision: { clientId: 'client-1', version: 1 },
                bends: [{ x: 10, y: 60 }]
            });
        });

        it('moves the bends of a selected writable connection with the moving source', () => {
            const conn = connection('c', { sourceId: 'a', destinationId: 'b' });

            const updates = buildAlignUpdates([...moving(), conn], [conn], PG, 'horizontal', getRevision);

            expect(updates).toContainEqual(expect.objectContaining({ componentId: 'c', bends: [{ x: 10, y: 60 }] }));
        });

        it('moves the bends of a selected writable connection whose source is outside the selection', () => {
            const conn = connection('c', { sourceId: 'outside', destinationId: 'b' });

            const updates = buildAlignUpdates([...moving(), conn], [conn], PG, 'horizontal', getRevision);

            expect(updates).toContainEqual(expect.objectContaining({ componentId: 'c', bends: [{ x: 10, y: -40 }] }));
        });

        it('does not move the bends of an unselected connection between components', () => {
            const conn = connection('c', { sourceId: 'a', destinationId: 'b' });

            const updates = buildAlignUpdates(moving(), [conn], PG, 'horizontal', getRevision);

            expect(updates.some((update) => update.componentId === 'c')).toBe(false);
        });

        it('does not move the bends of a read-only connection', () => {
            const conn = connection('c', { sourceId: 'a', destinationId: 'b' }, { canWrite: false });

            const updates = buildAlignUpdates([...moving(), conn], [conn], PG, 'horizontal', getRevision);

            expect(updates.some((update) => update.componentId === 'c')).toBe(false);
        });

        it('prefers in-flight bends over the entity bends', () => {
            const conn = connection('c', { sourceId: 'a', destinationId: 'b' }, { uiBends: [{ x: 20, y: 20 }] });

            const updates = buildAlignUpdates([...moving(), conn], [conn], PG, 'horizontal', getRevision);

            expect(updates).toContainEqual(expect.objectContaining({ componentId: 'c', bends: [{ x: 20, y: 70 }] }));
        });

        it('skips connections without bends', () => {
            const conn = connection('c', { sourceId: 'a', destinationId: 'b', bends: [] });

            const updates = buildAlignUpdates([...moving(), conn], [conn], PG, 'horizontal', getRevision);

            expect(updates.some((update) => update.componentId === 'c')).toBe(false);
        });

        it('emits one update for a connection touching two moving components', () => {
            const conn = connection('c', { sourceId: 'a', destinationId: 'b' });

            const updates = buildAlignUpdates([...moving(), conn], [conn], PG, 'horizontal', getRevision);

            expect(updates.filter((update) => update.componentId === 'c')).toHaveLength(1);
        });

        it('resolves an endpoint inside a child group to the group drawn on this canvas', () => {
            const childGroup: CanvasDatum = {
                entity: { ...makeProcessor('child-pg', { position: { x: 0, y: 0 } }) },
                ui: { componentType: ComponentType.ProcessGroup, dimensions: { width: 100, height: 50 } }
            } as unknown as CanvasDatum;
            const conn = connection('c', {
                sourceId: 'port-in-child',
                sourceGroupId: 'child-pg',
                destinationId: 'child-pg-loop-port',
                destinationGroupId: 'child-pg'
            });
            const updates = buildAlignUpdates(
                [childGroup, processor('b', 200, 100)],
                [conn],
                PG,
                'horizontal',
                getRevision
            );

            expect(updates).toContainEqual(expect.objectContaining({ componentId: 'c', bends: [{ x: 10, y: 60 }] }));
        });

        it('resolves an endpoint inside a remote process group to that group', () => {
            const rpg: CanvasDatum = {
                entity: { ...makeProcessor('rpg-1', { position: { x: 200, y: 100 } }) },
                ui: { componentType: ComponentType.RemoteProcessGroup, dimensions: { width: 100, height: 50 } }
            } as unknown as CanvasDatum;
            const conn = connection('c', { sourceId: 'remote-port', sourceGroupId: 'rpg-1', destinationId: 'a' });

            const updates = buildAlignUpdates([processor('a', 0, 0), rpg, conn], [conn], PG, 'horizontal', getRevision);

            expect(updates).toContainEqual(expect.objectContaining({ componentId: 'c', bends: [{ x: 10, y: -40 }] }));
        });
    });
});
