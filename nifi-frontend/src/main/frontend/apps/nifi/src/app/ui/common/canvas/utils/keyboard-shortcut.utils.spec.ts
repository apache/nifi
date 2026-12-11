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

import { ComponentType, ConnectionEntity, ProcessorEntity } from '@nifi/shared';
import { describe, expect, it } from 'vitest';
import { CanvasConstants } from '../canvas.constants';
import { buildArrowNudgeUpdates, NudgeSelectionEntry, nudgeDeltaForKey } from './keyboard-shortcut.utils';

function key(name: string, shiftKey = false, modifiers: Partial<KeyboardEventInit> = {}): KeyboardEvent {
    return new KeyboardEvent('keydown', { key: name, shiftKey, ...modifiers });
}

describe('nudgeDeltaForKey', () => {
    const step = CanvasConstants.SNAP_ALIGNMENT_PIXELS;

    it.each([
        ['ArrowUp', { x: 0, y: -step }],
        ['ArrowDown', { x: 0, y: step }],
        ['ArrowLeft', { x: -step, y: 0 }],
        ['ArrowRight', { x: step, y: 0 }]
    ])('moves %s by the snap distance', (name, expected) => {
        expect(nudgeDeltaForKey(key(name))).toEqual(expected);
    });

    it('moves by 1px when Shift is held', () => {
        expect(nudgeDeltaForKey(key('ArrowUp', true))).toEqual({ x: 0, y: -1 });
        expect(nudgeDeltaForKey(key('ArrowRight', true, { ctrlKey: true }))).toEqual({ x: 1, y: 0 });
    });

    it('ignores modifiers other than Shift', () => {
        expect(nudgeDeltaForKey(key('ArrowRight', false, { ctrlKey: true }))).toEqual({ x: step, y: 0 });
        expect(nudgeDeltaForKey(key('ArrowDown', false, { metaKey: true }))).toEqual({ x: 0, y: step });
    });

    it('returns null for other keys', () => {
        expect(nudgeDeltaForKey(key('Enter'))).toBeNull();
        expect(nudgeDeltaForKey(key('a'))).toBeNull();
    });
});

describe('buildArrowNudgeUpdates', () => {
    const getRevision = (entity: NudgeSelectionEntry['entity']) => ({
        clientId: 'client-id',
        version: entity.revision.version
    });

    function processor(id: string, position?: { x: number; y: number }): NudgeSelectionEntry {
        return {
            entity: { id, position, revision: { version: 3 } } as unknown as ProcessorEntity,
            type: ComponentType.Processor
        };
    }

    function connection(id: string, bends: Array<{ x: number; y: number }>): NudgeSelectionEntry {
        return {
            entity: { id, sourceId: 'source', bends, revision: { version: 5 } } as unknown as ConnectionEntity,
            type: ComponentType.Connection
        };
    }

    it('moves component positions', () => {
        const updates = buildArrowNudgeUpdates(
            [processor('p1', { x: 10, y: 20 }), processor('p2', { x: -5, y: 0 })],
            { x: 8, y: -8 },
            getRevision
        );
        expect(updates).toEqual([
            {
                componentId: 'p1',
                componentType: ComponentType.Processor,
                revision: { clientId: 'client-id', version: 3 },
                position: { x: 18, y: 12 }
            },
            {
                componentId: 'p2',
                componentType: ComponentType.Processor,
                revision: { clientId: 'client-id', version: 3 },
                position: { x: 3, y: -8 }
            }
        ]);
    });

    it('treats a missing position as the origin', () => {
        const [update] = buildArrowNudgeUpdates([processor('p1')], { x: 5, y: -3 }, getRevision);
        expect(update.position).toEqual({ x: 5, y: -3 });
    });

    it('moves connection bend points', () => {
        const [update] = buildArrowNudgeUpdates(
            [
                connection('c1', [
                    { x: 0, y: 0 },
                    { x: 10, y: 10 }
                ])
            ],
            { x: 8, y: 8 },
            getRevision
        );
        expect(update.position).toBeUndefined();
        expect(update.bends).toEqual([
            { x: 8, y: 8 },
            { x: 18, y: 18 }
        ]);
        expect(update.revision).toEqual({ clientId: 'client-id', version: 5 });
    });

    it('produces empty bends for a straight connection', () => {
        const [update] = buildArrowNudgeUpdates([connection('c1', [])], { x: 1, y: 1 }, getRevision);
        expect(update.bends).toEqual([]);
    });
});
