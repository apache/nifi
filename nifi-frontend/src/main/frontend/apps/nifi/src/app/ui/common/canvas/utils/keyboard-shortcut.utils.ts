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

import { ComponentType, Position, Revision, RevisionRequest } from '@nifi/shared';
import { CanvasComponentEntity } from '../../../../state/flow-shared';
import { CanvasConstants } from '../canvas.constants';

/**
 * Per-component position update produced by an arrow-key nudge. Connections carry `bends`; every
 * other component carries `position`.
 */
export interface NudgePositionUpdate {
    componentId: string;
    componentType: ComponentType;
    revision: RevisionRequest;
    position?: Position;
    bends?: Position[];
}

export interface NudgeSelectionEntry {
    entity: CanvasComponentEntity;
    type: ComponentType;
}

/**
 * Translates an arrow key into a nudge vector, or `null` for any other key. The default step matches
 * the drag snap grid; holding Shift moves by 1px.
 */
export function nudgeDeltaForKey(event: KeyboardEvent): Position | null {
    const step = event.shiftKey ? 1 : CanvasConstants.SNAP_ALIGNMENT_PIXELS;
    switch (event.key) {
        case 'ArrowUp':
            return { x: 0, y: -step };
        case 'ArrowDown':
            return { x: 0, y: step };
        case 'ArrowLeft':
            return { x: -step, y: 0 };
        case 'ArrowRight':
            return { x: step, y: 0 };
        default:
            return null;
    }
}

/**
 * Applies a nudge vector to the selected entities. Connections move their bend points; every other
 * component moves its position.
 */
export function buildArrowNudgeUpdates(
    selectedEntities: NudgeSelectionEntry[],
    delta: Position,
    getRevision: (entity: CanvasComponentEntity) => Revision
): NudgePositionUpdate[] {
    return selectedEntities.map((selected) => {
        // sourceId is required on connections and absent elsewhere, so it narrows the union
        if ('sourceId' in selected.entity) {
            const bends: Position[] = (selected.entity.bends ?? []).map((bend) => ({
                x: bend.x + delta.x,
                y: bend.y + delta.y
            }));
            return {
                componentId: selected.entity.id,
                componentType: selected.type,
                revision: getRevision(selected.entity),
                bends
            };
        }

        const position: Position = selected.entity.position ?? { x: 0, y: 0 };
        return {
            componentId: selected.entity.id,
            componentType: selected.type,
            revision: getRevision(selected.entity),
            position: { x: position.x + delta.x, y: position.y + delta.y }
        };
    });
}
