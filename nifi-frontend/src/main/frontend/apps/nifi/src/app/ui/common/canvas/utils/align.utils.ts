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
import { CanvasConnection, CanvasDatum } from '../canvas.types';
import { connectionDestinationComponentId, connectionSourceComponentId } from './selection.utils';

export type AlignAxis = 'horizontal' | 'vertical';

/**
 * One position or bend update produced by an align gesture. Structurally matches the
 * bulk position update accepted by canvas pages.
 */
export interface AlignPositionUpdate {
    componentId: string;
    componentType: ComponentType;
    revision: RevisionRequest;
    position?: Position;
    bends?: Position[];
}

type PositionableDatum = Exclude<CanvasDatum, CanvasConnection>;

function isPositionable(datum: CanvasDatum): datum is PositionableDatum {
    return datum.ui.componentType !== ComponentType.Connection;
}

/**
 * Builds the updates that align the selected components.
 *
 * - `horizontal` centers every component on the horizontal midline of the selection's bounds.
 * - `vertical` centers every component on the vertical midline of the selection's bounds.
 *
 * Bends move with a component for self-loops, and for selected writable connections whose
 * source is the moving component or is outside the selection. Connection endpoints are
 * resolved against `processGroupId`, so ports inside child Process Groups and Remote
 * Process Groups resolve to the group drawn on this canvas.
 */
export function buildAlignUpdates(
    selected: CanvasDatum[],
    allConnections: CanvasConnection[],
    processGroupId: string | null,
    axis: AlignAxis,
    getRevision: (entity: { revision: Revision }) => RevisionRequest
): AlignPositionUpdate[] {
    const positionable = selected.filter(isPositionable);
    if (positionable.length === 0) {
        return [];
    }

    const positionOf = (datum: PositionableDatum): Position => datum.ui.currentPosition ?? datum.entity.position;
    const startOf = (datum: PositionableDatum): number =>
        axis === 'horizontal' ? positionOf(datum).y : positionOf(datum).x;
    const sizeOf = (datum: PositionableDatum): number =>
        axis === 'horizontal' ? datum.ui.dimensions.height : datum.ui.dimensions.width;

    const min = Math.min(...positionable.map(startOf));
    const max = Math.max(...positionable.map((datum) => startOf(datum) + sizeOf(datum)));
    const center = (min + max) / 2;

    const selectedComponentIds = new Set(positionable.map((datum) => datum.entity.id));
    const selectedWritableConnectionIds = new Set(
        selected
            .filter((datum) => !isPositionable(datum) && datum.entity.permissions.canWrite === true)
            .map((datum) => datum.entity.id)
    );

    const componentUpdates: AlignPositionUpdate[] = [];
    const connectionUpdates = new Map<string, AlignPositionUpdate>();

    for (const datum of positionable) {
        const offset = center - (startOf(datum) + sizeOf(datum) / 2);
        if (offset === 0) {
            continue;
        }

        const delta: Position = axis === 'horizontal' ? { x: 0, y: offset } : { x: offset, y: 0 };
        const position = positionOf(datum);
        componentUpdates.push({
            componentId: datum.entity.id,
            componentType: datum.ui.componentType,
            revision: getRevision(datum.entity),
            position: { x: position.x + delta.x, y: position.y + delta.y }
        });

        for (const connection of allConnections) {
            if (connectionUpdates.has(connection.entity.id)) {
                continue;
            }

            const sourceId = connectionSourceComponentId(connection.entity, processGroupId);
            const destinationId = connectionDestinationComponentId(connection.entity, processGroupId);
            if (sourceId !== datum.entity.id && destinationId !== datum.entity.id) {
                continue;
            }

            const bends = connection.ui.bends ?? connection.entity.bends ?? [];
            if (bends.length === 0) {
                continue;
            }

            const isSelfLoop = sourceId === destinationId;
            const movesWithComponent =
                selectedWritableConnectionIds.has(connection.entity.id) &&
                (sourceId === datum.entity.id || !selectedComponentIds.has(sourceId));
            if (isSelfLoop || movesWithComponent) {
                connectionUpdates.set(connection.entity.id, {
                    componentId: connection.entity.id,
                    componentType: ComponentType.Connection,
                    revision: getRevision(connection.entity),
                    bends: bends.map((bend) => ({ x: bend.x + delta.x, y: bend.y + delta.y }))
                });
            }
        }
    }

    return [...componentUpdates, ...connectionUpdates.values()];
}
