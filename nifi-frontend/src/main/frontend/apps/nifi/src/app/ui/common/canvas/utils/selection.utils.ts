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

import {
    ComponentType,
    ConnectionEntity,
    FunnelEntity,
    LabelEntity,
    PortEntity,
    ProcessGroupEntity,
    ProcessorEntity,
    RemoteProcessGroupEntity
} from '@nifi/shared';
import { runnableSupportsModification } from '../../utils/component-state.utils';

interface SelectionUiBase<T extends ComponentType> {
    componentType: T;
}

interface PositionableSelectionUi<T extends ComponentType> extends SelectionUiBase<T> {
    dimensions?: { width: number; height: number };
}

export interface ProcessorSelectionTarget {
    ui: PositionableSelectionUi<ComponentType.Processor>;
    entity: ProcessorEntity;
}

export interface ConnectionSelectionTarget {
    ui: SelectionUiBase<ComponentType.Connection>;
    entity: ConnectionEntity;
}

export interface PortSelectionTarget {
    ui: PositionableSelectionUi<ComponentType.InputPort | ComponentType.OutputPort>;
    entity: PortEntity;
}

export interface ProcessGroupSelectionTarget {
    ui: PositionableSelectionUi<ComponentType.ProcessGroup>;
    entity: ProcessGroupEntity;
}

export interface RemoteProcessGroupSelectionTarget {
    ui: PositionableSelectionUi<ComponentType.RemoteProcessGroup>;
    entity: RemoteProcessGroupEntity;
}

export interface FunnelSelectionTarget {
    ui: PositionableSelectionUi<ComponentType.Funnel>;
    entity: FunnelEntity;
}

export interface LabelSelectionTarget {
    ui: PositionableSelectionUi<ComponentType.Label>;
    entity: LabelEntity;
}

export type SelectionTarget =
    | ProcessorSelectionTarget
    | ConnectionSelectionTarget
    | PortSelectionTarget
    | ProcessGroupSelectionTarget
    | RemoteProcessGroupSelectionTarget
    | FunnelSelectionTarget
    | LabelSelectionTarget;

export type NamedComponentSelectionTarget =
    | ProcessorSelectionTarget
    | PortSelectionTarget
    | ProcessGroupSelectionTarget
    | RemoteProcessGroupSelectionTarget;

export function isConnectionTarget(target: SelectionTarget): target is ConnectionSelectionTarget {
    return target.ui.componentType === ComponentType.Connection;
}

export function isProcessorTarget(target: SelectionTarget): target is ProcessorSelectionTarget {
    return target.ui.componentType === ComponentType.Processor;
}

export function isProcessGroupTarget(target: SelectionTarget): target is ProcessGroupSelectionTarget {
    return target.ui.componentType === ComponentType.ProcessGroup;
}

export function isNamedComponentTarget(target: SelectionTarget): target is NamedComponentSelectionTarget {
    switch (target.ui.componentType) {
        case ComponentType.Processor:
        case ComponentType.InputPort:
        case ComponentType.OutputPort:
        case ComponentType.ProcessGroup:
        case ComponentType.RemoteProcessGroup:
            return true;
        default:
            return false;
    }
}

/**
 * Minimal connection shape for {@link isSelectionDisconnected}. Only the entity's endpoint and id
 * fields are read.
 */
export interface CanvasConnectionLike {
    entity: ConnectionEntity;
}

/**
 * Returns the id of the component drawn at a connection's source on the canvas of
 * `processGroupId`. A source port inside a child Process Group or Remote Process Group
 * is drawn as that group, so the group id is returned instead of the port id.
 */
export function connectionSourceComponentId(connection: ConnectionEntity, processGroupId: string | null): string {
    return connection.sourceGroupId !== processGroupId ? connection.sourceGroupId : connection.sourceId;
}

/**
 * Returns the id of the component drawn at a connection's destination on the canvas of
 * `processGroupId`. See {@link connectionSourceComponentId}.
 */
export function connectionDestinationComponentId(connection: ConnectionEntity, processGroupId: string | null): string {
    return connection.destinationGroupId !== processGroupId ? connection.destinationGroupId : connection.destinationId;
}

/**
 * True when at least two non-connection components are selected and every selected item is writable.
 */
export function canAlign(targets: SelectionTarget[]): boolean {
    let positionableCount = 0;
    for (const target of targets) {
        if (target.entity.permissions.canWrite !== true) {
            return false;
        }
        if (!isConnectionTarget(target)) {
            positionableCount++;
        }
    }
    return positionableCount >= 2;
}

/**
 * True when the selection is self-contained: every connection of a selected component is also
 * selected, and every selected connection has both endpoints in the selection. Connections to ports
 * inside a child group are matched against that group's id.
 */
export function isSelectionDisconnected(
    targets: SelectionTarget[],
    allConnections: CanvasConnectionLike[],
    currentProcessGroupId: string | null
): boolean {
    if (targets.length === 0) {
        return false;
    }

    const selectedConnectionIds = new Set<string>();
    const selectedComponentIds = new Set<string>();
    for (const target of targets) {
        if (isConnectionTarget(target)) {
            selectedConnectionIds.add(target.entity.id);
        } else {
            selectedComponentIds.add(target.entity.id);
        }
    }

    for (const target of targets) {
        if (isConnectionTarget(target)) {
            continue;
        }
        for (const connection of allConnections) {
            const entity = connection.entity;
            const sourceId = connectionSourceComponentId(entity, currentProcessGroupId);
            const destinationId = connectionDestinationComponentId(entity, currentProcessGroupId);
            if (
                (sourceId === target.entity.id || destinationId === target.entity.id) &&
                !selectedConnectionIds.has(entity.id)
            ) {
                return false;
            }
        }
    }

    for (const target of targets) {
        if (!isConnectionTarget(target)) {
            continue;
        }
        const sourceId = connectionSourceComponentId(target.entity, currentProcessGroupId);
        const destinationId = connectionDestinationComponentId(target.entity, currentProcessGroupId);
        if (!selectedComponentIds.has(sourceId) || !selectedComponentIds.has(destinationId)) {
            return false;
        }
    }

    return true;
}

const COPYABLE_TYPES: ReadonlySet<ComponentType> = new Set<ComponentType>([
    ComponentType.Processor,
    ComponentType.Funnel,
    ComponentType.Label,
    ComponentType.ProcessGroup,
    ComponentType.RemoteProcessGroup,
    ComponentType.InputPort,
    ComponentType.OutputPort
]);

/**
 * True when the selection can be copied: every item is readable, every non-connection item is of a
 * copyable type, and every connection has both endpoints in the selection. A lone connection is not
 * copyable.
 */
export function isCopyableTargets(targets: SelectionTarget[], currentProcessGroupId: string | null): boolean {
    if (targets.length === 0) {
        return false;
    }

    const selectedComponentIds = new Set<string>(
        targets.filter((target) => !isConnectionTarget(target)).map((target) => target.entity.id)
    );

    for (const target of targets) {
        if (target.entity.permissions.canRead !== true) {
            return false;
        }
        if (isConnectionTarget(target)) {
            const sourceId = connectionSourceComponentId(target.entity, currentProcessGroupId);
            const destinationId = connectionDestinationComponentId(target.entity, currentProcessGroupId);
            if (!selectedComponentIds.has(sourceId) || !selectedComponentIds.has(destinationId)) {
                return false;
            }
        } else if (!COPYABLE_TYPES.has(target.ui.componentType)) {
            return false;
        }
    }
    return true;
}

/**
 * True when the selection is a single readable and writable processor that is not running, has no
 * active threads, and has other bundle versions available.
 */
export function canChangeProcessorVersion(targets: SelectionTarget[]): boolean {
    if (targets.length !== 1) {
        return false;
    }
    const target = targets[0];
    if (!isProcessorTarget(target)) {
        return false;
    }
    if (!target.entity.permissions.canRead || !target.entity.permissions.canWrite) {
        return false;
    }
    if (!runnableSupportsModification(target.entity)) {
        return false;
    }
    return target.entity.component?.multipleVersionsAvailable === true;
}
