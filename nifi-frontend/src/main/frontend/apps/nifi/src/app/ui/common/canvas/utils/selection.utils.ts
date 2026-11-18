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
