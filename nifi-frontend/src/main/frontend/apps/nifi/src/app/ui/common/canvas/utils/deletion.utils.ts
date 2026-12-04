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

import { ComponentType, ConnectableDTO, ConnectionEntity, PortEntity, ProcessorEntity } from '@nifi/shared';
import {
    remoteProcessGroupSupportsModification,
    runnableSupportsModification
} from '../../utils/component-state.utils';
import { isConnectionTarget, SelectionTarget } from './selection.utils';

/** The Processors and Ports on the canvas, whose run state gates their Connections. */
export interface CanvasRunnables {
    processors: ProcessorEntity[];
    inputPorts: PortEntity[];
    outputPorts: PortEntity[];
}

/**
 * Whether a connection can be modified: its endpoints on the canvas of `processGroupId` must be
 * stopped, matching the Flow Designer. Each endpoint's run state is read from its own entity on
 * the canvas rather than from the connection's copy, which is only refreshed when the connection
 * is. Unreadable connections omit their endpoints; the server still enforces the running check.
 */
export function connectionSupportsModification(
    connection: ConnectionEntity,
    processGroupId: string | null,
    runnables: CanvasRunnables
): boolean {
    const component = connection.component;
    if (!component) {
        return true;
    }
    return (
        endpointSupportsModification(component.source, processGroupId, runnables) &&
        endpointSupportsModification(component.destination, processGroupId, runnables)
    );
}

/**
 * Endpoints in another group (child Process Group ports, Remote Process Group ports) and Funnels
 * never block. The connection's copy is used only when the endpoint has not been loaded.
 */
function endpointSupportsModification(
    connectable: ConnectableDTO,
    processGroupId: string | null,
    runnables: CanvasRunnables
): boolean {
    if (connectable.groupId !== processGroupId) {
        return true;
    }
    let endpoint: ProcessorEntity | PortEntity | undefined;
    switch (connectable.type) {
        case 'PROCESSOR':
            endpoint = runnables.processors.find((processor) => processor.id === connectable.id);
            break;
        case 'INPUT_PORT':
            endpoint = runnables.inputPorts.find((port) => port.id === connectable.id);
            break;
        case 'OUTPUT_PORT':
            endpoint = runnables.outputPorts.find((port) => port.id === connectable.id);
            break;
        default:
            return true;
    }
    return endpoint ? runnableSupportsModification(endpoint) : !connectable.running;
}

/**
 * Whether the target can be deleted: it must be writable and in a state that
 * supports modification (stopped runnables, non-transmitting remote process
 * groups, and connections whose local endpoints are stopped).
 */
export function isDeletable(
    target: SelectionTarget,
    processGroupId: string | null,
    runnables: CanvasRunnables
): boolean {
    if (target.entity.permissions?.canWrite !== true) {
        return false;
    }

    if (isConnectionTarget(target)) {
        return connectionSupportsModification(target.entity, processGroupId, runnables);
    }

    switch (target.ui.componentType) {
        case ComponentType.Processor:
        case ComponentType.InputPort:
        case ComponentType.OutputPort:
            return runnableSupportsModification(target.entity);
        case ComponentType.RemoteProcessGroup:
            return remoteProcessGroupSupportsModification(target.entity);
        default:
            return true;
    }
}

export function areDeletable(
    targets: SelectionTarget[],
    processGroupId: string | null,
    runnables: CanvasRunnables
): boolean {
    return targets.length > 0 && targets.every((target) => isDeletable(target, processGroupId, runnables));
}
