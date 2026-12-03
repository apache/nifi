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
    ConnectorEntity,
    isConnectorInTroubleshooting,
    Permissions
} from '@nifi/shared';
import { CanvasRunnables, connectionSupportsModification } from '../../../../ui/common/canvas/utils/deletion.utils';
import {
    remoteProcessGroupSupportsModification,
    runnableSupportsModification
} from '../../../../ui/common/utils/component-state.utils';

/**
 * Whether a component managed by the Connector can be configured from the connector canvas.
 * The framework only accepts modifications while the Connector is troubleshooting, and only
 * from users who can write the component. Processors and Ports cannot be modified while running,
 * nor Remote Process Groups while transmitting, and Connections only while their endpoints on
 * the canvas of `processGroupId` are stopped, matching the Flow Designer. Funnels have no
 * configuration.
 */
export function isComponentConfigurable(
    entity: { permissions: Permissions },
    componentType: ComponentType,
    connectorEntity: ConnectorEntity | null,
    processGroupId: string | null,
    runnables: CanvasRunnables
): boolean {
    if (connectorEntity === null || !isConnectorInTroubleshooting(connectorEntity)) {
        return false;
    }
    if (entity.permissions.canWrite !== true) {
        return false;
    }
    switch (componentType) {
        case ComponentType.Processor:
        case ComponentType.InputPort:
        case ComponentType.OutputPort:
            return runnableSupportsModification(entity);
        case ComponentType.RemoteProcessGroup:
            return remoteProcessGroupSupportsModification(entity);
        case ComponentType.Connection:
            return connectionSupportsModification(entity as ConnectionEntity, processGroupId, runnables);
        case ComponentType.Funnel:
            return false;
        default:
            return true;
    }
}

/**
 * Whether the configuration dialog of a component opens editable. Every configurable component
 * does, and so does a running Processor the user can write while the Connector is
 * troubleshooting. As in the Flow Designer, that dialog stays read-only while the Processor
 * runs, offers Stop, and unlocks once the Processor stops.
 */
export function opensEditableConfiguration(
    entity: { permissions: Permissions },
    componentType: ComponentType,
    connectorEntity: ConnectorEntity | null,
    processGroupId: string | null,
    runnables: CanvasRunnables
): boolean {
    if (isComponentConfigurable(entity, componentType, connectorEntity, processGroupId, runnables)) {
        return true;
    }
    return (
        componentType === ComponentType.Processor &&
        connectorEntity !== null &&
        isConnectorInTroubleshooting(connectorEntity) &&
        entity.permissions.canWrite === true
    );
}

/**
 * Whether the Process Group currently displayed on the connector canvas can be configured.
 */
export function isCurrentProcessGroupConfigurable(
    permissions: Permissions | null,
    connectorEntity: ConnectorEntity | null
): boolean {
    return connectorEntity !== null && isConnectorInTroubleshooting(connectorEntity) && permissions?.canWrite === true;
}
