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

import { ComponentType } from '@nifi/shared';
import { CopyRequestEntity } from '../../../../state/copy';
import { SelectionTarget } from './selection.utils';

/**
 * Buckets the selected components by type into the request body expected by
 * `POST /process-groups/{id}/copy`. Buckets with no entries are omitted.
 */
export function buildCopyRequestEntity(targets: SelectionTarget[]): CopyRequestEntity {
    const entity: CopyRequestEntity = {};
    const push = (key: keyof CopyRequestEntity, id: string) => {
        (entity[key] ??= []).push(id);
    };
    targets.forEach((target) => {
        switch (target.ui.componentType) {
            case ComponentType.Processor:
                push('processors', target.entity.id);
                break;
            case ComponentType.ProcessGroup:
                push('processGroups', target.entity.id);
                break;
            case ComponentType.RemoteProcessGroup:
                push('remoteProcessGroups', target.entity.id);
                break;
            case ComponentType.InputPort:
                push('inputPorts', target.entity.id);
                break;
            case ComponentType.OutputPort:
                push('outputPorts', target.entity.id);
                break;
            case ComponentType.Connection:
                push('connections', target.entity.id);
                break;
            case ComponentType.Label:
                push('labels', target.entity.id);
                break;
            case ComponentType.Funnel:
                push('funnels', target.entity.id);
                break;
        }
    });
    return entity;
}
