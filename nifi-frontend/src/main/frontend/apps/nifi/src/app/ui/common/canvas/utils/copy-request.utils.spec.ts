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
import { describe, expect, it } from 'vitest';
import { buildCopyRequestEntity } from './copy-request.utils';
import { SelectionTarget } from './selection.utils';

function target(id: string, componentType: ComponentType): SelectionTarget {
    return { entity: { id }, ui: { componentType } } as unknown as SelectionTarget;
}

describe('buildCopyRequestEntity', () => {
    it('returns an empty request for an empty selection', () => {
        expect(buildCopyRequestEntity([])).toEqual({});
    });

    it('buckets every component type', () => {
        const targets = [
            target('p1', ComponentType.Processor),
            target('pg1', ComponentType.ProcessGroup),
            target('rpg1', ComponentType.RemoteProcessGroup),
            target('in1', ComponentType.InputPort),
            target('out1', ComponentType.OutputPort),
            target('c1', ComponentType.Connection),
            target('l1', ComponentType.Label),
            target('f1', ComponentType.Funnel)
        ];
        expect(buildCopyRequestEntity(targets)).toEqual({
            processors: ['p1'],
            processGroups: ['pg1'],
            remoteProcessGroups: ['rpg1'],
            inputPorts: ['in1'],
            outputPorts: ['out1'],
            connections: ['c1'],
            labels: ['l1'],
            funnels: ['f1']
        });
    });

    it('preserves selection order within a bucket', () => {
        const targets = [
            target('p1', ComponentType.Processor),
            target('p2', ComponentType.Processor),
            target('p3', ComponentType.Processor)
        ];
        expect(buildCopyRequestEntity(targets)).toEqual({ processors: ['p1', 'p2', 'p3'] });
    });

    it('omits empty buckets', () => {
        const result = buildCopyRequestEntity([
            target('rpg1', ComponentType.RemoteProcessGroup),
            target('l1', ComponentType.Label)
        ]);
        expect(Object.keys(result).sort()).toEqual(['labels', 'remoteProcessGroups']);
    });

    it('ignores component types that cannot be copied', () => {
        const targets = [target('p1', ComponentType.Processor), target('cs1', ComponentType.ControllerService)];
        expect(buildCopyRequestEntity(targets)).toEqual({ processors: ['p1'] });
    });
});
