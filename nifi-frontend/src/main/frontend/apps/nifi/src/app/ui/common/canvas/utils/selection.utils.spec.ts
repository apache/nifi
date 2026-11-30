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

import { ComponentType, ConnectionEntity } from '@nifi/shared';
import { describe, expect, it } from 'vitest';
import {
    SelectionTarget,
    canAlign,
    connectionDestinationComponentId,
    connectionSourceComponentId,
    isConnectionTarget,
    isNamedComponentTarget,
    isProcessorTarget
} from './selection.utils';

function target(componentType: ComponentType, canWrite = true): SelectionTarget {
    return {
        entity: { id: componentType, permissions: { canRead: true, canWrite } },
        ui: { componentType }
    } as SelectionTarget;
}

describe('canAlign', () => {
    it('allows two writable components', () => {
        expect(canAlign([target(ComponentType.Processor), target(ComponentType.Funnel)])).toBe(true);
    });

    it('does not count connections toward the minimum', () => {
        expect(canAlign([target(ComponentType.Processor), target(ComponentType.Connection)])).toBe(false);
    });

    it('allows writable connections alongside two components', () => {
        expect(
            canAlign([target(ComponentType.Processor), target(ComponentType.Label), target(ComponentType.Connection)])
        ).toBe(true);
    });

    it('rejects a selection with a read-only connection', () => {
        expect(
            canAlign([
                target(ComponentType.Processor),
                target(ComponentType.Label),
                target(ComponentType.Connection, false)
            ])
        ).toBe(false);
    });

    it('rejects a selection with a read-only component', () => {
        expect(canAlign([target(ComponentType.Processor), target(ComponentType.Funnel, false)])).toBe(false);
    });
});

describe('connection endpoint resolution', () => {
    const connection = {
        sourceId: 'source-port',
        sourceGroupId: 'child-pg',
        destinationId: 'destination-processor',
        destinationGroupId: 'pg-current'
    } as ConnectionEntity;

    it('resolves an endpoint in another group to that group', () => {
        expect(connectionSourceComponentId(connection, 'pg-current')).toBe('child-pg');
    });

    it('resolves an endpoint in the current group to the component', () => {
        expect(connectionDestinationComponentId(connection, 'pg-current')).toBe('destination-processor');
    });
});

describe('selection guards', () => {
    it('identifies connection targets', () => {
        expect(isConnectionTarget(target(ComponentType.Connection))).toBe(true);
        expect(isConnectionTarget(target(ComponentType.Processor))).toBe(false);
    });

    it('identifies processor targets', () => {
        expect(isProcessorTarget(target(ComponentType.Processor))).toBe(true);
        expect(isProcessorTarget(target(ComponentType.Connection))).toBe(false);
    });

    it.each([
        ComponentType.Processor,
        ComponentType.InputPort,
        ComponentType.OutputPort,
        ComponentType.ProcessGroup,
        ComponentType.RemoteProcessGroup
    ])('identifies %s as a named component target', (componentType) => {
        expect(isNamedComponentTarget(target(componentType))).toBe(true);
    });

    it.each([ComponentType.Connection, ComponentType.Funnel, ComponentType.Label])(
        'does not identify %s as a named component target',
        (componentType) => {
            expect(isNamedComponentTarget(target(componentType))).toBe(false);
        }
    );
});
