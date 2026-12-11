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
    CanvasConnectionLike,
    SelectionTarget,
    canAlign,
    canChangeProcessorVersion,
    connectionDestinationComponentId,
    connectionSourceComponentId,
    isConnectionTarget,
    isCopyableTargets,
    isNamedComponentTarget,
    isProcessorTarget,
    isSelectionDisconnected
} from './selection.utils';

const CURRENT_PG = 'pg-current';
const CHILD_PG = 'pg-child';

function component(id: string, componentType: ComponentType, canRead = true): SelectionTarget {
    return {
        entity: { id, permissions: { canRead, canWrite: true } },
        ui: { componentType }
    } as SelectionTarget;
}

function connectionTarget(
    id: string,
    sourceId: string,
    destinationId: string,
    sourceGroupId = CURRENT_PG,
    destinationGroupId = CURRENT_PG
): SelectionTarget {
    return {
        entity: {
            id,
            permissions: { canRead: true, canWrite: true },
            sourceId,
            sourceGroupId,
            destinationId,
            destinationGroupId
        },
        ui: { componentType: ComponentType.Connection }
    } as SelectionTarget;
}

function connection(
    id: string,
    sourceId: string,
    destinationId: string,
    sourceGroupId = CURRENT_PG,
    destinationGroupId = CURRENT_PG
): CanvasConnectionLike {
    return {
        entity: { id, sourceId, sourceGroupId, destinationId, destinationGroupId }
    } as CanvasConnectionLike;
}

function processor(
    options: {
        canRead?: boolean;
        canWrite?: boolean;
        multipleVersionsAvailable?: boolean;
        runStatus?: string;
        activeThreadCount?: number;
    } = {}
): SelectionTarget {
    return {
        entity: {
            id: 'p1',
            permissions: { canRead: options.canRead ?? true, canWrite: options.canWrite ?? true },
            component: { multipleVersionsAvailable: options.multipleVersionsAvailable ?? true },
            status: {
                aggregateSnapshot: {
                    runStatus: options.runStatus ?? 'Stopped',
                    activeThreadCount: options.activeThreadCount ?? 0
                }
            }
        },
        ui: { componentType: ComponentType.Processor }
    } as unknown as SelectionTarget;
}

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

describe('isSelectionDisconnected', () => {
    it('rejects an empty selection', () => {
        expect(isSelectionDisconnected([], [], CURRENT_PG)).toBe(false);
    });

    it('allows a single processor with no connections', () => {
        expect(isSelectionDisconnected([component('p1', ComponentType.Processor)], [], CURRENT_PG)).toBe(true);
    });

    it('rejects a processor whose connection is not selected', () => {
        expect(
            isSelectionDisconnected(
                [component('p1', ComponentType.Processor)],
                [connection('c1', 'p1', 'p2')],
                CURRENT_PG
            )
        ).toBe(false);
    });

    it('allows two processors with the connection between them', () => {
        const targets = [
            component('p1', ComponentType.Processor),
            component('p2', ComponentType.Processor),
            connectionTarget('c1', 'p1', 'p2')
        ];
        expect(isSelectionDisconnected(targets, [connection('c1', 'p1', 'p2')], CURRENT_PG)).toBe(true);
    });

    it('rejects a selected connection with an endpoint outside the selection', () => {
        const targets = [component('p1', ComponentType.Processor), connectionTarget('c1', 'p1', 'p2')];
        expect(isSelectionDisconnected(targets, [connection('c1', 'p1', 'p2')], CURRENT_PG)).toBe(false);
    });

    it('rejects a process group with an inbound connection to one of its ports', () => {
        expect(
            isSelectionDisconnected(
                [component(CHILD_PG, ComponentType.ProcessGroup)],
                [connection('c1', 'external', 'port-in', CURRENT_PG, CHILD_PG)],
                CURRENT_PG
            )
        ).toBe(false);
    });

    it('rejects a process group with an outbound connection from one of its ports', () => {
        expect(
            isSelectionDisconnected(
                [component(CHILD_PG, ComponentType.ProcessGroup)],
                [connection('c1', 'port-out', 'external', CHILD_PG, CURRENT_PG)],
                CURRENT_PG
            )
        ).toBe(false);
    });

    it('allows a process group when connections to its ports stay within the selection', () => {
        const targets = [
            component('p1', ComponentType.Processor),
            component(CHILD_PG, ComponentType.ProcessGroup),
            connectionTarget('c1', 'p1', 'port-in', CURRENT_PG, CHILD_PG)
        ];
        expect(
            isSelectionDisconnected(targets, [connection('c1', 'p1', 'port-in', CURRENT_PG, CHILD_PG)], CURRENT_PG)
        ).toBe(true);
    });
});

describe('isCopyableTargets', () => {
    it('rejects an empty selection', () => {
        expect(isCopyableTargets([], CURRENT_PG)).toBe(false);
    });

    it('allows a readable processor', () => {
        expect(isCopyableTargets([component('p1', ComponentType.Processor)], CURRENT_PG)).toBe(true);
    });

    it('rejects a component without read permission', () => {
        expect(isCopyableTargets([component('p1', ComponentType.Processor, false)], CURRENT_PG)).toBe(false);
    });

    it('rejects a connection without its endpoints', () => {
        expect(isCopyableTargets([connectionTarget('c1', 'p1', 'p2')], CURRENT_PG)).toBe(false);
    });

    it('allows a connection with both endpoints selected', () => {
        const targets = [
            component('p1', ComponentType.Processor),
            component('p2', ComponentType.Processor),
            connectionTarget('c1', 'p1', 'p2')
        ];
        expect(isCopyableTargets(targets, CURRENT_PG)).toBe(true);
    });

    it('rejects a connection without read permission', () => {
        const unreadableConnection = connectionTarget('c1', 'p1', 'p2');
        unreadableConnection.entity.permissions = { canRead: false, canWrite: true };
        const targets = [
            component('p1', ComponentType.Processor),
            component('p2', ComponentType.Processor),
            unreadableConnection
        ];
        expect(isCopyableTargets(targets, CURRENT_PG)).toBe(false);
    });

    it('matches a connection to a child port against the selected process group', () => {
        const targets = [
            component('p1', ComponentType.Processor),
            component(CHILD_PG, ComponentType.ProcessGroup),
            connectionTarget('c1', 'p1', 'port-in', CURRENT_PG, CHILD_PG)
        ];
        expect(isCopyableTargets(targets, CURRENT_PG)).toBe(true);
    });
});

describe('canChangeProcessorVersion', () => {
    it('allows a stopped, readable and writable processor with other versions', () => {
        expect(canChangeProcessorVersion([processor()])).toBe(true);
    });

    it('rejects an empty selection', () => {
        expect(canChangeProcessorVersion([])).toBe(false);
    });

    it('rejects more than one component', () => {
        expect(canChangeProcessorVersion([processor(), processor()])).toBe(false);
    });

    it('rejects a non-processor', () => {
        expect(canChangeProcessorVersion([component('l1', ComponentType.Label)])).toBe(false);
    });

    it.each([
        ['without read permission', { canRead: false }],
        ['without write permission', { canWrite: false }],
        ['that is running', { runStatus: 'Running' }],
        ['with active threads', { activeThreadCount: 2 }],
        ['without other versions', { multipleVersionsAvailable: false }]
    ])('rejects a processor %s', (_description, options) => {
        expect(canChangeProcessorVersion([processor(options)])).toBe(false);
    });
});
