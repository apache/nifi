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

import { ComponentType, ConnectorEntity, PortEntity, ProcessorEntity } from '@nifi/shared';
import { describe, expect, it } from 'vitest';
import { CanvasRunnables } from '../../../../ui/common/canvas/utils/deletion.utils';
import {
    isComponentConfigurable,
    isCurrentProcessGroupConfigurable,
    opensEditableConfiguration
} from './component-configuration';

const PG_ID = 'pg-1';

const NO_RUNNABLES: CanvasRunnables = { processors: [], inputPorts: [], outputPorts: [] };

function connector(state: string): ConnectorEntity {
    return { component: { state } } as ConnectorEntity;
}

function entity(canWrite = true, status?: unknown) {
    return { permissions: { canRead: true, canWrite }, status };
}

function endpoint(type: string, running = false, groupId = PG_ID) {
    return { id: `${type}-1`, type, groupId, running };
}

function connection(source = endpoint('PROCESSOR'), destination = endpoint('OUTPUT_PORT')) {
    return { permissions: { canRead: true, canWrite: true }, component: { source, destination } };
}

function runnable(id: string, runStatus: string, activeThreadCount = 0): ProcessorEntity & PortEntity {
    return { id, status: { aggregateSnapshot: { runStatus, activeThreadCount } } } as unknown as ProcessorEntity &
        PortEntity;
}

function canvas({
    processor = runnable('PROCESSOR-1', 'Stopped'),
    inputPort = runnable('INPUT_PORT-1', 'Stopped'),
    outputPort = runnable('OUTPUT_PORT-1', 'Stopped')
}: { processor?: ProcessorEntity; inputPort?: PortEntity; outputPort?: PortEntity } = {}): CanvasRunnables {
    return { processors: [processor], inputPorts: [inputPort], outputPorts: [outputPort] };
}

const troubleshooting = connector('TROUBLESHOOTING');

describe('isComponentConfigurable', () => {
    it.each([
        ComponentType.Processor,
        ComponentType.InputPort,
        ComponentType.OutputPort,
        ComponentType.RemoteProcessGroup,
        ComponentType.ProcessGroup,
        ComponentType.Label
    ])('allows a writable %s while troubleshooting', (componentType) => {
        expect(isComponentConfigurable(entity(), componentType, troubleshooting, PG_ID, NO_RUNNABLES)).toBe(true);
    });

    it('rejects a funnel', () => {
        expect(isComponentConfigurable(entity(), ComponentType.Funnel, troubleshooting, PG_ID, NO_RUNNABLES)).toBe(
            false
        );
    });

    it('rejects a component outside of troubleshooting', () => {
        expect(isComponentConfigurable(entity(), ComponentType.Label, connector('RUNNING'), PG_ID, NO_RUNNABLES)).toBe(
            false
        );
    });

    it('rejects a component when the Connector is unknown', () => {
        expect(isComponentConfigurable(entity(), ComponentType.Label, null, PG_ID, NO_RUNNABLES)).toBe(false);
    });

    it('rejects a component the user cannot write', () => {
        expect(isComponentConfigurable(entity(false), ComponentType.Label, troubleshooting, PG_ID, NO_RUNNABLES)).toBe(
            false
        );
    });

    it.each([ComponentType.Processor, ComponentType.InputPort, ComponentType.OutputPort])(
        'rejects a running %s',
        (componentType) => {
            const running = entity(true, { aggregateSnapshot: { runStatus: 'Running', activeThreadCount: 0 } });
            expect(isComponentConfigurable(running, componentType, troubleshooting, PG_ID, NO_RUNNABLES)).toBe(false);
        }
    );

    it('rejects a stopped processor with active threads', () => {
        const stopping = entity(true, { aggregateSnapshot: { runStatus: 'Stopped', activeThreadCount: 1 } });
        expect(isComponentConfigurable(stopping, ComponentType.Processor, troubleshooting, PG_ID, NO_RUNNABLES)).toBe(
            false
        );
    });

    it('rejects a transmitting remote process group', () => {
        const transmitting = entity(true, { transmissionStatus: 'Transmitting' });
        expect(
            isComponentConfigurable(
                transmitting,
                ComponentType.RemoteProcessGroup,
                troubleshooting,
                PG_ID,
                NO_RUNNABLES
            )
        ).toBe(false);
    });

    it('allows a connection whose endpoints are stopped on the canvas, even when its copy says running', () => {
        const staleCopy = connection(endpoint('PROCESSOR', true), endpoint('OUTPUT_PORT', true));
        expect(isComponentConfigurable(staleCopy, ComponentType.Connection, troubleshooting, PG_ID, canvas())).toBe(
            true
        );
    });

    it.each([
        ['source processor', connection(), canvas({ processor: runnable('PROCESSOR-1', 'Running') })],
        ['destination output port', connection(), canvas({ outputPort: runnable('OUTPUT_PORT-1', 'Running') })],
        [
            'source input port',
            connection(endpoint('INPUT_PORT')),
            canvas({ inputPort: runnable('INPUT_PORT-1', 'Running') })
        ],
        [
            'source processor with active threads',
            connection(),
            canvas({ processor: runnable('PROCESSOR-1', 'Stopped', 1) })
        ]
    ])(
        'rejects a connection whose %s is running on the canvas, even when its copy says stopped',
        (_, target, runnables) => {
            expect(isComponentConfigurable(target, ComponentType.Connection, troubleshooting, PG_ID, runnables)).toBe(
                false
            );
        }
    );

    it('falls back to the connection copy for an endpoint that is not on the canvas', () => {
        const runningCopy = connection(endpoint('PROCESSOR', true));
        expect(
            isComponentConfigurable(runningCopy, ComponentType.Connection, troubleshooting, PG_ID, NO_RUNNABLES)
        ).toBe(false);
        expect(
            isComponentConfigurable(connection(), ComponentType.Connection, troubleshooting, PG_ID, NO_RUNNABLES)
        ).toBe(true);
    });

    it('allows a connection to running funnels, remote ports, and ports inside a child group', () => {
        const toChildGroup = connection(endpoint('FUNNEL', true), endpoint('INPUT_PORT', true, 'child-pg'));
        const toRemotePort = connection(endpoint('FUNNEL', true), endpoint('REMOTE_INPUT_PORT', true, 'rpg-1'));

        expect(
            isComponentConfigurable(toChildGroup, ComponentType.Connection, troubleshooting, PG_ID, NO_RUNNABLES)
        ).toBe(true);
        expect(
            isComponentConfigurable(toRemotePort, ComponentType.Connection, troubleshooting, PG_ID, NO_RUNNABLES)
        ).toBe(true);
    });
});

describe('opensEditableConfiguration', () => {
    const running = (canWrite = true) =>
        entity(canWrite, { aggregateSnapshot: { runStatus: 'Running', activeThreadCount: 1 } });

    it('opens a configurable component editable', () => {
        expect(opensEditableConfiguration(entity(), ComponentType.Label, troubleshooting, PG_ID, NO_RUNNABLES)).toBe(
            true
        );
    });

    it('opens a running processor the user can write editable while troubleshooting', () => {
        expect(
            opensEditableConfiguration(running(), ComponentType.Processor, troubleshooting, PG_ID, NO_RUNNABLES)
        ).toBe(true);
    });

    it('opens a running processor the user cannot write read-only', () => {
        expect(
            opensEditableConfiguration(running(false), ComponentType.Processor, troubleshooting, PG_ID, NO_RUNNABLES)
        ).toBe(false);
    });

    it('opens a running processor read-only outside of troubleshooting', () => {
        expect(
            opensEditableConfiguration(running(), ComponentType.Processor, connector('RUNNING'), PG_ID, NO_RUNNABLES)
        ).toBe(false);
    });

    it.each([ComponentType.InputPort, ComponentType.OutputPort])(
        'opens a running %s read-only while troubleshooting',
        (componentType) => {
            expect(opensEditableConfiguration(running(), componentType, troubleshooting, PG_ID, NO_RUNNABLES)).toBe(
                false
            );
        }
    );
});

describe('isCurrentProcessGroupConfigurable', () => {
    it('allows a writable group while troubleshooting', () => {
        expect(isCurrentProcessGroupConfigurable({ canRead: true, canWrite: true }, troubleshooting)).toBe(true);
    });

    it('rejects a group the user cannot write', () => {
        expect(isCurrentProcessGroupConfigurable({ canRead: true, canWrite: false }, troubleshooting)).toBe(false);
    });

    it('rejects a group outside of troubleshooting', () => {
        expect(isCurrentProcessGroupConfigurable({ canRead: true, canWrite: true }, connector('STOPPED'))).toBe(false);
    });

    it('rejects a group without permissions or Connector', () => {
        expect(isCurrentProcessGroupConfigurable(null, troubleshooting)).toBe(false);
        expect(isCurrentProcessGroupConfigurable({ canRead: true, canWrite: true }, null)).toBe(false);
    });
});
