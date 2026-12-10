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

import { describe, expect, it } from 'vitest';
import { ComponentType } from '@nifi/shared';
import { isRemotePortConfigurable, RemotePort } from './index';

describe('isRemotePortConfigurable', () => {
    function createPort(overrides: Partial<RemotePort> = {}): RemotePort {
        return {
            id: 'port-1',
            groupId: 'rpg-1',
            concurrentlySchedulableTaskCount: 1,
            transmitting: false,
            useCompression: false,
            exists: true,
            targetRunning: true,
            connected: true,
            batchSettings: { count: 1 },
            type: ComponentType.InputPort,
            ...overrides
        };
    }

    it('should allow configuring an existing, connected port that is not transmitting', () => {
        expect(isRemotePortConfigurable(createPort())).toBe(true);
    });

    it.each([
        ['no longer exists on the remote instance', { exists: false }],
        ['has no connection', { connected: false }],
        ['is transmitting', { transmitting: true }]
    ])('should not allow configuring a port that %s', (_label, overrides: Partial<RemotePort>) => {
        expect(isRemotePortConfigurable(createPort(overrides))).toBe(false);
    });
});
