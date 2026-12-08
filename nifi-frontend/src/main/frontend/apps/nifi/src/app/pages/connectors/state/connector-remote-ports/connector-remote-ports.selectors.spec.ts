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
import {
    selectEditedRemotePortIdFromRoute,
    selectRemotePortIdFromRoute,
    selectRemotePortsRpgIdFromRoute
} from './connector-remote-ports.selectors';

describe('connector remote ports selectors', () => {
    const params = { id: 'conn-1', processGroupId: 'pg-1', rpgId: 'rpg-1', portId: 'port-1' };

    it('should read the Remote Process Group and port ids from the route params', () => {
        expect(selectRemotePortsRpgIdFromRoute.projector(params)).toBe('rpg-1');
        expect(selectRemotePortIdFromRoute.projector(params)).toBe('port-1');
        expect(selectRemotePortsRpgIdFromRoute.projector({})).toBeNull();
        expect(selectRemotePortIdFromRoute.projector({})).toBeNull();
    });

    it('should select the edited port only on the edit route', () => {
        expect(selectEditedRemotePortIdFromRoute.projector({ routeConfig: { path: 'edit' }, params })).toBe('port-1');
        expect(selectEditedRemotePortIdFromRoute.projector({ routeConfig: { path: ':portId' }, params })).toBeNull();
        expect(selectEditedRemotePortIdFromRoute.projector(undefined)).toBeNull();
    });
});
