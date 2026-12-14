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
import { parseCopyResponseEntity } from './copy-response.utils';
import { CopyResponseEntity } from './index';

describe('parseCopyResponseEntity', () => {
    it('should return null for a plain non-JSON string', () => {
        expect(parseCopyResponseEntity('this is a test')).toBeNull();
    });

    it('should return null for a JSON object that is not a CopyResponseEntity or FlowDefinition', () => {
        expect(parseCopyResponseEntity('{ "name": "test name" }')).toBeNull();
    });

    it('should return null when all component arrays are empty (direct CopyResponseEntity)', () => {
        const input = JSON.stringify({ id: 'test', processors: [], processGroups: [] });
        expect(parseCopyResponseEntity(input)).toBeNull();
    });

    it('should return a CopyResponseEntity when at least one component array is non-empty', () => {
        const entity: CopyResponseEntity = {
            id: 'copy-id-123',
            processors: [{ id: 'proc-1' }],
            processGroups: []
        };
        const result = parseCopyResponseEntity(JSON.stringify(entity));
        expect(result).not.toBeNull();
        expect(result?.id).toBe('copy-id-123');
        expect(result?.processors).toHaveLength(1);
    });

    it('should carry parameterContexts and externalControllerServiceReferences through unchanged', () => {
        const entity: CopyResponseEntity = {
            id: 'id-with-extras',
            processors: [{ id: 'p1' }],
            parameterContexts: { ctx: { name: 'ctx' } },
            externalControllerServiceReferences: { svc: { identifier: 'svc', name: 'Svc' } }
        };
        const result = parseCopyResponseEntity(JSON.stringify(entity));
        expect(result?.parameterContexts).toEqual(entity.parameterContexts);
        expect(result?.externalControllerServiceReferences).toEqual(entity.externalControllerServiceReferences);
    });

    describe('FlowDefinition format', () => {
        it('should return null when flowContents has no component arrays', () => {
            const input = JSON.stringify({
                flow: {},
                flowContents: { identifier: 'test', processors: null, processGroups: null }
            });
            expect(parseCopyResponseEntity(input)).toBeNull();
        });

        it('should return a valid CopyResponseEntity even when flowContents component arrays are empty', () => {
            const input = JSON.stringify({
                flow: {},
                flowContents: { identifier: 'test-group', processors: [], processGroups: [] }
            });
            const result = parseCopyResponseEntity(input);
            expect(result).not.toBeNull();
            expect(result?.id).toBe('test-group');
            expect(result?.processGroups).toHaveLength(1);
        });

        it('should wrap flowContents as processGroups[0] and set id from identifier', () => {
            const input = JSON.stringify({
                flowContents: {
                    identifier: 'flow-contents-id',
                    processors: [{ id: 'proc-a' }, { id: 'proc-b' }],
                    processGroups: [],
                    funnels: []
                },
                parameterContexts: { ctx: { name: 'ctx' } },
                parameterProviders: { prov: { name: 'prov' } },
                externalControllerServices: { svc: { identifier: 'svc', name: 'Svc' } }
            });
            const result = parseCopyResponseEntity(input);
            expect(result).not.toBeNull();
            expect(result?.id).toBe('flow-contents-id');
            expect(result?.processGroups).toHaveLength(1);
            expect((result?.processGroups?.[0] as any).processors).toHaveLength(2);
        });

        it('should use empty string as id when identifier is absent from flowContents', () => {
            const input = JSON.stringify({
                flowContents: { processors: [{ id: 'p' }] }
            });
            const result = parseCopyResponseEntity(input);
            expect(result).not.toBeNull();
            expect(result?.id).toBe('');
        });

        it('should carry parameterContexts from a FlowDefinition', () => {
            const input = JSON.stringify({
                flowContents: { identifier: 'grp', processors: [{ id: 'p' }] },
                parameterContexts: { myCtx: { name: 'myCtx' } }
            });
            const result = parseCopyResponseEntity(input);
            expect(result?.parameterContexts).toEqual({ myCtx: { name: 'myCtx' } });
        });

        it('should carry parameterProviders from a FlowDefinition', () => {
            const input = JSON.stringify({
                flowContents: { identifier: 'grp', processors: [{ id: 'p' }] },
                parameterProviders: { myProv: { name: 'myProv' } }
            });
            const result = parseCopyResponseEntity(input);
            expect(result?.parameterProviders).toEqual({ myProv: { name: 'myProv' } });
        });

        it('should map externalControllerServices to externalControllerServiceReferences', () => {
            const input = JSON.stringify({
                flowContents: { identifier: 'grp', processors: [{ id: 'p' }] },
                externalControllerServices: { svcId: { identifier: 'svcId', name: 'MySvc' } }
            });
            const result = parseCopyResponseEntity(input);
            expect(result?.externalControllerServiceReferences).toEqual({
                svcId: { identifier: 'svcId', name: 'MySvc' }
            });
        });
    });
});
