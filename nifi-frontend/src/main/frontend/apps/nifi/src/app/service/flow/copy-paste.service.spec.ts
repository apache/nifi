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

import { TestBed } from '@angular/core/testing';
import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { ClusterConnectionService } from '../cluster-connection.service';
import { CopyResponseEntity, PasteRequestStrategy } from '../../state/copy';
import { CanvasViewport } from '../../ui/common/canvas/canvas-viewport';
import { CopyPasteService } from './copy-paste.service';

describe('CopyPasteService', () => {
    function setup() {
        TestBed.configureTestingModule({
            providers: [
                provideHttpClient(),
                provideHttpClientTesting(),
                { provide: ClusterConnectionService, useValue: { isDisconnectionAcknowledged: () => false } }
            ]
        });

        return {
            service: TestBed.inject(CopyPasteService),
            http: TestBed.inject(HttpTestingController)
        };
    }

    function createViewport(overrides: Partial<CanvasViewport> = {}): CanvasViewport {
        return {
            getCanvasBoundingClientRect: vi.fn().mockReturnValue({ left: 0, top: 0, width: 1000, height: 800 }),
            getCanvasPosition: vi.fn().mockImplementation((point) => point),
            isBoundingBoxInViewport: vi.fn().mockReturnValue(true),
            getRenderedComponentPositions: vi.fn().mockReturnValue([]),
            getOwnCopySessionPasteCount: vi.fn().mockReturnValue(null),
            recordOffsetPaste: vi.fn(),
            ...overrides
        };
    }

    function createCopyResponse(): CopyResponseEntity {
        return {
            id: 'copy-1',
            processors: [{ componentType: 'PROCESSOR', position: { x: 100, y: 100 } }],
            connections: [{ componentType: 'CONNECTION', bends: [{ x: 300, y: 300 }] }]
        };
    }

    it('posts the copy request for the process group', () => {
        const { service, http } = setup();

        service.copy({ processGroupId: 'pg-1', copyRequestEntity: { processors: ['p1'] } }).subscribe();

        const request = http.expectOne('../nifi-api/process-groups/pg-1/copy');
        expect(request.request.method).toBe('POST');
        expect(request.request.body).toEqual({ processors: ['p1'] });
        request.flush({ id: 'copy-1' });
        http.verify();
    });

    it('puts the paste request with the disconnected node acknowledgement', () => {
        const { service, http } = setup();

        service
            .paste({
                processGroupId: 'pg-1',
                pasteRequest: { copyResponse: { id: 'copy-1' }, revision: { version: 1 } },
                pasteStrategy: PasteRequestStrategy.CENTER_ON_CANVAS
            })
            .subscribe();

        const request = http.expectOne('../nifi-api/process-groups/pg-1/paste');
        expect(request.request.method).toBe('PUT');
        expect(request.request.body).toEqual({
            copyResponse: { id: 'copy-1' },
            revision: { version: 1 },
            disconnectedNodeAcknowledged: false
        });
        request.flush({});
        http.verify();
    });

    it.each(['copy', 'paste'] as const)('fails %s without a request for an unsafe process group id', (operation) => {
        const { service, http } = setup();
        const error = vi.fn();

        const request$ =
            operation === 'copy'
                ? service.copy({ processGroupId: '../controller', copyRequestEntity: {} })
                : service.paste({
                      processGroupId: '../controller',
                      pasteRequest: { copyResponse: { id: 'copy-1' }, revision: { version: 1 } },
                      pasteStrategy: PasteRequestStrategy.CENTER_ON_CANVAS
                  });
        request$.subscribe({ error });

        expect(error).toHaveBeenCalledWith(expect.objectContaining({ name: 'UnsafeApiPathError' }));
        http.verify();
    });

    it('checks the copied content bounds against the supplied viewport', () => {
        const { service } = setup();
        const viewport = createViewport();

        expect(service.isCopiedContentInView(createCopyResponse(), viewport)).toBe(true);
        expect(viewport.isBoundingBoxInViewport).toHaveBeenCalledWith(
            { x: 100, y: 100, width: 352, height: 200 },
            false
        );
    });

    it('offsets every component and bend for repeated pastes without changing the original', () => {
        const { service } = setup();
        const copyResponse = createCopyResponse();

        const paste = service.toOffsetPasteRequest(copyResponse, 1);

        expect(paste.strategy).toBe(PasteRequestStrategy.OFFSET_FROM_ORIGINAL);
        expect(paste.copyResponse.processors?.[0].position).toEqual({ x: 150, y: 150 });
        expect(paste.copyResponse.connections?.[0].bends).toEqual([{ x: 350, y: 350 }]);
        expect(copyResponse.processors?.[0].position).toEqual({ x: 100, y: 100 });
    });

    it('centers the paste in the supplied viewport', () => {
        const { service } = setup();
        const viewport = createViewport();

        const paste = service.toCenteredPasteRequest(createCopyResponse(), viewport);

        // content spans (100, 100) to (452, 300), so its center moves from (276, 200) to (500, 400)
        expect(paste.strategy).toBe(PasteRequestStrategy.CENTER_ON_CANVAS);
        expect(paste.copyResponse.processors?.[0].position).toEqual({ x: 324, y: 300 });
        expect(paste.fitToScreen).toBeUndefined();
    });

    it('steps a centered paste away from content already rendered on the viewport', () => {
        const { service } = setup();
        const viewport = createViewport({
            getRenderedComponentPositions: vi.fn().mockReturnValue([{ x: 324, y: 300 }])
        });

        const paste = service.toCenteredPasteRequest(createCopyResponse(), viewport);

        expect(paste.copyResponse.processors?.[0].position).toEqual({ x: 349, y: 325 });
    });

    it('fits the paste to the screen when it does not fit the viewport', () => {
        const { service } = setup();
        const viewport = createViewport({ isBoundingBoxInViewport: vi.fn().mockReturnValue(false) });

        const paste = service.toCenteredPasteRequest(createCopyResponse(), viewport);

        expect(paste.fitToScreen).toBe(true);
        expect(paste.bbox?.scale).toBeGreaterThan(0);
    });
});
