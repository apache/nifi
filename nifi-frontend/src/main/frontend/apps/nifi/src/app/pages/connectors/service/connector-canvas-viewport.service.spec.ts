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

import { CopySessionViewport } from '../../../ui/common/canvas/canvas-viewport';
import { ConnectorCanvasViewportService } from './connector-canvas-viewport.service';

function createViewport(): CopySessionViewport {
    return {
        getCanvasBoundingClientRect: vi.fn(),
        getCanvasPosition: vi.fn(),
        isBoundingBoxInViewport: vi.fn(),
        getRenderedComponentPositions: vi.fn(),
        getOwnCopySessionPasteCount: vi.fn(),
        recordOffsetPaste: vi.fn(),
        registerOwnCopySession: vi.fn()
    };
}

describe('ConnectorCanvasViewportService', () => {
    function setup() {
        return { service: new ConnectorCanvasViewportService() };
    }

    it('holds no viewport until one is attached', () => {
        const { service } = setup();

        expect(service.get()).toBeNull();
    });

    it('returns the attached viewport', () => {
        const { service } = setup();
        const viewport = createViewport();

        service.attach(viewport);

        expect(service.get()).toBe(viewport);
    });

    it('clears the viewport when the attached viewport detaches', () => {
        const { service } = setup();
        const viewport = createViewport();
        service.attach(viewport);

        service.detach(viewport);

        expect(service.get()).toBeNull();
    });

    it('keeps a replacement viewport when a previous viewport detaches', () => {
        const { service } = setup();
        const previous = createViewport();
        const replacement = createViewport();
        service.attach(previous);
        service.attach(replacement);

        service.detach(previous);

        expect(service.get()).toBe(replacement);
    });
});
