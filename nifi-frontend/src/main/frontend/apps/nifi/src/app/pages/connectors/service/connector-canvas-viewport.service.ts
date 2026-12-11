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

import { Injectable } from '@angular/core';
import { CanvasViewport } from '../../../ui/common/canvas/canvas-viewport';

/**
 * A canvas viewport that also records the copy sessions it originates, so a later paste into the
 * same process group can be offset from the original rather than centered.
 */
export interface ConnectorCanvasViewport extends CanvasViewport {
    registerOwnCopySession(copyResponseId: string, processGroupId: string): void;
}

/**
 * Holds the viewport of the mounted connector canvas. Viewport-dependent work (paste positioning,
 * copy sessions) reads it here so the viewport never travels through store actions.
 */
@Injectable({ providedIn: 'root' })
export class ConnectorCanvasViewportService {
    private viewport: ConnectorCanvasViewport | null = null;

    attach(viewport: ConnectorCanvasViewport): void {
        this.viewport = viewport;
    }

    /**
     * Clears the held viewport when it is still `viewport`, so a canvas being destroyed does not
     * clear one that has already replaced it.
     */
    detach(viewport: ConnectorCanvasViewport): void {
        if (this.viewport === viewport) {
            this.viewport = null;
        }
    }

    get(): ConnectorCanvasViewport | null {
        return this.viewport;
    }
}
