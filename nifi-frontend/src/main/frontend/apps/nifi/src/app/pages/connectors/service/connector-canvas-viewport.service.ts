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
import { CopySessionViewport } from '../../../ui/common/canvas/canvas-viewport';

/**
 * Holds the viewport of the mounted connector canvas. Viewport-dependent work (paste positioning,
 * copy sessions) reads it here so the viewport never travels through store actions.
 */
@Injectable({ providedIn: 'root' })
export class ConnectorCanvasViewportService {
    private viewport: CopySessionViewport | null = null;

    attach(viewport: CopySessionViewport): void {
        this.viewport = viewport;
    }

    /**
     * Clears the held viewport when it is still `viewport`, so a canvas being destroyed does not
     * clear one that has already replaced it.
     */
    detach(viewport: CopySessionViewport): void {
        if (this.viewport === viewport) {
            this.viewport = null;
        }
    }

    get(): CopySessionViewport | null {
        return this.viewport;
    }
}
