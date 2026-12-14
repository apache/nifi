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

import { Position } from '@nifi/shared';

/**
 * Axis-aligned bounding box in canvas coordinate space (the space components are positioned in,
 * not screen space).
 */
export interface BoundingBox {
    x: number;
    y: number;
    width: number;
    height: number;
}

/**
 * The viewport operations a canvas surface exposes so page-agnostic services (paste positioning,
 * for example) can work against any canvas without depending on a particular implementation.
 *
 * Three coordinate spaces appear in this contract:
 * - Screen coordinates: pixels relative to the browser viewport (`MouseEvent.pageX`, `DOMRect`).
 * - Canvas coordinates: the unscaled, untranslated space components are positioned in.
 *   `BoundingBox` and `getRenderedComponentPositions()` use this space.
 * - Element-local coordinates: internal to `getCanvasPosition()` and not exposed.
 */
export interface CanvasViewport {
    /**
     * The screen-space rectangle of the canvas host element, or `null` when the canvas is not
     * initialized.
     */
    getCanvasBoundingClientRect(): DOMRect | null;

    /**
     * Projects a screen-space point into canvas coordinates. Returns `null` when the canvas is not
     * initialized or the projected point is out of range.
     */
    getCanvasPosition(point: Position): Position | null;

    /**
     * Whether a canvas-space bounding box is visible at the current pan and zoom. When `strict` is
     * true the whole box must be visible; otherwise any overlap counts. Returns `false` when the
     * canvas is not initialized.
     */
    isBoundingBoxInViewport(bbox: BoundingBox, strict: boolean): boolean;

    /**
     * The canvas-space positions of every component rendered on this canvas. Implementations must
     * scope the lookup to their own surface so multiple mounted canvases do not leak into each other.
     */
    getRenderedComponentPositions(): Position[];
}

/**
 * A canvas viewport that also tracks the copy sessions it originates, so a later paste into the
 * same Process Group can be offset from the original rather than centered.
 */
export interface CopySessionViewport extends CanvasViewport {
    /**
     * Records a copy session this canvas originated in `processGroupId`, starting with a paste count
     * of zero.
     */
    registerOwnCopySession(copyResponseId: string, processGroupId: string): void;

    /**
     * The paste count for a copy session this canvas originated in `processGroupId`, or `null` when
     * the copied content came from elsewhere (another canvas, another tab, an external source) or
     * from a different Process Group. A number means the paste should be offset from the original
     * position by that increment; `null` means it should be centered.
     *
     * Provenance is tracked per canvas instance rather than in shared state because the reusable
     * canvas can be mounted more than once at the same time.
     */
    getOwnCopySessionPasteCount(copyResponseId: string, processGroupId: string): number | null;

    /**
     * Increments the paste count for a copy session this canvas originated so repeated offset pastes
     * do not stack. Does nothing for unknown ids.
     */
    recordOffsetPaste(copyResponseId: string): void;
}
