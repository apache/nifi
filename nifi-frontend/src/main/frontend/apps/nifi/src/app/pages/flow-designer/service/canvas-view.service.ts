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

import { Injectable, inject } from '@angular/core';
import * as d3 from 'd3';
import { Store } from '@ngrx/store';
import { CanvasState } from '../state';
import { refreshBirdseyeView, transformComplete } from '../state/transform/transform.actions';
import { INITIAL_SCALE, INITIAL_TRANSLATE } from '../state/transform/transform.reducer';
import { ProcessGroupManager } from './manager/process-group-manager.service';
import { FunnelManager } from './manager/funnel-manager.service';
import { LabelManager } from './manager/label-manager.service';
import { ProcessorManager } from './manager/processor-manager.service';
import { PortManager } from './manager/port-manager.service';
import { RemoteProcessGroupManager } from './manager/remote-process-group-manager.service';
import { ConnectionManager } from './manager/connection-manager.service';
import { deselectAllComponents } from '../state/flow/flow.actions';
import { CanvasUtils } from './canvas-utils.service';
import { BoundingBox, CanvasViewport } from '../../../ui/common/canvas/canvas-viewport';
import {
    clampScale,
    isFiniteInBound,
    isScaleInBound,
    MAX_ABS_COORD,
    MAX_ABS_TRANSLATE,
    Position,
    MAX_SCALE,
    MIN_SCALE
} from '@nifi/shared';

@Injectable({
    providedIn: 'root'
})
export class CanvasView implements CanvasViewport {
    private store = inject<Store<CanvasState>>(Store);
    private canvasUtils = inject(CanvasUtils);
    private processorManager = inject(ProcessorManager);
    private processGroupManager = inject(ProcessGroupManager);
    private remoteProcessGroupManager = inject(RemoteProcessGroupManager);
    private portManager = inject(PortManager);
    private funnelManager = inject(FunnelManager);
    private labelManager = inject(LabelManager);
    private connectionManager = inject(ConnectionManager);

    private static readonly INCREMENT: number = 1.2;
    private static readonly MIN_SCALE_TO_RENDER: number = 0.4;

    private svg: any;
    private canvas: any;

    private k: number = INITIAL_SCALE;
    private x: number = INITIAL_TRANSLATE.x;
    private y: number = INITIAL_TRANSLATE.y;

    private behavior: any;

    private birdseyeTranslateInProgress = false;
    private allowTransition = false;

    private canvasInitialized = false;

    constructor() {
        let refreshed: Promise<void> | null;
        let panning = false;

        // define the behavior
        this.behavior = d3
            .zoom()
            .scaleExtent([MIN_SCALE, MAX_SCALE])
            .on('zoom', (event: any) => {
                // Reject any translate component that is non-finite or catastrophically large, and
                // reject scales outside [MIN_SCALE, MAX_SCALE] (also guards near-zero k that causes
                // division-by-zero in birdseye arithmetic). Per-axis partial-commit so a bad x
                // does not discard a valid y or k.
                if (isFiniteInBound(event.transform.x, MAX_ABS_TRANSLATE)) {
                    this.x = event.transform.x;
                }
                if (isFiniteInBound(event.transform.y, MAX_ABS_TRANSLATE)) {
                    this.y = event.transform.y;
                }
                if (isScaleInBound(event.transform.k)) {
                    this.k = event.transform.k;
                }

                // indicate that we are panning to prevent deselection in zoom.end below
                panning = true;

                // refresh the canvas
                refreshed = this.refresh({
                    transition: this.shouldTransition(),
                    refreshComponents: false,
                    refreshBirdseye: false
                });
            })
            .on('end', () => {
                if (!this.isBirdseyeEvent()) {
                    // ensure the canvas was actually refreshed
                    if (refreshed) {
                        // dispatch the current transform
                        this.store.dispatch(
                            transformComplete({
                                transform: {
                                    translate: {
                                        x: this.x,
                                        y: this.y
                                    },
                                    scale: this.k
                                }
                            })
                        );

                        this.updateCanvasVisibility();

                        // refresh the birdseye
                        refreshed.then(() => {
                            this.store.dispatch(refreshBirdseyeView());
                        });

                        // reset the refreshed deferred
                        refreshed = null;
                    }

                    if (!panning) {
                        // deselect as necessary if we are not panning
                        this.store.dispatch(deselectAllComponents());
                    }
                }

                // reset the panning flag
                panning = false;
            });
    }

    public init(svg: any, canvas: any): void {
        // Use document.fonts.ready if available, otherwise fallback to a resolved promise
        const fontsReady = document.fonts?.ready || Promise.resolve();

        fontsReady.then(() => {
            // re-render once the fonts have loaded, without the fonts
            // positions of elements on the canvas may be incorrect
            this.processorManager.render();
            this.processGroupManager.render();
            this.remoteProcessGroupManager.render();
            this.portManager.render();
            this.labelManager.render();
            this.funnelManager.render();
            this.connectionManager.render();
        });

        this.svg = svg;
        this.canvas = canvas;

        this.k = INITIAL_SCALE;
        this.x = INITIAL_TRANSLATE.x;
        this.y = INITIAL_TRANSLATE.y;

        this.labelManager.init();
        this.funnelManager.init();
        this.portManager.init();
        this.remoteProcessGroupManager.init();
        this.processGroupManager.init();
        this.processorManager.init();
        this.connectionManager.init();

        // add the behavior to the canvas and disable dbl click zoom
        this.svg.call(this.behavior).on('dblclick.zoom', null);

        this.canvasInitialized = true;
    }

    public getCanvasBoundingClientRect(): DOMRect | null {
        const canvasContainer: any = document.getElementById('canvas-container');
        if (canvasContainer == null) {
            return null;
        }

        return canvasContainer.getBoundingClientRect() as DOMRect;
    }

    // filters zoom events as programmatically modifying the translate or scale now triggers the handlers
    private isBirdseyeEvent(): boolean {
        return this.birdseyeTranslateInProgress;
    }

    private shouldTransition(): boolean {
        if (this.birdseyeTranslateInProgress) {
            return false;
        }

        return this.allowTransition;
    }

    public isSelectedComponentOnScreen(): boolean {
        const canvasContainer: any = document.getElementById('canvas-container');
        if (canvasContainer == null) {
            return false;
        }

        const selection: any = this.canvasUtils.getSelection();
        if (selection.size() !== 1) {
            return false;
        }
        const d = selection.datum();

        let translate = [this.x, this.y];
        const scale = this.k;

        // scale the translation
        translate = [translate[0] / scale, translate[1] / scale];

        // get the normalized screen width and height
        const screenWidth = canvasContainer.offsetWidth / scale;
        const screenHeight = canvasContainer.offsetHeight / scale;

        // calculate the screen bounds one screens worth in each direction
        const screenLeft = -translate[0];
        const screenTop = -translate[1];
        const screenRight = screenLeft + screenWidth;
        const screenBottom = screenTop + screenHeight;

        if (this.canvasUtils.isConnection(selection)) {
            let connectionX, connectionY;
            if (d.bends.length > 0) {
                const i: number = Math.min(Math.max(0, d.labelIndex), d.bends.length - 1);
                connectionX = d.bends[i].x;
                connectionY = d.bends[i].y;
            } else {
                connectionX = (d.start.x + d.end.x) / 2;
                connectionY = (d.start.y + d.end.y) / 2;
            }

            return (
                screenLeft < connectionX &&
                screenRight > connectionX &&
                screenTop < connectionY &&
                screenBottom > connectionY
            );
        } else {
            const componentLeft: number = d.position.x;
            const componentTop: number = d.position.y;
            const componentRight: number = componentLeft + d.dimensions.width;
            const componentBottom: number = componentTop + d.dimensions.height;

            // determine if the component is now visible
            return (
                screenLeft < componentRight &&
                screenRight > componentLeft &&
                screenTop < componentBottom &&
                screenBottom > componentTop
            );
        }
    }

    /**
     * Determines if a bounding box is in the current viewable canvas area.
     *
     * @param {type} boundingBox       Bounding box to check.
     * @param {boolean} strict         If true, the entire bounding box must be in the viewport.
     *                                 If false, only part of the bounding box must be in the viewport.
     * @returns {boolean}
     */
    public isBoundingBoxInViewport(boundingBox: BoundingBox, strict: boolean): boolean {
        const canvasContainer: any = document.getElementById('canvas-container');
        if (!canvasContainer) {
            return false;
        }

        // scale the translation
        const translate = [this.x / this.k, this.y / this.k];

        // get the normalized screen width and height
        const screenWidth = canvasContainer.offsetWidth / this.k;
        const screenHeight = canvasContainer.offsetHeight / this.k;

        // calculate the screen bounds one screens worth in each direction
        const screenLeft = -translate[0];
        const screenTop = -translate[1];
        const screenRight = screenLeft + screenWidth;
        const screenBottom = screenTop + screenHeight;

        const left = Math.ceil(boundingBox.x);
        const right = Math.floor(boundingBox.x + boundingBox.width);
        const top = Math.ceil(boundingBox.y);
        const bottom = Math.floor(boundingBox.y + boundingBox.height);

        if (strict) {
            return !(left < screenLeft || right > screenRight || top < screenTop || bottom > screenBottom);
        } else {
            return (
                ((left > screenLeft && left < screenRight) || (right < screenRight && right > screenLeft)) &&
                ((top > screenTop && top < screenBottom) || (bottom < screenBottom && bottom > screenTop))
            );
        }
    }

    /**
     * The canvas-space positions of the components rendered on this canvas, scoped to this view's own
     * d3 selection.
     */
    public getRenderedComponentPositions(): Position[] {
        if (!this.canvas) {
            return [];
        }

        const positions: Position[] = [];
        this.canvas.selectAll('g.component').each((d: any) => {
            if (d?.position) {
                positions.push({ x: d.position.x, y: d.position.y });
            }
        });
        return positions;
    }

    /**
     * Copy sessions originated by this canvas, keyed by `CopyResponseEntity.id`. The Flow Designer's
     * paste effect determines provenance from the shared copy state, so nothing registers a session
     * here and every lookup returns `null`.
     */
    private ownCopySessions = new Map<string, { processGroupId: string; pasteCount: number }>();

    public registerOwnCopySession(copyResponseId: string, processGroupId: string): void {
        this.ownCopySessions.set(copyResponseId, { processGroupId, pasteCount: 0 });
    }

    public getOwnCopySessionPasteCount(copyResponseId: string, processGroupId: string): number | null {
        const session = this.ownCopySessions.get(copyResponseId);
        if (!session || session.processGroupId !== processGroupId) {
            return null;
        }
        return session.pasteCount;
    }

    public recordOffsetPaste(copyResponseId: string): void {
        const session = this.ownCopySessions.get(copyResponseId);
        if (session) {
            session.pasteCount += 1;
        }
    }

    public updateCanvasVisibility(): void {
        const canvasContainer: any = document.getElementById('canvas-container');

        if (canvasContainer == null) {
            return;
        }

        let translate = [this.x, this.y];
        const scale = this.k;

        // scale the translation
        translate = [translate[0] / scale, translate[1] / scale];

        // get the normalized screen width and height
        const screenWidth = canvasContainer.offsetWidth / scale;
        const screenHeight = canvasContainer.offsetHeight / scale;

        // calculate the screen bounds one screens worth in each direction
        const screenLeft = -translate[0] - screenWidth;
        const screenTop = -translate[1] - screenHeight;
        const screenRight = screenLeft + screenWidth * 3;
        const screenBottom = screenTop + screenHeight * 3;

        // detects whether a component is visible and should be rendered
        const isComponentVisible = (d: any) => {
            if (!this.shouldRenderPerScale()) {
                return false;
            }

            const left: number = d.position.x;
            const top: number = d.position.y;
            const right: number = left + d.dimensions.width;
            const bottom: number = top + d.dimensions.height;

            // determine if the component is now visible
            return screenLeft < right && screenRight > left && screenTop < bottom && screenBottom > top;
        };

        // detects whether a connection is visible and should be rendered
        const isConnectionVisible = (d: any) => {
            if (!this.shouldRenderPerScale()) {
                return false;
            }

            const { x, y } = this.canvasUtils.getPositionForCenteringConnection(d);

            return screenLeft < x && screenRight > x && screenTop < y && screenBottom > y;
        };

        // marks the specific component as visible and determines if its entering or leaving visibility
        const updateVisibility = (selection: any, d: any, isVisible: (d: any) => boolean) => {
            const visible: boolean = isVisible(d);
            const wasVisible: boolean = selection.classed('visible');

            // mark the selection as appropriate
            selection
                .classed('visible', visible)
                .classed('entering', () => visible && !wasVisible)
                .classed('leaving', () => !visible && wasVisible);
        };

        // update the visibility
        this.processorManager.selectAll().each((d: any, i: number, nodes: Element[]) => {
            updateVisibility(d3.select(nodes[i]), d, isComponentVisible);
        });
        this.processGroupManager.selectAll().each((d: any, i: number, nodes: Element[]) => {
            updateVisibility(d3.select(nodes[i]), d, isComponentVisible);
        });
        this.remoteProcessGroupManager.selectAll().each((d: any, i: number, nodes: Element[]) => {
            updateVisibility(d3.select(nodes[i]), d, isComponentVisible);
        });
        this.portManager.selectAll().each((d: any, i: number, nodes: Element[]) => {
            updateVisibility(d3.select(nodes[i]), d, isComponentVisible);
        });
        this.labelManager.selectAll().each((d: any, i: number, nodes: Element[]) => {
            updateVisibility(d3.select(nodes[i]), d, isComponentVisible);
        });
        this.funnelManager.selectAll().each((d: any, i: number, nodes: Element[]) => {
            updateVisibility(d3.select(nodes[i]), d, isComponentVisible);
        });
        this.connectionManager.selectAll().each((d: any, i: number, nodes: Element[]) => {
            updateVisibility(d3.select(nodes[i]), d, isConnectionVisible);
        });

        // trigger pan
        this.processorManager.pan();
        this.processGroupManager.pan();
        this.remoteProcessGroupManager.pan();
        this.portManager.pan();
        this.labelManager.pan();
        this.funnelManager.pan();
        this.connectionManager.pan();
    }

    /**
     * Whether a component should be rendered based solely on the current scale.
     *
     * @returns {Boolean}
     */
    private shouldRenderPerScale(): boolean {
        return this.k >= CanvasView.MIN_SCALE_TO_RENDER;
    }

    public centerSelectedComponents(allowTransition: boolean): void {
        const selection: any = this.canvasUtils.getSelection();
        if (selection.empty()) {
            return;
        }

        let bbox;
        if (selection.size() === 1) {
            bbox = this.getSingleSelectionBoundingClientRect(selection);
        } else {
            bbox = this.getSelectionBoundingClientRect(selection);
        }

        if (!bbox) {
            return;
        }

        this.allowTransition = allowTransition;
        this.centerBoundingBox(bbox);
        this.allowTransition = false;
    }

    private getSingleSelectionBoundingClientRect(selection: any): any {
        let bbox;
        if (this.canvasUtils.isConnection(selection)) {
            const d = selection.datum();

            // get the position of the connection label
            const { x, y } = this.canvasUtils.getPositionForCenteringConnection(d);

            bbox = {
                x: x,
                y: y,
                width: 1,
                height: 1
            };
        } else {
            const selectionData = selection.datum();
            const selectionPosition = selectionData.position;

            bbox = {
                x: selectionPosition.x,
                y: selectionPosition.y,
                width: selectionData.dimensions.width,
                height: selectionData.dimensions.height
            };
        }

        return bbox;
    }

    /**
     * Get a BoundingClientRect, normalized to the canvas, that encompasses all nodes in a given selection.
     * Returns null when the selection is empty.
     */
    public getSelectionBoundingClientRect(selection: any): any | null {
        if (selection.empty()) {
            return null;
        }

        let yOffset = 0;

        const canvasContainer: any = document.getElementById('canvas-container');
        if (canvasContainer) {
            yOffset = canvasContainer.getBoundingClientRect().top;
        }

        // Use POSITIVE/NEGATIVE_INFINITY as sentinel seeds so that selections
        // that live entirely in negative canvas space are aggregated correctly.
        // Number.MAX_VALUE / Number.MIN_VALUE seeds would clamp the aggregate
        // to positive space and produce an incorrect bounding box.
        const initialBBox: any = {
            x: Number.POSITIVE_INFINITY,
            y: Number.POSITIVE_INFINITY,
            right: Number.NEGATIVE_INFINITY,
            bottom: Number.NEGATIVE_INFINITY
        };

        const bbox = selection.nodes().reduce((aggregateBBox: any, node: any) => {
            const rect = node.getBoundingClientRect();
            aggregateBBox.x = Math.min(rect.x, aggregateBBox.x);
            aggregateBBox.y = Math.min(rect.y, aggregateBBox.y);
            aggregateBBox.right = Math.max(rect.right, aggregateBBox.right);
            aggregateBBox.bottom = Math.max(rect.bottom, aggregateBBox.bottom);

            return aggregateBBox;
        }, initialBBox);

        // normalize the bounding box with scale and translate
        bbox.x = (bbox.x - this.x) / this.k;
        bbox.y = (bbox.y - yOffset - this.y) / this.k;
        bbox.right = (bbox.right - this.x) / this.k;
        bbox.bottom = (bbox.bottom - yOffset - this.y) / this.k;

        bbox.width = bbox.right - bbox.x;
        bbox.height = bbox.bottom - bbox.y;
        bbox.top = bbox.y;
        bbox.left = bbox.x;

        return bbox;
    }

    /**
     * Translates a position to the space visible on the canvas
     *
     * @param position
     *
     * @returns {Position | null}
     */
    public getCanvasPosition(position: Position): Position | null {
        const canvasContainer: any = document.getElementById('canvas-container');
        if (!canvasContainer) {
            return null;
        }

        const rect = canvasContainer.getBoundingClientRect();

        // translate the point onto the canvas
        const canvasDropPoint = {
            x: position.x - rect.left,
            y: position.y - rect.top
        };

        // if the position is over the canvas fire an event to add the new item
        if (
            canvasDropPoint.x >= 0 &&
            canvasDropPoint.x < rect.width &&
            canvasDropPoint.y >= 0 &&
            canvasDropPoint.y < rect.height
        ) {
            // adjust the x and y coordinates accordingly
            const x = canvasDropPoint.x / this.k - this.x / this.k;
            const y = canvasDropPoint.y / this.k - this.y / this.k;

            // Reject any result that is outside the canvas-coordinate bound before it leaves
            // this function: this is the write-side path that originally persists bad coordinates,
            // so a corrupted transform must not produce a coordinate that re-poisons the backend.
            if (!isFiniteInBound(x, MAX_ABS_COORD) || !isFiniteInBound(y, MAX_ABS_COORD)) {
                return null;
            }

            return { x, y };
        }

        return null;
    }

    /**
     * Centers the canvas to a bounding box. If a scale is provided, it will zoom to that scale.
     * @param {type} boundingBox
     */
    public centerBoundingBox(boundingBox: any): void {
        let scale: number = this.k;
        if (boundingBox.scale != null) {
            scale = boundingBox.scale;
        }

        const center: number[] = this.getCenterForBoundingBox(boundingBox);

        // calculate the difference between the center point and the position of this component and convert to screen space
        this.transform([(center[0] - boundingBox.x) * scale, (center[1] - boundingBox.y) * scale], scale);
    }

    /**
     * Gets the coordinates necessary to center a bounding box on the screen.
     *
     * @param {type} boundingBox
     * @returns {number[]}
     */
    public getCenterForBoundingBox(boundingBox: any): number[] {
        let scale: number = this.k;
        if (boundingBox.scale != null) {
            scale = boundingBox.scale;
        }

        // get the canvas normalized width and height
        const canvasContainer: any = document.getElementById('canvas-container');
        const screenWidth: number = canvasContainer.offsetWidth / scale;
        const screenHeight: number = canvasContainer.offsetHeight / scale;

        // determine the center location for this component in canvas space
        return [screenWidth / 2 - boundingBox.width / 2, screenHeight / 2 - boundingBox.height / 2];
    }

    /**
     * Translates by the specified translation.
     *
     * @param translate
     */
    public translate(translate: [number, number]): void {
        this.behavior.translateBy(this.svg, translate[0], translate[1]);
    }

    public birdseyeDragStart(): void {
        this.birdseyeTranslateInProgress = true;
    }

    public birdseyeDragEnd(): void {
        this.birdseyeTranslateInProgress = false;

        this.updateCanvasVisibility();

        // dispatch the current transform
        this.store.dispatch(
            transformComplete({
                transform: {
                    translate: {
                        x: this.x,
                        y: this.y
                    },
                    scale: this.k
                }
            })
        );
    }

    /**
     * Scales by the specified scale.
     *
     * @param {number} scale        The factor to scale by
     */
    public scale(scale: any): void {
        this.behavior.scaleBy(this.svg, scale);
    }

    /**
     * Sets the current transform.
     *
     * @param translate
     * @param scale
     */
    public transform(translate: any, scale: any): void {
        // Reject degenerate transforms before they can overwrite d3's internal zoom state.
        if (
            !translate ||
            !isFiniteInBound(translate[0], MAX_ABS_TRANSLATE) ||
            !isFiniteInBound(translate[1], MAX_ABS_TRANSLATE) ||
            !isScaleInBound(scale)
        ) {
            return;
        }
        this.behavior.transform(this.svg, d3.zoomIdentity.translate(translate[0], translate[1]).scale(scale));
    }

    /**
     * Zooms in a single zoom increment.
     */
    public zoomIn(): void {
        this.allowTransition = true;
        this.scale(CanvasView.INCREMENT);
        this.allowTransition = false;
    }

    /**
     * Zooms out a single zoom increment.
     */
    public zoomOut(): void {
        this.allowTransition = true;
        this.scale(1 / CanvasView.INCREMENT);
        this.allowTransition = false;
    }

    /**
     * Zooms to fit the entire graph on the canvas.
     */
    public fit(allowTransition: boolean): void {
        const translate = [this.x, this.y];
        const scale: number = this.k;
        let newScale: number;

        // get the canvas normalized width and height
        const canvasContainer: any = document.getElementById('canvas-container');
        if (canvasContainer == null) {
            // DOM not yet mounted (e.g. called from the zoomFit fallback in restoreViewport$ before
            // the canvas element exists). Nothing to fit — skip rather than throw.
            return;
        }
        const canvasBoundingBox: any = canvasContainer.getBoundingClientRect();
        const canvasWidth = canvasBoundingBox.width - 50;
        const canvasHeight = canvasBoundingBox.height - 50;

        // Guard against a zero-size container (e.g. during component init before layout completes).
        // Dividing by a zero dimension would produce Infinity, corrupting the d3 zoom transform.
        if (canvasWidth <= 0 || canvasHeight <= 0) {
            return;
        }

        // get the bounding box for the graph
        const graph: any = d3.select('#canvas');
        const graphBox = graph.node().getBoundingClientRect();
        const graphWidth: number = graphBox.width / scale;
        const graphHeight: number = graphBox.height / scale;
        let graphLeft: number = graphBox.left / scale;
        let graphTop: number = (graphBox.top - canvasBoundingBox.top) / scale;
        const x = translate[0] / scale;
        const y = translate[1] / scale;

        // On an empty process group graphBox is 0×0. Reset to identity rather than letting
        // 0/0 propagate as NaN through the transform computation.
        if (graphBox.width === 0 && graphBox.height === 0) {
            this.allowTransition = allowTransition;
            this.transform([0, 0], 1);
            this.allowTransition = false;
            return;
        }

        // adjust the scale to ensure the entire graph is visible
        if (graphWidth > canvasWidth || graphHeight > canvasHeight) {
            newScale = Math.min(canvasWidth / graphWidth, canvasHeight / graphHeight);

            // clampScale handles NaN from 0/0 and out-of-range values in one step
            newScale = clampScale(newScale);
        } else {
            newScale = 1;

            graphLeft -= (canvasWidth - graphWidth) / 2;
            graphTop -= (canvasHeight - graphHeight) / 2;
        }

        this.allowTransition = allowTransition;
        this.centerBoundingBox({
            x: graphLeft - x,
            y: graphTop - y,
            width: canvasWidth / newScale,
            height: canvasHeight / newScale,
            scale: newScale
        });
        this.allowTransition = false;
    }

    /**
     * Zooms to the actual size (1 to 1).
     */
    actualSize(): void {
        const translate = [this.x, this.y];
        const scale: number = this.k;

        // get the first selected component
        const selection: any = this.canvasUtils.getSelection();

        // box to zoom towards
        let box;

        const canvasContainer: any = document.getElementById('canvas-container');
        const canvasBoundingBox: any = canvasContainer.getBoundingClientRect();

        // if components have been selected position the view accordingly
        if (!selection.empty()) {
            // gets the data for the first component
            const selectionBox = selection.node().getBoundingClientRect();

            // get the bounding box for the selected components
            box = {
                x: selectionBox.left / scale - translate[0] / scale,
                y: (selectionBox.top - canvasBoundingBox.top) / scale - translate[1] / scale,
                width: selectionBox.width / scale,
                height: selectionBox.height / scale,
                scale: 1
            };
        } else {
            // get the canvas normalized width and height
            const screenWidth: number = canvasBoundingBox.width / scale;
            const screenHeight: number = canvasBoundingBox.height / scale;

            // center around the center of the screen accounting for the translation accordingly
            box = {
                x: screenWidth / 2 - translate[0] / scale,
                y: screenHeight / 2 - translate[1] / scale,
                width: 1,
                height: 1,
                scale: 1
            };
        }

        this.allowTransition = true;
        this.centerBoundingBox(box);
        this.allowTransition = false;
    }

    /**
     * Refreshes the view based on the configured translation and scale.
     *
     * @param {object} options Options for the refresh operation
     */
    private async refresh({
        transition = false,
        refreshComponents = true,
        refreshBirdseye = true
    }: {
        transition?: boolean;
        refreshComponents?: boolean;
        refreshBirdseye?: boolean;
    } = {}): Promise<void> {
        await new Promise<void>((resolve) => {
            // update component visibility
            if (refreshComponents) {
                this.updateCanvasVisibility();
            }

            const t = [this.x, this.y];
            const s = this.k;

            // update the canvas
            if (transition) {
                this.canvas
                    .transition()
                    .duration(500)
                    .attr('transform', () => 'translate(' + t + ') scale(' + s + ')')
                    .on('end', () => {
                        // refresh birdseye if appropriate
                        if (refreshBirdseye) {
                            this.store.dispatch(refreshBirdseyeView());
                        }

                        resolve();
                    });
            } else {
                this.canvas.attr('transform', () => 'translate(' + t + ') scale(' + s + ')');

                // refresh birdseye if appropriate
                if (refreshBirdseye) {
                    this.store.dispatch(refreshBirdseyeView());
                }

                resolve();
            }
        });
    }

    public isCanvasInitialized(): boolean {
        return this.canvasInitialized;
    }

    public destroy(): void {
        this.canvasInitialized = false;

        this.labelManager.destroy();
        this.funnelManager.destroy();
        this.portManager.destroy();
        this.remoteProcessGroupManager.destroy();
        this.processGroupManager.destroy();
        this.processorManager.destroy();
        this.connectionManager.destroy();

        this.k = INITIAL_SCALE;
        this.x = INITIAL_TRANSLATE.x;
        this.y = INITIAL_TRANSLATE.y;

        this.svg = null;
        this.canvas = null;
    }
}
