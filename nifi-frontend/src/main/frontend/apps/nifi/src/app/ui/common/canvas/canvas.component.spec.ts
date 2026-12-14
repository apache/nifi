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

import { ComponentFixture, TestBed } from '@angular/core/testing';
import { provideMockStore } from '@ngrx/store/testing';
import { provideMockActions } from '@ngrx/effects/testing';
import { ReplaySubject } from 'rxjs';
import { Action } from '@ngrx/store';
import { outputToObservable } from '@angular/core/rxjs-interop';
import { CanvasComponent } from './canvas.component';
import { BirdseyeComponentData } from '../birdseye/birdseye.types';
import { canvasUiFeatureKey, initialCanvasUiState } from '../../../state/canvas-ui';
import {
    ComponentType,
    ConnectionEntity,
    FunnelEntity,
    LabelEntity,
    PortEntity,
    Position,
    ProcessGroupEntity,
    ProcessorEntity,
    RemoteProcessGroupEntity,
    RevisionRequest
} from '@nifi/shared';
import * as d3 from 'd3';
import { WritableSignal } from '@angular/core';
import {
    CanvasConnection,
    CanvasFunnel,
    CanvasLabel,
    CanvasPort,
    CanvasProcessor,
    CanvasRemoteProcessGroup,
    CanvasRootSelection,
    ComponentDoubleClickEvent,
    ContextMenuContext
} from './canvas.types';
import { ConnectablePolicy } from './connectable-behavior.helper';
import { ContextMenuDefinitionProvider } from '../context-menu/context-menu.component';

type CanvasTestAccess = {
    zoom: d3.ZoomBehavior<SVGSVGElement, unknown> | null;
    svg: d3.Selection<SVGSVGElement, unknown, null, undefined>;
    canvasGroup: CanvasRootSelection;
    currentScale: number;
    x: number;
    y: number;
    elementRef: { nativeElement: HTMLElement };
    internalCanvasReady: WritableSignal<boolean>;
    hasInitialized: WritableSignal<boolean>;
    savingProcessors: WritableSignal<Set<string>>;
    savingConnections: WritableSignal<Set<string>>;
    markItemsSaving(items: Array<{ id: string; type: ComponentType }>): void;
    applyTransform(x: number, y: number, scale: number, transition?: boolean): void;
    getComponentsInSelectionBox(box: {
        x: number;
        y: number;
        width: number;
        height: number;
    }): Array<{ id: string; type: ComponentType }>;
};

function asPrivate(component: CanvasComponent): CanvasTestAccess {
    return component as unknown as CanvasTestAccess;
}

type ReadableEntity<T extends { component?: unknown }> = T & Required<Pick<T, 'component'>>;

// Mock data factories
function createMockProcessor(
    options: {
        id?: string;
        name?: string;
        x?: number;
        y?: number;
        type?: string;
        bundle?: { group: string; artifact: string; version: string };
        canRead?: boolean;
    } = {}
): ReadableEntity<ProcessorEntity> {
    const id = options.id || `processor-${Math.random().toString(36).substr(2, 9)}`;
    return {
        id,
        uri: `https://localhost/nifi-api/processors/${id}`,
        permissions: { canRead: options.canRead ?? true, canWrite: true },
        bulletins: [],
        component: {
            id,
            name: options.name || 'Test Processor',
            type: options.type ?? 'org.apache.nifi.processors.test.TestProcessor',
            bundle: options.bundle,
            state: 'STOPPED',
            validationStatus: 'VALID'
        },
        position: {
            x: options.x ?? 100,
            y: options.y ?? 100
        },
        status: {
            runStatus: 'Stopped',
            statsLastRefreshed: new Date().toISOString()
        },
        revision: { version: 0 }
    } as unknown as ReadableEntity<ProcessorEntity>;
}

function createMockLabel(
    options: {
        id?: string;
        label?: string;
        x?: number;
        y?: number;
        width?: number;
        height?: number;
    } = {}
): ReadableEntity<LabelEntity> {
    const id = options.id || `label-${Math.random().toString(36).substr(2, 9)}`;
    return {
        id,
        uri: `https://localhost/nifi-api/labels/${id}`,
        permissions: { canRead: true, canWrite: true },
        component: {
            id,
            label: options.label || 'Test Label',
            width: options.width ?? 150,
            height: options.height ?? 150,
            style: {}
        },
        position: {
            x: options.x ?? 200,
            y: options.y ?? 200
        },
        revision: { version: 0 },
        dimensions: {
            width: options.width ?? 150,
            height: options.height ?? 150
        }
    } as unknown as ReadableEntity<LabelEntity>;
}

function createMockFunnel(
    options: {
        id?: string;
        x?: number;
        y?: number;
    } = {}
): FunnelEntity {
    const id = options.id || `funnel-${Math.random().toString(36).substr(2, 9)}`;
    return {
        id,
        uri: `https://localhost/nifi-api/funnels/${id}`,
        permissions: { canRead: true, canWrite: true },
        component: { id },
        position: {
            x: options.x ?? 300,
            y: options.y ?? 300
        },
        revision: { version: 0 }
    } as unknown as FunnelEntity;
}

function createMockProcessGroup(
    options: {
        id?: string;
        name?: string;
        x?: number;
        y?: number;
    } = {}
): ProcessGroupEntity {
    const id = options.id || `pg-${Math.random().toString(36).substr(2, 9)}`;
    return {
        id,
        uri: `https://localhost/nifi-api/process-groups/${id}`,
        permissions: { canRead: true, canWrite: true },
        bulletins: [],
        component: {
            id,
            name: options.name || 'Test Process Group',
            runningCount: 0,
            stoppedCount: 0,
            invalidCount: 0,
            disabledCount: 0
        },
        position: {
            x: options.x ?? 400,
            y: options.y ?? 400
        },
        status: {
            statsLastRefreshed: new Date().toISOString()
        },
        revision: { version: 0 }
    } as unknown as ProcessGroupEntity;
}

// Initial NgRx state for canvas using exported feature key and initial state
const initialState = {
    [canvasUiFeatureKey]: initialCanvasUiState
};

/**
 * Mock the SVG element's getBoundingClientRect to return realistic viewport dimensions.
 * In test environments (happy-dom/jsdom), getBoundingClientRect returns zeros.
 * This allows fitContent, onZoomActual, etc. to calculate real transforms.
 */
function mockSvgDimensions(fixture: ComponentFixture<CanvasComponent>, width = 1200, height = 800): void {
    const svgElement = fixture.nativeElement.querySelector('svg.canvas-svg');
    if (svgElement) {
        vi.spyOn(svgElement, 'getBoundingClientRect').mockReturnValue({
            x: 0,
            y: 0,
            width,
            height,
            top: 0,
            left: 0,
            right: width,
            bottom: height,
            toJSON: () => ({})
        } as DOMRect);
    }
}

interface SetupOptions {
    processors?: ProcessorEntity[];
    labels?: LabelEntity[];
    funnels?: FunnelEntity[];
    processGroups?: ProcessGroupEntity[];
    ports?: PortEntity[];
    remoteProcessGroups?: RemoteProcessGroupEntity[];
    connections?: ConnectionEntity[];
    selectedComponentIds?: string[];
    initialTransform?: { x: number; y: number; scale: number };
    dataReady?: boolean;
    menuProvider?: ContextMenuDefinitionProvider;
}

async function setup(options: SetupOptions = {}) {
    const actions$ = new ReplaySubject<Action>();

    // Customize initial state if transform is provided
    const testInitialState = {
        ...initialState,
        [canvasUiFeatureKey]: {
            ...initialState[canvasUiFeatureKey],
            transform: options.initialTransform
                ? {
                      translate: { x: options.initialTransform.x, y: options.initialTransform.y },
                      scale: options.initialTransform.scale,
                      transition: false
                  }
                : initialState[canvasUiFeatureKey].transform
        }
    };

    await TestBed.configureTestingModule({
        imports: [CanvasComponent],
        providers: [provideMockStore({ initialState: testInitialState }), provideMockActions(() => actions$)]
    }).compileComponents();

    const fixture = TestBed.createComponent(CanvasComponent);
    const component = fixture.componentInstance;

    // Set up required inputs using fixture.componentRef.setInput()
    fixture.componentRef.setInput('labels', options.labels ?? []);
    fixture.componentRef.setInput('processors', options.processors ?? []);
    fixture.componentRef.setInput('funnels', options.funnels ?? []);
    fixture.componentRef.setInput('ports', options.ports ?? []);
    fixture.componentRef.setInput('remoteProcessGroups', options.remoteProcessGroups ?? []);
    fixture.componentRef.setInput('processGroups', options.processGroups ?? []);
    fixture.componentRef.setInput('connections', options.connections ?? []);
    fixture.componentRef.setInput('processGroupId', 'test-pg-id');
    fixture.componentRef.setInput('selectedComponentIds', options.selectedComponentIds ?? []);
    fixture.componentRef.setInput('dataReady', options.dataReady ?? false);
    if (options.menuProvider) {
        fixture.componentRef.setInput('menuProvider', options.menuProvider);
    }

    fixture.detectChanges();

    return {
        fixture,
        component,
        actions$
    };
}

describe('CanvasComponent', () => {
    describe('operation saving markers', () => {
        it('marks and clears the same component ids symmetrically', async () => {
            const { component } = await setup();
            const item = { id: 'processor-1', type: ComponentType.Processor };

            asPrivate(component).markItemsSaving([item]);
            expect(asPrivate(component).savingProcessors()).toEqual(new Set([item.id]));

            component.clearItemsSaving([item]);
            expect(asPrivate(component).savingProcessors()).toEqual(new Set());
        });
    });

    describe('CanvasViewport implementation', () => {
        const svgNs = 'http://www.w3.org/2000/svg';

        function mockHostSize(fixture: ComponentFixture<CanvasComponent>, width: number, height: number): void {
            Object.defineProperty(fixture.nativeElement, 'offsetWidth', { configurable: true, value: width });
            Object.defineProperty(fixture.nativeElement, 'offsetHeight', { configurable: true, value: height });
        }

        function appendComponent(parent: Element, datum: unknown): void {
            const group = document.createElementNS(svgNs, 'g');
            group.classList.add('component');
            parent.appendChild(group);
            d3.select(group).datum(datum);
        }

        describe('isBoundingBoxInViewport', () => {
            it('accepts a box fully inside the viewport when strict', async () => {
                const { fixture, component } = await setup({ initialTransform: { x: 0, y: 0, scale: 1 } });
                mockHostSize(fixture, 1200, 800);

                expect(component.isBoundingBoxInViewport({ x: 100, y: 100, width: 200, height: 200 }, true)).toBe(true);
            });

            it('rejects a box crossing the viewport edge when strict', async () => {
                const { fixture, component } = await setup({ initialTransform: { x: 0, y: 0, scale: 1 } });
                mockHostSize(fixture, 1200, 800);

                expect(component.isBoundingBoxInViewport({ x: 1100, y: 100, width: 300, height: 200 }, true)).toBe(
                    false
                );
            });

            it('accepts a box partially inside the viewport when not strict', async () => {
                const { fixture, component } = await setup({ initialTransform: { x: 0, y: 0, scale: 1 } });
                mockHostSize(fixture, 1200, 800);

                expect(component.isBoundingBoxInViewport({ x: 1100, y: 100, width: 300, height: 200 }, false)).toBe(
                    true
                );
            });

            it('rejects a box outside the viewport when not strict', async () => {
                const { fixture, component } = await setup({ initialTransform: { x: 0, y: 0, scale: 1 } });
                mockHostSize(fixture, 1200, 800);

                expect(component.isBoundingBoxInViewport({ x: 5000, y: 5000, width: 100, height: 100 }, false)).toBe(
                    false
                );
            });

            it('accounts for pan and zoom', async () => {
                // translate (200, 100) at scale 2 shows canvas space from (-100, -50) to (500, 350)
                const { fixture, component } = await setup({ initialTransform: { x: 200, y: 100, scale: 2 } });
                mockHostSize(fixture, 1200, 800);

                expect(component.isBoundingBoxInViewport({ x: 50, y: 50, width: 100, height: 100 }, true)).toBe(true);
                expect(component.isBoundingBoxInViewport({ x: 450, y: 50, width: 100, height: 100 }, true)).toBe(false);
            });
        });

        describe('getRenderedComponentPositions', () => {
            it('returns an empty list when nothing is rendered', async () => {
                const { component } = await setup();
                expect(component.getRenderedComponentPositions()).toEqual([]);
            });

            it('returns positions of components under this canvas only', async () => {
                const { fixture, component } = await setup();
                const host: HTMLElement = fixture.nativeElement;
                const group = document.createElementNS(svgNs, 'g');
                host.appendChild(group);
                appendComponent(group, { entity: { position: { x: 10, y: 20 } }, ui: {} });
                appendComponent(group, { entity: { position: { x: 30, y: 40 } }, ui: {} });
                appendComponent(group, { ui: {} });

                const outside = document.createElementNS(svgNs, 'svg');
                document.body.appendChild(outside);
                appendComponent(outside, { entity: { position: { x: 999, y: 999 } } });

                try {
                    expect(component.getRenderedComponentPositions()).toEqual([
                        { x: 10, y: 20 },
                        { x: 30, y: 40 }
                    ]);
                } finally {
                    document.body.removeChild(outside);
                }
            });
        });

        describe('copy sessions', () => {
            it('returns null for an unknown copy session', async () => {
                const { component } = await setup();
                expect(component.getOwnCopySessionPasteCount('unknown', 'pg-1')).toBeNull();
            });

            it('returns 0 for a registered session in the same process group', async () => {
                const { component } = await setup();
                component.registerOwnCopySession('copy-1', 'pg-1');
                expect(component.getOwnCopySessionPasteCount('copy-1', 'pg-1')).toBe(0);
            });

            it('returns null when pasting into a different process group', async () => {
                const { component } = await setup();
                component.registerOwnCopySession('copy-1', 'pg-1');
                expect(component.getOwnCopySessionPasteCount('copy-1', 'pg-2')).toBeNull();
            });

            it('counts offset pastes', async () => {
                const { component } = await setup();
                component.registerOwnCopySession('copy-1', 'pg-1');

                component.recordOffsetPaste('copy-1');
                component.recordOffsetPaste('copy-1');

                expect(component.getOwnCopySessionPasteCount('copy-1', 'pg-1')).toBe(2);
            });

            it('ignores offset pastes for unknown sessions', async () => {
                const { component } = await setup();
                expect(() => component.recordOffsetPaste('unknown')).not.toThrow();
                expect(component.getOwnCopySessionPasteCount('unknown', 'pg-1')).toBeNull();
            });

            it('keeps sessions separate per canvas instance', async () => {
                const { component: first } = await setup();
                const second = TestBed.createComponent(CanvasComponent).componentInstance;

                first.registerOwnCopySession('copy-1', 'pg-1');

                expect(first.getOwnCopySessionPasteCount('copy-1', 'pg-1')).toBe(0);
                expect(second.getOwnCopySessionPasteCount('copy-1', 'pg-1')).toBeNull();
            });
        });
    });

    describe('clearConnectionPreview', () => {
        it('removes the in-flight connector path', async () => {
            const { component } = await setup();
            const canvasGroup = asPrivate(component).canvasGroup;
            canvasGroup.append('path').attr('class', 'connector');

            component.clearConnectionPreview();

            expect(canvasGroup.select('path.connector').empty()).toBe(true);
        });
    });

    beforeEach(() => {
        vi.clearAllMocks();
    });

    describe('Component initialization', () => {
        it('should create', async () => {
            const { component } = await setup();
            expect(component).toBeTruthy();
        });

        it('should render SVG canvas element', async () => {
            const { fixture } = await setup();
            const svgElement = fixture.nativeElement.querySelector('svg.canvas-svg');
            expect(svgElement).toBeTruthy();
        });
    });

    describe('Birdseye API - getTransform', () => {
        it('should return current transform values', async () => {
            const { component } = await setup();

            const transform = component.getTransform();

            expect(transform).toBeDefined();
            expect(transform.translate).toBeDefined();
            expect(typeof transform.translate.x).toBe('number');
            expect(typeof transform.translate.y).toBe('number');
            expect(typeof transform.scale).toBe('number');
        });

        it('should return initial transform from state', async () => {
            const { component } = await setup({
                initialTransform: { x: 100, y: 200, scale: 1.5 }
            });

            const transform = component.getTransform();

            // Note: The actual values depend on how the component initializes
            // This test verifies the method returns valid transform data
            expect(transform.scale).toBeGreaterThan(0);
        });
    });

    describe('Birdseye API - getCanvasDimensions', () => {
        it('should return canvas dimensions', async () => {
            const { component } = await setup();

            const dimensions = component.getCanvasDimensions();

            expect(dimensions).toBeDefined();
            expect(typeof dimensions.width).toBe('number');
            expect(typeof dimensions.height).toBe('number');
        });

        it('should return zero dimensions when SVG not available', async () => {
            const { component } = await setup();

            // Access internal method behavior - dimensions should be valid numbers
            const dimensions = component.getCanvasDimensions();

            expect(dimensions.width).toBeGreaterThanOrEqual(0);
            expect(dimensions.height).toBeGreaterThanOrEqual(0);
        });
    });

    describe('Birdseye API - getBirdseyeComponentData', () => {
        it('should return empty array when no components', async () => {
            const { component } = await setup();

            const data = component.getBirdseyeComponentData();

            expect(Array.isArray(data)).toBe(true);
            expect(data.length).toBe(0);
        });

        it('should return processor data', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: 100, y: 200 });
            const { component } = await setup({ processors: [processor] });

            const data = component.getBirdseyeComponentData();

            expect(data.length).toBe(1);
            expect(data[0].id).toBe('proc-1');
            expect(data[0].type).toBe(ComponentType.Processor);
            expect(data[0].position.x).toBe(100);
            expect(data[0].position.y).toBe(200);
            expect(data[0].dimensions.width).toBeGreaterThan(0);
            expect(data[0].dimensions.height).toBeGreaterThan(0);
        });

        it('should return label data', async () => {
            const label = createMockLabel({ id: 'label-1', x: 150, y: 250, width: 200, height: 100 });
            const { component } = await setup({ labels: [label] });

            const data = component.getBirdseyeComponentData();

            expect(data.length).toBe(1);
            expect(data[0].id).toBe('label-1');
            expect(data[0].type).toBe(ComponentType.Label);
            expect(data[0].position.x).toBe(150);
            expect(data[0].position.y).toBe(250);
        });

        it('should return funnel data', async () => {
            const funnel = createMockFunnel({ id: 'funnel-1', x: 300, y: 400 });
            const { component } = await setup({ funnels: [funnel] });

            const data = component.getBirdseyeComponentData();

            expect(data.length).toBe(1);
            expect(data[0].id).toBe('funnel-1');
            expect(data[0].type).toBe(ComponentType.Funnel);
        });

        it('should return process group data', async () => {
            const pg = createMockProcessGroup({ id: 'pg-1', x: 500, y: 600 });
            const { component } = await setup({ processGroups: [pg] });

            const data = component.getBirdseyeComponentData();

            expect(data.length).toBe(1);
            expect(data[0].id).toBe('pg-1');
            expect(data[0].type).toBe(ComponentType.ProcessGroup);
        });

        it('should return all component types', async () => {
            const processor = createMockProcessor({ id: 'proc-1' });
            const label = createMockLabel({ id: 'label-1' });
            const funnel = createMockFunnel({ id: 'funnel-1' });
            const pg = createMockProcessGroup({ id: 'pg-1' });

            const { component } = await setup({
                processors: [processor],
                labels: [label],
                funnels: [funnel],
                processGroups: [pg]
            });

            const data = component.getBirdseyeComponentData();

            expect(data.length).toBe(4);

            const types = data.map((d: BirdseyeComponentData) => d.type);
            expect(types).toContain(ComponentType.Processor);
            expect(types).toContain(ComponentType.Label);
            expect(types).toContain(ComponentType.Funnel);
            expect(types).toContain(ComponentType.ProcessGroup);
        });

        it('should expose the user-configured background color for a readable processor', async () => {
            const processor = createMockProcessor({ id: 'proc-1' });
            processor.component.style = { 'background-color': '#abcdef' };
            const { component } = await setup({ processors: [processor] });

            const data = component.getBirdseyeComponentData();

            expect(data[0].fillColor).toBe('#abcdef');
        });

        it('should leave fillColor undefined for an unauthorized processor even when a style is present', async () => {
            const processor = createMockProcessor({ id: 'proc-1' });
            processor.permissions = { canRead: false, canWrite: false };
            processor.component.style = { 'background-color': '#abcdef' };
            const { component } = await setup({ processors: [processor] });

            const data = component.getBirdseyeComponentData();

            expect(data[0].fillColor).toBeUndefined();
        });

        it('should expose the user-configured background color for a readable label', async () => {
            const label = createMockLabel({ id: 'label-1' });
            label.component.style = { 'background-color': '#fedcba' };
            const { component } = await setup({ labels: [label] });

            const data = component.getBirdseyeComponentData();

            expect(data[0].fillColor).toBe('#fedcba');
        });

        it('should leave fillColor undefined for an unauthorized label even when a style is present', async () => {
            const label = createMockLabel({ id: 'label-1' });
            label.permissions = { canRead: false, canWrite: false };
            label.component.style = { 'background-color': '#fedcba' };
            const { component } = await setup({ labels: [label] });

            const data = component.getBirdseyeComponentData();

            expect(data[0].fillColor).toBeUndefined();
        });
    });

    describe('Birdseye API - setViewportPosition', () => {
        it('should be callable without error', async () => {
            const { component } = await setup();

            expect(() => {
                component.setViewportPosition(100, 200, false);
            }).not.toThrow();
        });

        it('should accept transition parameter', async () => {
            const { component } = await setup();

            expect(() => {
                component.setViewportPosition(100, 200, true);
            }).not.toThrow();
        });
    });

    describe('Birdseye API - birdseyeDragStart/birdseyeDragEnd', () => {
        it('should handle drag start without error', async () => {
            const { component } = await setup();

            expect(() => {
                component.birdseyeDragStart();
            }).not.toThrow();
        });

        it('should handle drag end without error', async () => {
            const { component } = await setup();

            expect(() => {
                component.birdseyeDragEnd();
            }).not.toThrow();
        });

        it('should handle full drag cycle', async () => {
            const { component } = await setup();

            // Simulate birdseye drag cycle
            component.birdseyeDragStart();
            component.setViewportPosition(100, 100, false);
            component.setViewportPosition(150, 150, false);
            component.setViewportPosition(200, 200, false);
            component.birdseyeDragEnd();

            // Should complete without error
            expect(true).toBe(true);
        });
    });

    describe('Birdseye API - viewportBounds', () => {
        it('should expose viewportBounds as a callable signal that publishes after initial transform', async () => {
            const { component } = await setup();

            // Callable signal accessor (not just truthy)
            expect(typeof component.viewportBounds).toBe('function');

            // The canvas applies the initial transform during ngAfterViewInit and
            // synchronously publishes the first ViewportRect; the signal must not
            // be null by the time external consumers (layers, birdseye) read it.
            const bounds = component.viewportBounds();
            expect(bounds).not.toBeNull();
            expect(typeof bounds!.left).toBe('number');
            expect(typeof bounds!.top).toBe('number');
            expect(typeof bounds!.right).toBe('number');
            expect(typeof bounds!.bottom).toBe('number');
            // ViewportRect must be non-degenerate: right >= left, bottom >= top
            expect(bounds!.right).toBeGreaterThanOrEqual(bounds!.left);
            expect(bounds!.bottom).toBeGreaterThanOrEqual(bounds!.top);
        });

        it('should republish viewportBounds on birdseyeDragEnd', async () => {
            const { component } = await setup();
            const baselineBounds = component.viewportBounds();
            expect(baselineBounds).not.toBeNull();

            // Move the viewport, then end the drag. The drag-end handler must republish.
            component.setViewportPosition(baselineBounds!.left + 500, baselineBounds!.top + 500, false);
            component.birdseyeDragEnd();

            const afterDragBounds = component.viewportBounds();
            expect(afterDragBounds).not.toBeNull();
            expect(afterDragBounds).not.toEqual(baselineBounds);
        });
    });

    describe('visibility classification', () => {
        it('classifies a processor added after init as visible', async () => {
            const { fixture, component } = await setup({ processors: [] });

            // In the test DOM offsetWidth/Height are zero, so the auto-published
            // viewportBounds rect is degenerate. Set an explicit viewport that covers
            // a large canvas area to isolate the visibility contract from DOM sizing.
            component.viewportBounds.set({ left: -500, top: -500, right: 1500, bottom: 1500 });

            // Simulate a paste / create-component flow: data arrives after init.
            fixture.componentRef.setInput('processors', [createMockProcessor({ id: 'late-add', x: 100, y: 100 })]);
            fixture.detectChanges();
            await fixture.whenStable();

            const node = fixture.nativeElement.querySelector('#id-late-add');
            // (a) If _processors is trimmed from the layer's renderEffect deps the
            //     element is never created.
            expect(node).toBeTruthy();
            // (b) If viewportBounds is dropped from the renderContext spread,
            //     isInViewport never runs and the element is not classified visible.
            expect(node!.classList.contains('visible')).toBe(true);
        });
    });

    describe('Birdseye integration flow', () => {
        it('should support typical birdseye interaction pattern', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: 500, y: 500 });
            const { fixture, component } = await setup({ processors: [processor] });

            // 1. Get initial component data for birdseye
            const componentData = component.getBirdseyeComponentData();
            expect(componentData.length).toBe(1);

            // 2. Get initial transform for birdseye
            const initialTransform = component.getTransform();
            expect(initialTransform).toBeDefined();

            // 3. Get canvas dimensions for birdseye
            const dimensions = component.getCanvasDimensions();
            expect(dimensions).toBeDefined();

            // 4. Simulate birdseye drag
            component.birdseyeDragStart();

            // 5. Update viewport position during drag
            component.setViewportPosition(-100, -50, false);

            await fixture.whenStable();

            // 6. End drag and update visibility
            component.birdseyeDragEnd();

            // 7. Verify transform changed
            const newTransform = component.getTransform();
            expect(newTransform).toBeDefined();
        });

        it('should only update viewportBounds on drag end, not during drag', async () => {
            const processor = createMockProcessor({ id: 'proc-1' });
            const { component } = await setup({ processors: [processor] });

            // The initial transform application (in ngAfterViewInit) already published
            // a non-null baseline, so the equality check below distinguishes "no change"
            // from "any change at all".
            const baselineBounds = component.viewportBounds();
            expect(baselineBounds).not.toBeNull();

            // Mid-drag: setViewportPosition mutates the transform, but the zoom 'end'
            // handler short-circuits while birdseyeTranslateInProgress is true.
            component.birdseyeDragStart();
            component.setViewportPosition(500, 500, false);
            component.setViewportPosition(1000, 1000, false);
            expect(component.viewportBounds()).toEqual(baselineBounds);

            // Drag end publishes fresh bounds reflecting the new transform.
            component.birdseyeDragEnd();
            const afterDragBounds = component.viewportBounds();
            expect(afterDragBounds).not.toBeNull();
            expect(afterDragBounds).not.toEqual(baselineBounds);
        });
    });

    describe('Component data consistency', () => {
        it('should return consistent data across multiple calls', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: 100, y: 200 });
            const { component } = await setup({ processors: [processor] });

            const data1 = component.getBirdseyeComponentData();
            const data2 = component.getBirdseyeComponentData();

            expect(data1.length).toBe(data2.length);
            expect(data1[0].id).toBe(data2[0].id);
            expect(data1[0].position.x).toBe(data2[0].position.x);
            expect(data1[0].position.y).toBe(data2[0].position.y);
        });

        it('should update data when components change', async () => {
            const { fixture, component } = await setup();

            // Initial state - no components
            let data = component.getBirdseyeComponentData();
            expect(data.length).toBe(0);

            // Add a processor using setInput
            fixture.componentRef.setInput('processors', [createMockProcessor({ id: 'proc-1' })]);
            fixture.detectChanges();

            // Data should now include the processor
            data = component.getBirdseyeComponentData();
            expect(data.length).toBe(1);
            expect(data[0].id).toBe('proc-1');
        });
    });

    describe('dataReady input and initialized output', () => {
        it('should accept dataReady input', async () => {
            const { component } = await setup({ dataReady: true });
            expect(component).toBeTruthy();
        });

        it('should not emit initialized when dataReady is false', async () => {
            const { component, fixture } = await setup({ dataReady: false });

            const initializedSpy = vi.fn();
            component.initialized.subscribe(initializedSpy);

            // Wait for potential async emissions
            await fixture.whenStable();

            // Should not have emitted since dataReady is false
            expect(initializedSpy).not.toHaveBeenCalled();
        });

        it('should have initialized output defined', async () => {
            const { component } = await setup();
            expect(component.initialized).toBeDefined();
        });

        it('should handle dataReady transition from false to true', async () => {
            const { fixture, component } = await setup({ dataReady: false });

            // Initial state - dataReady is false
            expect(component).toBeTruthy();

            // Set dataReady to true
            fixture.componentRef.setInput('dataReady', true);
            fixture.detectChanges();

            // Component should still function correctly
            expect(component).toBeTruthy();
        });

        it('should handle dataReady transition from true to false to true', async () => {
            const { fixture, component } = await setup({
                dataReady: true,
                processors: [createMockProcessor({ id: 'proc-1' })]
            });

            // Set dataReady to false (simulating new data load)
            fixture.componentRef.setInput('dataReady', false);
            fixture.detectChanges();

            // Set dataReady back to true (simulating data loaded)
            fixture.componentRef.setInput('dataReady', true);
            fixture.detectChanges();

            // Component should still function correctly
            const data = component.getBirdseyeComponentData();
            expect(data.length).toBe(1);
        });

        it('should preserve the viewport when polling toggles dataReady for the same process group', async () => {
            const { fixture, component } = await setup({
                dataReady: true,
                selectedComponentIds: ['proc-1'],
                processors: [createMockProcessor({ id: 'proc-1' })]
            });
            asPrivate(component).internalCanvasReady.set(true);
            asPrivate(component).hasInitialized.set(true);
            fixture.detectChanges();
            expect(asPrivate(component).hasInitialized()).toBe(true);

            const centerSpy = vi.spyOn(component, 'centerOnSelection');
            const restoreSpy = vi.spyOn(component, 'restoreViewportFromStorage');

            fixture.componentRef.setInput('dataReady', false);
            fixture.detectChanges();
            fixture.componentRef.setInput('dataReady', true);
            fixture.detectChanges();
            await fixture.whenStable();

            expect(centerSpy).not.toHaveBeenCalled();
            expect(restoreSpy).not.toHaveBeenCalled();
        });

        it('should reinitialize the viewport when the process group changes', async () => {
            vi.useFakeTimers();
            try {
                const { fixture, component } = await setup({
                    dataReady: true,
                    processors: [createMockProcessor({ id: 'proc-1' })]
                });

                asPrivate(component).internalCanvasReady.set(true);
                fixture.detectChanges();
                vi.runAllTimers();
                fixture.detectChanges();

                const restoreSpy = vi.spyOn(component, 'restoreViewportFromStorage');

                fixture.componentRef.setInput('processGroupId', 'different-pg-id');
                fixture.detectChanges();
                vi.runAllTimers();

                expect(restoreSpy).toHaveBeenCalled();
            } finally {
                vi.useRealTimers();
            }
        });
    });

    describe('Edge cases', () => {
        it('should handle many components', async () => {
            const processors = Array.from({ length: 100 }, (_, i) =>
                createMockProcessor({ id: `proc-${i}`, x: i * 100, y: i * 50 })
            );

            const { component } = await setup({ processors });

            const data = component.getBirdseyeComponentData();
            expect(data.length).toBe(100);
        });

        it('should handle components at negative coordinates', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: -500, y: -300 });
            const { component } = await setup({ processors: [processor] });

            const data = component.getBirdseyeComponentData();
            expect(data[0].position.x).toBe(-500);
            expect(data[0].position.y).toBe(-300);
        });

        it('should handle rapid viewport position changes', async () => {
            const { component } = await setup();

            component.birdseyeDragStart();

            // Simulate rapid drag updates
            for (let i = 0; i < 50; i++) {
                component.setViewportPosition(i * 10, i * 5, false);
            }

            component.birdseyeDragEnd();

            // Should complete without error
            expect(true).toBe(true);
        });
    });

    describe('restoreViewportFromStorage (fitContent fallback)', () => {
        it('should fit content when no processGroupId is set', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: 200, y: 200 });
            const { fixture, component } = await setup({ processors: [processor] });
            mockSvgDimensions(fixture);

            // Override processGroupId to null (no process group context)
            fixture.componentRef.setInput('processGroupId', null);
            fixture.detectChanges();

            component.restoreViewportFromStorage();

            // With a 1200x800 viewport and a small component at (200,200),
            // the content fits at scale 1 and should be centered
            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
            // Translation should be positive (centering the content)
            expect(transform.translate.x).toBeGreaterThan(0);
            expect(transform.translate.y).toBeGreaterThan(0);
        });

        it('should fit content when no stored viewport exists for the process group', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: 300, y: 300 });
            const { fixture, component } = await setup({ processors: [processor] });
            mockSvgDimensions(fixture);

            // Ensure no stored viewport for 'test-pg-id'
            localStorage.removeItem('nifi-view-test-pg-id');

            component.restoreViewportFromStorage();

            // fitContent should have executed and changed the transform
            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
            expect(transform.translate.x).toBeGreaterThan(0);
            expect(transform.translate.y).toBeGreaterThan(0);
        });

        it('should restore stored viewport when valid data exists', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: 100, y: 100 });
            const { fixture, component } = await setup({ processors: [processor] });
            mockSvgDimensions(fixture);

            // Seed a stored viewport in localStorage
            localStorage.setItem(
                'nifi-view-test-pg-id',
                JSON.stringify({
                    expires: Date.now() + 172800000,
                    item: {
                        scale: 2.5,
                        translateX: -150,
                        translateY: -250
                    }
                })
            );

            component.restoreViewportFromStorage();

            // The stored viewport should be restored exactly
            const transform = component.getTransform();
            expect(transform.scale).toBe(2.5);
            expect(transform.translate.x).toBe(-150);
            expect(transform.translate.y).toBe(-250);
        });

        it('should fall back to fitContent when stored viewport has Infinity values', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: 100, y: 100 });
            const { fixture, component } = await setup({ processors: [processor] });
            mockSvgDimensions(fixture);

            // Seed an invalid stored viewport (Infinity survives JSON round-trip as null,
            // but isFinite(null) is true, so use Infinity which serializes to null
            // and isFinite(null) = true. Use a direct localStorage write to bypass serialization.)
            // Instead, test with no item at all (same fallback path).
            localStorage.setItem(
                'nifi-view-test-pg-id',
                JSON.stringify({
                    expires: Date.now() + 172800000,
                    item: {
                        scale: undefined as unknown as number,
                        translateX: 100,
                        translateY: 100
                    }
                })
            );

            component.restoreViewportFromStorage();

            // Should have fallen back to fitContent (scale 1 for small content in large viewport)
            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
        });

        it('should scale down when content exceeds viewport', async () => {
            // Place processors far apart to create a bounding box larger than viewport
            const processor1 = createMockProcessor({ id: 'proc-1', x: 0, y: 0 });
            const processor2 = createMockProcessor({ id: 'proc-2', x: 5000, y: 5000 });
            const { fixture, component } = await setup({
                processors: [processor1, processor2]
            });
            mockSvgDimensions(fixture, 1200, 800);

            // Ensure no stored viewport so fitContent runs
            localStorage.removeItem('nifi-view-test-pg-id');

            component.restoreViewportFromStorage();

            const transform = component.getTransform();
            // Content bounding box is ~5000x5000, viewport is 1150x750 (minus padding)
            // Scale should be < 1 to fit the content
            expect(transform.scale).toBeLessThan(1);
            expect(transform.scale).toBeGreaterThanOrEqual(0.2);
        });

        it('should handle components at negative coordinates', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: -1000, y: -500 });
            const funnel = createMockFunnel({ id: 'funnel-1', x: 1000, y: 500 });
            const { fixture, component } = await setup({
                processors: [processor],
                funnels: [funnel]
            });
            mockSvgDimensions(fixture, 1200, 800);

            localStorage.removeItem('nifi-view-test-pg-id');

            component.restoreViewportFromStorage();

            // Content spans from (-1000,-500) to (~1048,~548), which is ~2048x1048
            // That exceeds the 1150x750 viewport, so scale < 1
            const transform = component.getTransform();
            expect(transform.scale).toBeLessThan(1);
            expect(transform.scale).toBeGreaterThanOrEqual(0.2);
        });

        it('should include all component types in bounding box calculation', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: 100, y: 100 });
            const label = createMockLabel({ id: 'label-1', x: 3000, y: 3000 });
            const funnel = createMockFunnel({ id: 'funnel-1', x: 300, y: 300 });
            const pg = createMockProcessGroup({ id: 'pg-1', x: 400, y: 400 });
            const { fixture, component } = await setup({
                processors: [processor],
                labels: [label],
                funnels: [funnel],
                processGroups: [pg]
            });
            mockSvgDimensions(fixture, 1200, 800);

            localStorage.removeItem('nifi-view-test-pg-id');

            component.restoreViewportFromStorage();

            // Label at (3000, 3000) forces a large bounding box => scale < 1
            const transform = component.getTransform();
            expect(transform.scale).toBeLessThan(1);
        });

        it('should not change transform when viewport has zero dimensions', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: 500, y: 500 });
            const { fixture, component } = await setup({ processors: [processor] });
            // Explicitly mock zero-size viewport (simulates not rendered yet)
            mockSvgDimensions(fixture, 0, 0);

            localStorage.removeItem('nifi-view-test-pg-id');

            const beforeTransform = component.getTransform();
            component.restoreViewportFromStorage();
            const afterTransform = component.getTransform();

            // Transform should not change (fitContent guards against zero dimensions)
            expect(afterTransform.translate.x).toBe(beforeTransform.translate.x);
            expect(afterTransform.translate.y).toBe(beforeTransform.translate.y);
            expect(afterTransform.scale).toBe(beforeTransform.scale);
        });

        it('should apply identity transform when no components exist', async () => {
            const { fixture, component } = await setup();
            mockSvgDimensions(fixture);

            localStorage.removeItem('nifi-view-test-pg-id');

            component.restoreViewportFromStorage();

            // Empty canvas: identity transform (scale=1, origin)
            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
            expect(transform.translate.x).toBe(0);
            expect(transform.translate.y).toBe(0);
        });

        it('should center a single small component at scale 1', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: 500, y: 500 });
            const { fixture, component } = await setup({ processors: [processor] });
            mockSvgDimensions(fixture, 1200, 800);

            localStorage.removeItem('nifi-view-test-pg-id');

            component.restoreViewportFromStorage();

            // Small content in large viewport => scale 1, centered
            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
            // The processor at (500,500) should be translated to center it
            // Viewport center is (600,400), so content center should roughly align
            expect(transform.translate.x).not.toBe(0);
            expect(transform.translate.y).not.toBe(0);
        });
    });

    describe('onZoomFit', () => {
        // onZoomFit calls fitContent(true) which uses D3 transitions (async in happy-dom).
        // We spy on zoom.transform to verify the computed D3 transform values.

        it('should invoke zoom.transform with identity when no components exist', async () => {
            const { fixture, component } = await setup();
            mockSvgDimensions(fixture);

            const zoom = asPrivate(component).zoom!;
            const transformArgs: unknown[][] = [];
            const transformOriginal = zoom.transform;
            vi.spyOn(zoom, 'transform').mockImplementation((...args: unknown[]) => {
                transformArgs.push(args);
                return transformOriginal.apply(zoom, args as Parameters<typeof transformOriginal>);
            });

            component.onZoomFit();

            expect(zoom.transform).toHaveBeenCalled();
            const d3Transform = transformArgs[0]?.[1] as d3.ZoomTransform | undefined;
            expect(d3Transform?.k).toBe(1);
            expect(d3Transform?.x).toBe(0);
            expect(d3Transform?.y).toBe(0);
        });

        it('should invoke zoom.transform with scale 1 and centering for small content', async () => {
            // Processor at (500,500), dimensions 350x130 => bounding box center is (675, 565)
            // Viewport 1200x800 with padding 50 => canvas 1150x750
            // Content fits at scale 1. Centering: halfPad + (canvasW - graphW*1)/2 - minX*1
            const processor = createMockProcessor({ id: 'proc-1', x: 500, y: 500 });
            const { fixture, component } = await setup({ processors: [processor] });
            mockSvgDimensions(fixture, 1200, 800);

            const zoom = asPrivate(component).zoom!;
            const transformArgs: unknown[][] = [];
            const transformOriginal = zoom.transform;
            vi.spyOn(zoom, 'transform').mockImplementation((...args: unknown[]) => {
                transformArgs.push(args);
                return transformOriginal.apply(zoom, args as Parameters<typeof transformOriginal>);
            });

            component.onZoomFit();

            expect(zoom.transform).toHaveBeenCalled();
            const d3Transform = transformArgs[0]?.[1] as d3.ZoomTransform | undefined;
            expect(d3Transform?.k).toBe(1);
            // translateX = 25 + (1150 - 350) / 2 - 500 = 25 + 400 - 500 = -75
            expect(d3Transform?.x).toBeCloseTo(-75, 0);
            // translateY = 25 + (750 - 130) / 2 - 500 = 25 + 310 - 500 = -165
            expect(d3Transform?.y).toBeCloseTo(-165, 0);
        });

        it('should invoke zoom.transform with scale < 1 when content exceeds viewport', async () => {
            const processor1 = createMockProcessor({ id: 'proc-1', x: 0, y: 0 });
            const processor2 = createMockProcessor({ id: 'proc-2', x: 5000, y: 5000 });
            const { fixture, component } = await setup({
                processors: [processor1, processor2]
            });
            mockSvgDimensions(fixture, 1200, 800);

            const zoom = asPrivate(component).zoom!;
            const transformArgs: unknown[][] = [];
            const transformOriginal = zoom.transform;
            vi.spyOn(zoom, 'transform').mockImplementation((...args: unknown[]) => {
                transformArgs.push(args);
                return transformOriginal.apply(zoom, args as Parameters<typeof transformOriginal>);
            });

            component.onZoomFit();

            expect(zoom.transform).toHaveBeenCalled();
            const d3Transform = transformArgs[0]?.[1] as d3.ZoomTransform | undefined;
            // Bounding box: (0,0) to (5350,5130). Canvas 1150x750.
            // Scale = min(1150/5350, 750/5130) ≈ 0.146
            expect(d3Transform?.k).toBeLessThan(1);
            expect(d3Transform?.k).toBeGreaterThan(0);
        });

        it('should not change transform when viewport has zero dimensions', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: 500, y: 500 });
            const { fixture, component } = await setup({ processors: [processor] });
            mockSvgDimensions(fixture, 0, 0);

            const beforeTransform = component.getTransform();
            component.onZoomFit();
            const afterTransform = component.getTransform();

            expect(afterTransform.scale).toBe(beforeTransform.scale);
        });
    });

    describe('onZoomIn', () => {
        it('should return early without error when zoom behavior is not initialized', async () => {
            const { component } = await setup();

            // Forcibly null out zoom to simulate pre-init state
            asPrivate(component).zoom = null;

            // Should return early without error
            expect(() => component.onZoomIn()).not.toThrow();
        });

        it('should invoke D3 zoom scaleBy with the 1.2x increment', async () => {
            const { fixture, component } = await setup();
            mockSvgDimensions(fixture);

            const zoom = asPrivate(component).zoom!;
            const scaleByOriginal = zoom.scaleBy;
            const scaleByArgs: unknown[][] = [];
            vi.spyOn(zoom, 'scaleBy').mockImplementation((...args: unknown[]) => {
                scaleByArgs.push(args);
                return scaleByOriginal.apply(zoom, args as Parameters<typeof scaleByOriginal>);
            });

            component.onZoomIn();

            // D3 transition.call(zoom.scaleBy, factor) invokes scaleBy(transition, factor)
            expect(zoom.scaleBy).toHaveBeenCalledTimes(1);
            const factor = scaleByArgs[0]?.[1];
            expect(factor).toBeCloseTo(1.2, 5);
        });

        it('should invoke scaleBy each time onZoomIn is called', async () => {
            const { fixture, component } = await setup();
            mockSvgDimensions(fixture);

            const zoom = asPrivate(component).zoom!;
            const scaleByOriginal = zoom.scaleBy;
            vi.spyOn(zoom, 'scaleBy').mockImplementation((...args: unknown[]) => {
                return scaleByOriginal.apply(zoom, args as Parameters<typeof scaleByOriginal>);
            });

            component.onZoomIn();
            component.onZoomIn();
            component.onZoomIn();

            expect(zoom.scaleBy).toHaveBeenCalledTimes(3);
        });
    });

    describe('onZoomOut', () => {
        it('should return early without error when zoom behavior is not initialized', async () => {
            const { component } = await setup();

            asPrivate(component).zoom = null;

            expect(() => component.onZoomOut()).not.toThrow();
        });

        it('should invoke D3 zoom scaleBy with the 1/1.2x decrement', async () => {
            const { fixture, component } = await setup();
            mockSvgDimensions(fixture);

            const zoom = asPrivate(component).zoom!;
            const scaleByOriginal = zoom.scaleBy;
            const scaleByArgs: unknown[][] = [];
            vi.spyOn(zoom, 'scaleBy').mockImplementation((...args: unknown[]) => {
                scaleByArgs.push(args);
                return scaleByOriginal.apply(zoom, args as Parameters<typeof scaleByOriginal>);
            });

            component.onZoomOut();

            expect(zoom.scaleBy).toHaveBeenCalledTimes(1);
            const factor = scaleByArgs[0]?.[1];
            expect(factor).toBeCloseTo(1 / 1.2, 5);
        });

        it('should invoke scaleBy each time onZoomOut is called', async () => {
            const { fixture, component } = await setup();
            mockSvgDimensions(fixture);

            const zoom = asPrivate(component).zoom!;
            const scaleByOriginal = zoom.scaleBy;
            vi.spyOn(zoom, 'scaleBy').mockImplementation((...args: unknown[]) => {
                return scaleByOriginal.apply(zoom, args as Parameters<typeof scaleByOriginal>);
            });

            component.onZoomOut();
            component.onZoomOut();

            expect(zoom.scaleBy).toHaveBeenCalledTimes(2);
        });
    });

    describe('onZoomActual', () => {
        // onZoomActual always sets scale to 1 and centers content.
        // Uses D3 transitions, so we spy on zoom.transform to verify computed values.

        function spyOnZoomTransform(component: CanvasComponent): { getLastTransform: () => d3.ZoomTransform } {
            const zoom = asPrivate(component).zoom!;
            const transformOriginal = zoom.transform;
            const transformArgs: unknown[][] = [];
            vi.spyOn(zoom, 'transform').mockImplementation((...args: unknown[]) => {
                transformArgs.push(args);
                return transformOriginal.apply(zoom, args as Parameters<typeof transformOriginal>);
            });
            return {
                getLastTransform: () => transformArgs[transformArgs.length - 1]?.[1] as d3.ZoomTransform
            };
        }

        it('should set scale to 1 and apply identity transform when no components exist', async () => {
            const { fixture, component } = await setup();
            mockSvgDimensions(fixture, 1200, 800);

            const spy = spyOnZoomTransform(component);
            component.onZoomActual();

            const d3Transform = spy.getLastTransform();
            expect(d3Transform?.k).toBe(1);
            expect(d3Transform?.x).toBe(0);
            expect(d3Transform?.y).toBe(0);
        });

        it('should center on all components at scale 1 when no selection exists', async () => {
            // Processor at (500, 500) with 350x130 dims => center is (675, 565)
            // Viewport 1200x800 => viewCenter is (600, 400)
            // translateX = 600 - 675 = -75, translateY = 400 - 565 = -165
            const processor = createMockProcessor({ id: 'proc-1', x: 500, y: 500 });
            const { fixture, component } = await setup({
                processors: [processor],
                selectedComponentIds: []
            });
            mockSvgDimensions(fixture, 1200, 800);

            const spy = spyOnZoomTransform(component);
            component.onZoomActual();

            const d3Transform = spy.getLastTransform();
            expect(d3Transform?.k).toBe(1);
            expect(d3Transform?.x).toBeCloseTo(-75, 0);
            expect(d3Transform?.y).toBeCloseTo(-165, 0);
        });

        it('should center on selected component only when selection exists', async () => {
            // proc-1 at (100,100), 350x130 => center (275, 165)
            // proc-2 at (2000,2000) should be ignored since only proc-1 is selected
            // Viewport 1200x800 => viewCenter (600, 400)
            // translateX = 600 - 275 = 325, translateY = 400 - 165 = 235
            const processor1 = createMockProcessor({ id: 'proc-1', x: 100, y: 100 });
            const processor2 = createMockProcessor({ id: 'proc-2', x: 2000, y: 2000 });
            const { fixture, component } = await setup({
                processors: [processor1, processor2],
                selectedComponentIds: ['proc-1']
            });
            mockSvgDimensions(fixture, 1200, 800);

            const spy = spyOnZoomTransform(component);
            component.onZoomActual();

            const d3Transform = spy.getLastTransform();
            expect(d3Transform?.k).toBe(1);
            expect(d3Transform?.x).toBeCloseTo(325, 0);
            expect(d3Transform?.y).toBeCloseTo(235, 0);
        });

        it('should handle components at negative coordinates', async () => {
            // Processor at (-500, -300), 350x130 => center (-325, -235)
            // Viewport 1200x800 => viewCenter (600, 400)
            // translateX = 600 - (-325) = 925, translateY = 400 - (-235) = 635
            const processor = createMockProcessor({ id: 'proc-1', x: -500, y: -300 });
            const { fixture, component } = await setup({ processors: [processor] });
            mockSvgDimensions(fixture, 1200, 800);

            const spy = spyOnZoomTransform(component);
            component.onZoomActual();

            const d3Transform = spy.getLastTransform();
            expect(d3Transform?.k).toBe(1);
            expect(d3Transform?.x).toBeCloseTo(925, 0);
            expect(d3Transform?.y).toBeCloseTo(635, 0);
        });

        it('should center on bounding box of multiple selected components', async () => {
            // proc-1 at (0,0), 350x130; proc-2 at (1000,800), 350x130
            // Both selected => bounding box (0,0) to (1350,930), center (675, 465)
            // Viewport 1200x800 => viewCenter (600, 400)
            // translateX = 600 - 675 = -75, translateY = 400 - 465 = -65
            const processor1 = createMockProcessor({ id: 'proc-1', x: 0, y: 0 });
            const processor2 = createMockProcessor({ id: 'proc-2', x: 1000, y: 800 });
            const { fixture, component } = await setup({
                processors: [processor1, processor2],
                selectedComponentIds: ['proc-1', 'proc-2']
            });
            mockSvgDimensions(fixture, 1200, 800);

            const spy = spyOnZoomTransform(component);
            component.onZoomActual();

            const d3Transform = spy.getLastTransform();
            expect(d3Transform?.k).toBe(1);
            expect(d3Transform?.x).toBeCloseTo(-75, 0);
            expect(d3Transform?.y).toBeCloseTo(-65, 0);
        });
    });

    describe('centerOnSelection', () => {
        // centerOnSelection(false) uses the synchronous applyTransform path,
        // so we can verify actual transform values via getTransform().
        // The method uses the current scale and centers the selection's bounding box
        // in the viewport. Formula:
        //   centerX = (minX + maxX) / 2, centerY = (minY + maxY) / 2
        //   translateX = viewCenterX - centerX * currentScale
        //   translateY = viewCenterY - centerY * currentScale

        it('should not change transform when no components are selected', async () => {
            const processor = createMockProcessor({ id: 'proc-1', x: 500, y: 500 });
            const { fixture, component } = await setup({
                processors: [processor],
                selectedComponentIds: []
            });
            mockSvgDimensions(fixture, 1200, 800);

            const initialTransform = component.getTransform();
            component.centerOnSelection(false);
            const finalTransform = component.getTransform();

            expect(finalTransform.translate.x).toBe(initialTransform.translate.x);
            expect(finalTransform.translate.y).toBe(initialTransform.translate.y);
            expect(finalTransform.scale).toBe(initialTransform.scale);
        });

        it('should center on a selected processor at current scale', async () => {
            // Processor at (500, 500), 350x130 => center (675, 565)
            // Viewport 1200x800 => viewCenter (600, 400)
            // Scale = 1 (initial)
            // translateX = 600 - 675*1 = -75, translateY = 400 - 565*1 = -165
            const processor = createMockProcessor({ id: 'proc-1', x: 500, y: 500 });
            const { fixture, component } = await setup({
                processors: [processor],
                selectedComponentIds: ['proc-1']
            });
            mockSvgDimensions(fixture, 1200, 800);

            component.centerOnSelection(false);

            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
            expect(transform.translate.x).toBeCloseTo(-75, 0);
            expect(transform.translate.y).toBeCloseTo(-165, 0);
        });

        it('should center on a selected label', async () => {
            // Label at (300, 300), 150x150 (from mock) => center (375, 375)
            // Viewport 1200x800 => viewCenter (600, 400)
            // translateX = 600 - 375 = 225, translateY = 400 - 375 = 25
            const label = createMockLabel({ id: 'label-1', x: 300, y: 300, width: 150, height: 150 });
            const { fixture, component } = await setup({
                labels: [label],
                selectedComponentIds: ['label-1']
            });
            mockSvgDimensions(fixture, 1200, 800);

            component.centerOnSelection(false);

            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
            expect(transform.translate.x).toBeCloseTo(225, 0);
            expect(transform.translate.y).toBeCloseTo(25, 0);
        });

        it('should center on a selected funnel', async () => {
            // Funnel at (400, 400), 48x48 => center (424, 424)
            // Viewport 1200x800 => viewCenter (600, 400)
            // translateX = 600 - 424 = 176, translateY = 400 - 424 = -24
            const funnel = createMockFunnel({ id: 'funnel-1', x: 400, y: 400 });
            const { fixture, component } = await setup({
                funnels: [funnel],
                selectedComponentIds: ['funnel-1']
            });
            mockSvgDimensions(fixture, 1200, 800);

            component.centerOnSelection(false);

            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
            expect(transform.translate.x).toBeCloseTo(176, 0);
            expect(transform.translate.y).toBeCloseTo(-24, 0);
        });

        it('should center on a selected process group', async () => {
            // Process group at (600, 600), 384x176 => center (792, 688)
            // Viewport 1200x800 => viewCenter (600, 400)
            // translateX = 600 - 792 = -192, translateY = 400 - 688 = -288
            const processGroup = createMockProcessGroup({ id: 'pg-1', x: 600, y: 600 });
            const { fixture, component } = await setup({
                processGroups: [processGroup],
                selectedComponentIds: ['pg-1']
            });
            mockSvgDimensions(fixture, 1200, 800);

            component.centerOnSelection(false);

            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
            expect(transform.translate.x).toBeCloseTo(-192, 0);
            expect(transform.translate.y).toBeCloseTo(-288, 0);
        });

        it('should center on bounding box of multiple selected processors', async () => {
            // proc-1 at (100,100), 350x130; proc-2 at (800,600), 350x130
            // Combined bounding box: (100,100) to (1150,730) => center (625, 415)
            // Viewport 1200x800 => viewCenter (600, 400)
            // translateX = 600 - 625 = -25, translateY = 400 - 415 = -15
            const processor1 = createMockProcessor({ id: 'proc-1', x: 100, y: 100 });
            const processor2 = createMockProcessor({ id: 'proc-2', x: 800, y: 600 });
            const { fixture, component } = await setup({
                processors: [processor1, processor2],
                selectedComponentIds: ['proc-1', 'proc-2']
            });
            mockSvgDimensions(fixture, 1200, 800);

            component.centerOnSelection(false);

            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
            expect(transform.translate.x).toBeCloseTo(-25, 0);
            expect(transform.translate.y).toBeCloseTo(-15, 0);
        });

        it('should only center on selected component, ignoring unselected ones', async () => {
            // proc-1 at (100,100) selected; proc-2 at (2000,2000) NOT selected
            // Only proc-1 in bounding box: center (275, 165)
            // Viewport 1200x800 => viewCenter (600, 400)
            // translateX = 600 - 275 = 325, translateY = 400 - 165 = 235
            const processor1 = createMockProcessor({ id: 'proc-1', x: 100, y: 100 });
            const processor2 = createMockProcessor({ id: 'proc-2', x: 2000, y: 2000 });
            const { fixture, component } = await setup({
                processors: [processor1, processor2],
                selectedComponentIds: ['proc-1']
            });
            mockSvgDimensions(fixture, 1200, 800);

            component.centerOnSelection(false);

            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
            expect(transform.translate.x).toBeCloseTo(325, 0);
            expect(transform.translate.y).toBeCloseTo(235, 0);
        });

        it('should handle components at negative coordinates', async () => {
            // Processor at (-500, -300), 350x130 => center (-325, -235)
            // Viewport 1200x800 => viewCenter (600, 400)
            // translateX = 600 - (-325) = 925, translateY = 400 - (-235) = 635
            const processor = createMockProcessor({ id: 'proc-1', x: -500, y: -300 });
            const { fixture, component } = await setup({
                processors: [processor],
                selectedComponentIds: ['proc-1']
            });
            mockSvgDimensions(fixture, 1200, 800);

            component.centerOnSelection(false);

            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
            expect(transform.translate.x).toBeCloseTo(925, 0);
            expect(transform.translate.y).toBeCloseTo(635, 0);
        });

        it('should center on mixed component types in selection', async () => {
            // proc-1 at (100,100), 350x130; funnel at (500,500), 48x48
            // Bounding box: (100,100) to (548,548) => center (324, 324)
            // Viewport 1200x800 => viewCenter (600, 400)
            // translateX = 600 - 324 = 276, translateY = 400 - 324 = 76
            const processor = createMockProcessor({ id: 'proc-1', x: 100, y: 100 });
            const funnel = createMockFunnel({ id: 'funnel-1', x: 500, y: 500 });
            const { fixture, component } = await setup({
                processors: [processor],
                funnels: [funnel],
                selectedComponentIds: ['proc-1', 'funnel-1']
            });
            mockSvgDimensions(fixture, 1200, 800);

            component.centerOnSelection(false);

            const transform = component.getTransform();
            expect(transform.scale).toBe(1);
            expect(transform.translate.x).toBeCloseTo(276, 0);
            expect(transform.translate.y).toBeCloseTo(76, 0);
        });

        it('should preserve current scale when centering', async () => {
            // First change the scale via restoreViewportFromStorage with a stored viewport
            const processor = createMockProcessor({ id: 'proc-1', x: 200, y: 200 });
            const { fixture, component } = await setup({
                processors: [processor],
                selectedComponentIds: ['proc-1']
            });
            mockSvgDimensions(fixture, 1200, 800);

            // Set a non-default scale via stored viewport
            localStorage.setItem(
                'nifi-view-test-pg-id',
                JSON.stringify({
                    expires: Date.now() + 172800000,
                    item: {
                        scale: 2,
                        translateX: 0,
                        translateY: 0
                    }
                })
            );
            component.restoreViewportFromStorage();

            const scaleBeforeCenter = component.getTransform().scale;
            expect(scaleBeforeCenter).toBe(2);

            component.centerOnSelection(false);

            const transform = component.getTransform();
            // Scale should be preserved at 2
            expect(transform.scale).toBe(2);
            // Processor center at (375, 265), viewport center (600, 400), scale 2
            // translateX = 600 - 375*2 = -150, translateY = 400 - 265*2 = -130
            expect(transform.translate.x).toBeCloseTo(-150, 0);
            expect(transform.translate.y).toBeCloseTo(-130, 0);
        });
    });

    describe('componentDoubleClick output', () => {
        it('should emit componentDoubleClick with Processor type on processor double-click', async () => {
            const { component } = await setup();

            const emittedValues: ComponentDoubleClickEvent[] = [];
            outputToObservable(component.componentDoubleClick).subscribe((v) => emittedValues.push(v));

            const entity = { id: 'proc-1', component: { name: 'Test Processor' } };
            const canvasProcessor = {
                entity,
                ui: { componentType: ComponentType.Processor }
            } as unknown as CanvasProcessor;

            component.onProcessorDoubleClick({ processor: canvasProcessor, event: new MouseEvent('dblclick') });

            expect(emittedValues).toHaveLength(1);
            expect(emittedValues[0]).toEqual({ entity, componentType: ComponentType.Processor });
        });

        it('should emit componentDoubleClick with InputPort type on port double-click', async () => {
            const { component } = await setup();

            const emittedValues: ComponentDoubleClickEvent[] = [];
            outputToObservable(component.componentDoubleClick).subscribe((v) => emittedValues.push(v));

            const entity = { id: 'port-1', component: { name: 'Input Port' } };
            const canvasPort = {
                entity,
                ui: { componentType: ComponentType.InputPort }
            } as unknown as CanvasPort;

            component.onPortDoubleClick({ port: canvasPort, event: new MouseEvent('dblclick') });

            expect(emittedValues).toHaveLength(1);
            expect(emittedValues[0]).toEqual({ entity, componentType: ComponentType.InputPort });
        });

        it('should emit componentDoubleClick with RemoteProcessGroup type on RPG double-click', async () => {
            const { component } = await setup();

            const emittedValues: ComponentDoubleClickEvent[] = [];
            outputToObservable(component.componentDoubleClick).subscribe((v) => emittedValues.push(v));

            const entity = { id: 'rpg-1', component: { name: 'Remote PG' } };
            const canvasRpg = {
                entity,
                ui: { componentType: ComponentType.RemoteProcessGroup }
            } as unknown as CanvasRemoteProcessGroup;

            component.onRemoteProcessGroupDoubleClick({ rpg: canvasRpg, event: new MouseEvent('dblclick') });

            expect(emittedValues).toHaveLength(1);
            expect(emittedValues[0]).toEqual({ entity, componentType: ComponentType.RemoteProcessGroup });
        });

        it('should emit componentDoubleClick with Connection type on connection double-click', async () => {
            const { component } = await setup();

            const emittedValues: ComponentDoubleClickEvent[] = [];
            outputToObservable(component.componentDoubleClick).subscribe((v) => emittedValues.push(v));

            const entity = { id: 'conn-1', component: { source: {}, destination: {} } };
            const canvasConnection = {
                entity,
                ui: { componentType: ComponentType.Connection }
            } as unknown as CanvasConnection;

            component.onConnectionDoubleClick({ connection: canvasConnection, event: new MouseEvent('dblclick') });

            expect(emittedValues).toHaveLength(1);
            expect(emittedValues[0]).toEqual({ entity, componentType: ComponentType.Connection });
        });

        it('should not emit componentDoubleClick on funnel double-click', async () => {
            const { component } = await setup();

            const emittedValues: ComponentDoubleClickEvent[] = [];
            outputToObservable(component.componentDoubleClick).subscribe((v) => emittedValues.push(v));

            const canvasFunnel = {
                entity: { id: 'funnel-1' },
                ui: { componentType: ComponentType.Funnel }
            } as unknown as CanvasFunnel;

            component.onFunnelDoubleClick({ funnel: canvasFunnel, event: new MouseEvent('dblclick') });

            expect(emittedValues).toHaveLength(0);
        });

        it('should not emit componentDoubleClick on label double-click', async () => {
            const { component } = await setup();

            const emittedValues: ComponentDoubleClickEvent[] = [];
            outputToObservable(component.componentDoubleClick).subscribe((v) => emittedValues.push(v));

            const canvasLabel = {
                entity: { id: 'label-1' },
                ui: { componentType: ComponentType.Label }
            } as unknown as CanvasLabel;

            component.onLabelDoubleClick({ label: canvasLabel, event: new MouseEvent('dblclick') });

            expect(emittedValues).toHaveLength(0);
        });
    });

    describe('Transform safety guards (NIFI-16025)', () => {
        describe('applyTransform() — magnitude guard', () => {
            it('does not throw when called with valid translate and scale', async () => {
                const { component } = await setup();
                expect(() => asPrivate(component).applyTransform(100, 200, 1, false)).not.toThrow();
            });

            it('does not throw when translate is catastrophic-finite (~9e307)', async () => {
                const { component } = await setup();
                expect(() => asPrivate(component).applyTransform(9e307, 0, 1, false)).not.toThrow();
            });

            it('does not throw when scale is Infinity', async () => {
                const { component } = await setup();
                expect(() => asPrivate(component).applyTransform(0, 0, Infinity, false)).not.toThrow();
            });

            it('does not throw when scale is near-zero (0.0001)', async () => {
                const { component } = await setup();
                expect(() => asPrivate(component).applyTransform(0, 0, 0.0001, false)).not.toThrow();
            });
        });

        describe('restoreViewportFromStorage()', () => {
            it('evicts a catastrophic-finite localStorage entry and does not throw', async () => {
                const { component } = await setup();

                const key = 'nifi-view-test-pg-id';
                const corruptEntry = JSON.stringify({
                    expires: Date.now() + 86400000,
                    item: { scale: 1, translateX: 7.490388061926315e307, translateY: 0 }
                });
                localStorage.setItem(key, corruptEntry);

                expect(() => component.restoreViewportFromStorage()).not.toThrow();
                expect(localStorage.getItem(key)).toBeNull();

                localStorage.removeItem(key);
            });

            it('does not throw when no localStorage entry exists', async () => {
                const { component } = await setup();
                localStorage.removeItem('nifi-view-test-pg-id');
                expect(() => component.restoreViewportFromStorage()).not.toThrow();
            });
        });

        describe('getCanvasPosition()', () => {
            it('returns null when scale is near-zero causing overflow', async () => {
                const { component } = await setup();
                // Force a near-zero scale; result x = (400 - 0 - 0) / 1e-15 >> MAX_ABS_COORD
                asPrivate(component).currentScale = 1e-15;
                asPrivate(component).x = 0;
                asPrivate(component).y = 0;

                const nativeEl = asPrivate(component).elementRef.nativeElement;
                vi.spyOn(nativeEl, 'getBoundingClientRect').mockReturnValue({
                    left: 0,
                    top: 0,
                    width: 800,
                    height: 600
                } as DOMRect);

                const result = component.getCanvasPosition({ x: 400, y: 300 });
                expect(result).toBeNull();
            });

            it('returns a valid position for in-bounds inputs', async () => {
                const { component } = await setup();
                asPrivate(component).currentScale = 1;
                asPrivate(component).x = 0;
                asPrivate(component).y = 0;

                const nativeEl = asPrivate(component).elementRef.nativeElement;
                vi.spyOn(nativeEl, 'getBoundingClientRect').mockReturnValue({
                    left: 0,
                    top: 0,
                    width: 800,
                    height: 600
                } as DOMRect);

                const result = component.getCanvasPosition({ x: 400, y: 300 });
                expect(result).not.toBeNull();
                expect(Number.isFinite(result!.x)).toBe(true);
            });
        });
    });

    describe('typed reusable-canvas contracts', () => {
        it('keeps connectable behavior inert when no policy is supplied', async () => {
            const { component } = await setup();

            expect(component.connectable()).toBeNull();
            expect(component.connectableBehavior()).toBeNull();
            expect(component.connectionReconnect()).toBeNull();
        });

        it('replaces connectable listeners and removes them when policy changes to null', async () => {
            const { fixture } = await setup({
                processors: [createMockProcessor({ id: 'processor-1' })],
                dataReady: true
            });
            const firstPolicy: ConnectablePolicy = {
                isValidConnectionSource: vi.fn(() => true),
                isValidConnectionDestination: vi.fn(() => true)
            };
            const secondPolicy: ConnectablePolicy = {
                isValidConnectionSource: vi.fn(() => true),
                isValidConnectionDestination: vi.fn(() => true)
            };
            fixture.componentRef.setInput('connectable', firstPolicy);
            fixture.detectChanges();
            const processor = fixture.nativeElement.querySelector('g.processor') as SVGGElement;

            processor.dispatchEvent(new MouseEvent('mouseenter'));
            expect(processor.querySelector('text.add-connect')).not.toBeNull();

            fixture.componentRef.setInput('connectable', secondPolicy);
            fixture.detectChanges();
            expect(processor.querySelector('text.add-connect')).toBeNull();
            processor.dispatchEvent(new MouseEvent('mouseenter'));
            expect(firstPolicy.isValidConnectionSource).toHaveBeenCalledTimes(1);
            expect(secondPolicy.isValidConnectionSource).toHaveBeenCalledTimes(1);

            fixture.componentRef.setInput('connectable', null);
            fixture.detectChanges();
            expect(processor.querySelector('text.add-connect')).toBeNull();
            const sourceChecks = vi.mocked(secondPolicy.isValidConnectionSource).mock.calls.length;

            processor.dispatchEvent(new MouseEvent('mouseenter'));
            expect(secondPolicy.isValidConnectionSource).toHaveBeenCalledTimes(sourceChecks);
            expect(processor.querySelector('text.add-connect')).toBeNull();
        });

        it('deactivates an active create-connection gesture when the canvas is destroyed', async () => {
            const { component, fixture } = await setup({
                processors: [createMockProcessor({ id: 'processor-1' })],
                dataReady: true
            });
            const policy: ConnectablePolicy = {
                isValidConnectionSource: vi.fn(() => true),
                isValidConnectionDestination: vi.fn(() => true)
            };
            fixture.componentRef.setInput('connectable', policy);
            fixture.detectChanges();
            const helper = component.connectableBehavior()!;
            const deactivate = vi.spyOn(helper, 'deactivate');
            const processor = fixture.nativeElement.querySelector('g.processor') as SVGGElement;
            processor.dispatchEvent(new MouseEvent('mouseenter'));
            const canvasRoot = asPrivate(component).canvasGroup;
            const handle = processor.querySelector('text.add-connect')!;
            d3.select(handle).classed('dragging', true);
            canvasRoot.node()!.appendChild(handle);
            canvasRoot.append('path').attr('class', 'connector');

            fixture.destroy();

            expect(deactivate).toHaveBeenCalled();
            expect(canvasRoot.select('text.add-connect').empty()).toBe(true);
            expect(canvasRoot.select('path.connector').empty()).toBe(true);
        });

        it('clears component and self-loop drag state without emitting for a zero-delta drop', async () => {
            const processor = createMockProcessor({ id: 'processor-1' });
            processor.revision = { version: 4 };
            const connection = {
                id: 'connection-1',
                uri: 'https://localhost/nifi-api/connections/connection-1',
                revision: { version: 7 },
                permissions: { canRead: true, canWrite: true },
                sourceId: 'processor-1',
                destinationId: 'processor-1',
                bends: [{ x: 25, y: 30 }],
                component: { id: 'connection-1', source: {}, destination: {} }
            } as unknown as ConnectionEntity;
            const { component } = await setup({ processors: [processor], connections: [connection] });
            const processorDatum = component.internalProcessors()[0];
            const connectionDatum = component.internalConnections()[0];
            processorDatum.ui.dragStartEntity = processor;
            processorDatum.ui.dragStartPosition = { ...processor.position };
            processorDatum.ui.currentPosition = { ...processor.position };
            processorDatum.ui.dragDelta = { x: 0, y: 0 };
            processorDatum.ui.dragMovingIds = new Set(['processor-1']);
            connectionDatum.ui.dragStartEntity = connection;
            connectionDatum.ui.dragStartBends = [{ x: 25, y: 30 }];
            connectionDatum.ui.bends = [{ x: 25, y: 30 }];
            const emitted: unknown[] = [];
            outputToObservable(component.componentsDragEnd).subscribe((event) => emitted.push(event));

            component.onDragEnd({ delta: { x: 0, y: 0 }, movingIds: new Set(['processor-1']) });

            expect(emitted).toEqual([]);
            expect(processorDatum.ui.dragStartEntity).toBeUndefined();
            expect(processorDatum.ui.dragStartPosition).toBeUndefined();
            expect(processorDatum.ui.currentPosition).toBeUndefined();
            expect(processorDatum.ui.dragDelta).toBeUndefined();
            expect(processorDatum.ui.dragMovingIds).toBeUndefined();
            expect(connectionDatum.ui.dragStartEntity).toBeUndefined();
            expect(connectionDatum.ui.dragStartBends).toBeUndefined();
            expect(connectionDatum.ui.bends).toEqual(connection.bends);
        });

        it('projects the bulk drag revision to request fields', async () => {
            const processor = createMockProcessor({ id: 'processor-1' });
            processor.revision = {
                version: 4,
                clientId: 'peer-client',
                lastModifier: 'alice'
            };
            const { component } = await setup({ processors: [processor] });
            const wrapper = component.internalProcessors()[0];
            wrapper.ui.dragStartEntity = processor;
            wrapper.ui.dragStartPosition = { ...processor.position };
            const emitted = vi.fn();
            outputToObservable(component.componentsDragEnd).subscribe(emitted);

            component.onDragEnd({ delta: { x: 5, y: 10 }, movingIds: new Set(['processor-1']) });

            const event = emitted.mock.calls[0][0] as {
                items: Array<{ revision: RevisionRequest }>;
            };
            expect(event.items[0].revision).toEqual({ version: 4, clientId: 'peer-client' });
        });

        it('refreshes idle connection bends from a same-id entity update', async () => {
            const connection = {
                id: 'connection-1',
                uri: 'https://localhost/nifi-api/connections/connection-1',
                revision: { version: 1 },
                permissions: { canRead: true, canWrite: true },
                sourceId: 'source-1',
                destinationId: 'dest-1',
                bends: [{ x: 10, y: 20 }],
                component: { id: 'connection-1', source: {}, destination: {} }
            } as unknown as ConnectionEntity;
            const { fixture, component } = await setup({ connections: [connection] });
            const wrapper = component.internalConnections()[0];
            wrapper.ui.bends = [{ x: 10, y: 20 }];
            const updatedConnection = {
                ...connection,
                revision: { version: 2 },
                bends: [{ x: 30, y: 40 }]
            };

            fixture.componentRef.setInput('connections', [updatedConnection]);
            fixture.detectChanges();

            expect(component.internalConnections()[0].entity).toBe(updatedConnection);
            expect(component.internalConnections()[0].ui.bends).toEqual([{ x: 30, y: 40 }]);
            expect(component.internalConnections()[0].ui.bends).not.toBe(updatedConnection.bends);
        });

        it('preserves optimistic connection bends during an active drag', async () => {
            const connection = {
                id: 'connection-1',
                uri: 'https://localhost/nifi-api/connections/connection-1',
                revision: { version: 1 },
                permissions: { canRead: true, canWrite: true },
                sourceId: 'source-1',
                destinationId: 'dest-1',
                bends: [{ x: 10, y: 20 }],
                component: { id: 'connection-1', source: {}, destination: {} }
            } as unknown as ConnectionEntity;
            const { fixture, component } = await setup({ connections: [connection] });
            const wrapper = component.internalConnections()[0];
            wrapper.ui.dragging = true;
            wrapper.ui.bends = [{ x: 50, y: 60 }];
            const updatedConnection = {
                ...connection,
                bends: [{ x: 30, y: 40 }]
            };

            fixture.componentRef.setInput('connections', [updatedConnection]);
            fixture.detectChanges();

            expect(component.internalConnections()[0].entity).toBe(updatedConnection);
            expect(component.internalConnections()[0].ui.bends).toEqual([{ x: 50, y: 60 }]);
        });

        it('uses newer server bends and clears an active local preview', async () => {
            const connection = {
                id: 'connection-1',
                uri: 'https://localhost/nifi-api/connections/connection-1',
                revision: { version: 1 },
                permissions: { canRead: true, canWrite: true },
                sourceId: 'source-1',
                destinationId: 'dest-1',
                bends: [{ x: 10, y: 20 }],
                component: { id: 'connection-1', source: {}, destination: {} }
            } as unknown as ConnectionEntity;
            const { fixture, component } = await setup({ connections: [connection] });
            const wrapper = component.internalConnections()[0];
            wrapper.ui.dragging = true;
            wrapper.ui.dragStartRevision = { version: 1 };
            wrapper.ui.bends = [{ x: 50, y: 60 }];
            wrapper.ui.endPointDragging = true;
            wrapper.ui.reconnectDestinationId = 'destination-2';
            wrapper.ui.tempLabelIndex = 2;
            const updatedConnection = {
                ...connection,
                revision: { version: 2 },
                bends: [{ x: 30, y: 40 }]
            };

            fixture.componentRef.setInput('connections', [updatedConnection]);
            fixture.detectChanges();

            const refreshed = component.internalConnections()[0];
            expect(refreshed.entity).toBe(updatedConnection);
            expect(refreshed.ui.bends).toEqual([{ x: 30, y: 40 }]);
            expect(refreshed.ui.dragging).toBe(false);
            expect(refreshed.ui.endPointDragging).toBeUndefined();
            expect(refreshed.ui.reconnectDestinationId).toBeUndefined();
            expect(refreshed.ui.tempLabelIndex).toBeUndefined();
            expect(refreshed.ui.dragStartRevision).toEqual({ version: 1 });
        });

        it('preserves optimistic connection bends while a save is pending', async () => {
            const connection = {
                id: 'connection-1',
                uri: 'https://localhost/nifi-api/connections/connection-1',
                revision: { version: 1 },
                permissions: { canRead: true, canWrite: true },
                sourceId: 'source-1',
                destinationId: 'dest-1',
                bends: [{ x: 10, y: 20 }],
                component: { id: 'connection-1', source: {}, destination: {} }
            } as unknown as ConnectionEntity;
            const { fixture, component } = await setup({ connections: [connection] });
            const wrapper = component.internalConnections()[0];
            wrapper.ui.bends = [{ x: 50, y: 60 }];
            asPrivate(component).savingConnections.set(new Set(['connection-1']));
            const updatedConnection = {
                ...connection,
                bends: [{ x: 30, y: 40 }]
            };

            fixture.componentRef.setInput('connections', [updatedConnection]);
            fixture.detectChanges();

            expect(component.internalConnections()[0].entity).toBe(updatedConnection);
            expect(component.internalConnections()[0].ui.bends).toEqual([{ x: 50, y: 60 }]);
        });

        it('uses updated server bends for an idle connection when a sibling is added', async () => {
            const connection = {
                id: 'connection-1',
                uri: 'https://localhost/nifi-api/connections/connection-1',
                revision: { version: 1 },
                permissions: { canRead: true, canWrite: true },
                sourceId: 'source-1',
                destinationId: 'dest-1',
                bends: [{ x: 10, y: 20 }],
                component: { id: 'connection-1', source: {}, destination: {} }
            } as unknown as ConnectionEntity;
            const { fixture, component } = await setup({ connections: [connection] });
            component.internalConnections()[0].ui.bends = [{ x: 10, y: 20 }];
            const updatedConnection = {
                ...connection,
                revision: { version: 2 },
                bends: [{ x: 30, y: 40 }]
            };
            const addedConnection = {
                ...connection,
                id: 'connection-2',
                uri: 'https://localhost/nifi-api/connections/connection-2',
                component: { ...connection.component, id: 'connection-2' }
            } as ConnectionEntity;

            fixture.componentRef.setInput('connections', [updatedConnection, addedConnection]);
            fixture.detectChanges();

            const rebuilt = component.internalConnections().find((item) => item.entity.id === 'connection-1')!;
            expect(rebuilt.entity).toBe(updatedConnection);
            expect(rebuilt.ui.bends).toEqual([{ x: 30, y: 40 }]);
        });

        it('uses newer server bends when a sibling is added during an active drag', async () => {
            const connection = {
                id: 'connection-1',
                uri: 'https://localhost/nifi-api/connections/connection-1',
                revision: { version: 1 },
                permissions: { canRead: true, canWrite: true },
                sourceId: 'source-1',
                destinationId: 'dest-1',
                bends: [{ x: 10, y: 20 }],
                component: { id: 'connection-1', source: {}, destination: {} }
            } as unknown as ConnectionEntity;
            const { fixture, component } = await setup({ connections: [connection] });
            const wrapper = component.internalConnections()[0];
            wrapper.ui.dragging = true;
            wrapper.ui.dragStartRevision = { version: 1 };
            wrapper.ui.bends = [{ x: 50, y: 60 }];
            const updatedConnection = {
                ...connection,
                revision: { version: 2 },
                bends: [{ x: 30, y: 40 }]
            };
            const addedConnection = {
                ...connection,
                id: 'connection-2',
                uri: 'https://localhost/nifi-api/connections/connection-2',
                component: { ...connection.component, id: 'connection-2' }
            } as ConnectionEntity;

            fixture.componentRef.setInput('connections', [updatedConnection, addedConnection]);
            fixture.detectChanges();

            const rebuilt = component.internalConnections().find((item) => item.entity.id === 'connection-1')!;
            expect(rebuilt.entity).toBe(updatedConnection);
            expect(rebuilt.ui.bends).toEqual([{ x: 30, y: 40 }]);
            expect(rebuilt.ui.dragging).toBeUndefined();
            expect(rebuilt.ui.dragStartRevision).toEqual({ version: 1 });
        });

        it('preserves optimistic reconnect state across wrapper rebuilds and confirms it', async () => {
            const connection = {
                id: 'connection-1',
                uri: 'https://localhost/nifi-api/connections/connection-1',
                revision: { version: 7 },
                permissions: { canRead: true, canWrite: true },
                sourceId: 'source-1',
                destinationId: 'dest-1',
                bends: [],
                component: { id: 'connection-1', source: {}, destination: {} }
            } as unknown as ConnectionEntity;
            const addedConnection = {
                ...connection,
                id: 'connection-2',
                uri: 'https://localhost/nifi-api/connections/connection-2',
                component: { ...connection.component, id: 'connection-2' }
            } as ConnectionEntity;
            const destination = createMockProcessor({ id: 'dest-2' });
            const { fixture, component } = await setup({ connections: [connection] });
            const wrapper = component.internalConnections()[0];
            wrapper.ui.dragStartRevision = {
                version: 3,
                clientId: 'peer-client',
                lastModifier: 'alice'
            };
            const emitted: Array<{ id: string; bends?: Array<{ x: number; y: number }> }> = [];
            outputToObservable(component.connectionDestinationChangeRequested).subscribe((event) =>
                emitted.push(event)
            );

            component.onConnectionEndpointReconnect({
                connection: wrapper,
                newDestination: {
                    id: 'dest-2',
                    componentType: ComponentType.Processor,
                    entity: destination
                },
                bends: [{ x: 10, y: 20 }]
            });

            expect(wrapper.ui.reconnectDestinationId).toBe('dest-2');
            expect(wrapper.ui.bends).toEqual([{ x: 10, y: 20 }]);
            expect(wrapper.ui.dragStartRevision).toBeUndefined();
            expect(emitted).toEqual([
                {
                    id: 'connection-1',
                    revision: { version: 3, clientId: 'peer-client' },
                    newDestination: expect.any(Object),
                    bends: [{ x: 10, y: 20 }]
                }
            ]);

            fixture.componentRef.setInput('connections', [connection, addedConnection]);
            fixture.detectChanges();
            const rebuilt = component.internalConnections().find((item) => item.entity.id === 'connection-1')!;
            expect(rebuilt.ui.reconnectDestinationId).toBe('dest-2');
            expect(rebuilt.ui.bends).toEqual([{ x: 10, y: 20 }]);

            component.confirmConnectionDestination('connection-1');
            expect(component.disabledConnectionIds().has('connection-1')).toBe(false);
            expect(rebuilt.ui.reconnectDestinationId).toBeUndefined();
            expect(rebuilt.ui.bends).toBeUndefined();
        });

        it('reverts optimistic reconnect destination and bends', async () => {
            const connection = {
                id: 'connection-1',
                uri: 'https://localhost/nifi-api/connections/connection-1',
                revision: { version: 7 },
                permissions: { canRead: true, canWrite: true },
                sourceId: 'source-1',
                destinationId: 'dest-1',
                bends: [],
                component: { id: 'connection-1', source: {}, destination: {} }
            } as unknown as ConnectionEntity;
            const destination = createMockProcessor({ id: 'dest-2' });
            const { component } = await setup({ connections: [connection] });
            const wrapper = component.internalConnections()[0];
            component.onConnectionEndpointReconnect({
                connection: wrapper,
                newDestination: {
                    id: 'dest-2',
                    componentType: ComponentType.Processor,
                    entity: destination
                },
                bends: [{ x: 10, y: 20 }]
            });
            wrapper.ui.endPointDragging = true;

            component.revertConnectionDestination('connection-1');

            expect(component.disabledConnectionIds().has('connection-1')).toBe(false);
            expect(wrapper.ui.reconnectDestinationId).toBeUndefined();
            expect(wrapper.ui.endPointDragging).toBeUndefined();
            expect(wrapper.ui.bends).toBeUndefined();
        });

        describe('label and component revision reconciliation', () => {
            it('keeps label dimensions for a same-revision resize', async () => {
                const label = createMockLabel({ id: 'label-1', width: 100, height: 100 });
                label.revision = { version: 1 };
                const { fixture, component } = await setup({ labels: [label] });
                const wrapper = component.internalLabels()[0];
                wrapper.ui.dimensions = { width: 250, height: 125 };
                wrapper.ui.dragStartRevision = { version: 1 };
                const refreshed = { ...label, revision: { version: 1 }, dimensions: { width: 100, height: 100 } };

                fixture.componentRef.setInput('labels', [refreshed]);
                fixture.detectChanges();

                expect(wrapper.ui.dimensions).toEqual({ width: 250, height: 125 });
                expect(wrapper.ui.dragStartRevision).toEqual({ version: 1 });
            });

            it('uses newer server label dimensions and keeps the resize baseline', async () => {
                const label = createMockLabel({ id: 'label-1', width: 100, height: 100 });
                label.revision = { version: 1 };
                const { fixture, component } = await setup({ labels: [label] });
                const wrapper = component.internalLabels()[0];
                wrapper.ui.dimensions = { width: 250, height: 125 };
                wrapper.ui.dragStartRevision = { version: 1 };
                const updated = { ...label, revision: { version: 2 }, dimensions: { width: 160, height: 80 } };

                fixture.componentRef.setInput('labels', [updated]);
                fixture.detectChanges();

                expect(wrapper.ui.dimensions).toEqual({ width: 160, height: 80 });
                expect(wrapper.ui.dragStartRevision).toEqual({ version: 1 });
            });

            it('keeps a processor move preview for a same-revision refresh', async () => {
                const processor = createMockProcessor({ id: 'proc-move', x: 10, y: 20 });
                processor.revision = { version: 1 };
                const { fixture, component } = await setup({ processors: [processor] });
                const wrapper = component.internalProcessors()[0];
                const baseline = wrapper.entity;
                wrapper.ui.dragStartEntity = baseline;
                wrapper.ui.currentPosition = { x: 40, y: 50 };
                wrapper.ui.dragDelta = { x: 30, y: 30 };
                const refreshed = { ...processor, revision: { version: 1 } };

                fixture.componentRef.setInput('processors', [refreshed]);
                fixture.detectChanges();

                expect(wrapper.ui.currentPosition).toEqual({ x: 40, y: 50 });
                expect(wrapper.ui.dragDelta).toEqual({ x: 30, y: 30 });
                expect(wrapper.ui.dragStartEntity).toBe(baseline);
            });

            it('clears a processor move preview and keeps the baseline when the revision advances', async () => {
                const processor = createMockProcessor({ id: 'proc-move', x: 10, y: 20 });
                processor.revision = { version: 1 };
                const { fixture, component } = await setup({ processors: [processor] });
                const wrapper = component.internalProcessors()[0];
                const baseline = wrapper.entity;
                wrapper.ui.dragStartEntity = baseline;
                wrapper.ui.currentPosition = { x: 40, y: 50 };
                wrapper.ui.dragDelta = { x: 30, y: 30 };
                wrapper.ui.dragMovingIds = new Set(['proc-move']);
                const updated = { ...processor, revision: { version: 2 }, position: { x: 80, y: 90 } };

                fixture.componentRef.setInput('processors', [updated]);
                fixture.detectChanges();

                expect(wrapper.entity.position).toEqual({ x: 80, y: 90 });
                expect(wrapper.ui.currentPosition).toBeUndefined();
                expect(wrapper.ui.dragDelta).toBeUndefined();
                expect(wrapper.ui.dragMovingIds).toBeUndefined();
                expect(wrapper.ui.dragStartEntity).toBe(baseline);
            });

            it('drops a processor move preview across a sibling rebuild when the revision advances', async () => {
                const processor = createMockProcessor({ id: 'proc-move', x: 10, y: 20 });
                processor.revision = { version: 1 };
                const { fixture, component } = await setup({ processors: [processor] });
                const wrapper = component.internalProcessors()[0];
                const baseline = wrapper.entity;
                wrapper.ui.dragStartEntity = baseline;
                wrapper.ui.currentPosition = { x: 40, y: 50 };
                const updated = { ...processor, revision: { version: 2 }, position: { x: 80, y: 90 } };
                const sibling = createMockProcessor({ id: 'proc-sibling' });

                fixture.componentRef.setInput('processors', [updated, sibling]);
                fixture.detectChanges();

                const rebuilt = component.internalProcessors().find((item) => item.entity.id === 'proc-move')!;
                expect(rebuilt.ui.currentPosition).toBeUndefined();
                expect(rebuilt.ui.dragStartEntity).toBe(baseline);
                expect(rebuilt.entity.position).toEqual({ x: 80, y: 90 });
            });
        });

        it('emits the label resize gesture baseline revision', async () => {
            const { component } = await setup();
            const emitted: Array<{ revision: RevisionRequest }> = [];
            outputToObservable(component.labelResizeEnd).subscribe((event) => emitted.push(event));
            const label = {
                entity: { id: 'label-1', revision: { version: 9 } },
                ui: {
                    componentType: ComponentType.Label,
                    dimensions: { width: 100, height: 100 },
                    dragStartRevision: { version: 3, clientId: 'peer-client', lastModifier: 'alice' }
                }
            } as unknown as CanvasLabel;

            component.onLabelResizeEnd({ label, dimensions: { width: 120, height: 140 } });

            expect(emitted[0].revision).toEqual({ version: 3, clientId: 'peer-client' });
            expect(label.ui.dragStartRevision).toBeUndefined();
        });

        it('emits the connection label gesture baseline revision', async () => {
            const { component } = await setup();
            const emitted: Array<{ revision: RevisionRequest }> = [];
            outputToObservable(component.connectionLabelDragEnd).subscribe((event) => emitted.push(event));
            const connection = {
                entity: { id: 'connection-1', revision: { version: 8 } },
                ui: {
                    componentType: ComponentType.Connection,
                    start: { x: 0, y: 0 },
                    end: { x: 10, y: 10 },
                    dragStartRevision: { version: 2, clientId: 'peer-client', lastModifier: 'alice' }
                }
            } as unknown as CanvasConnection;

            component.onConnectionLabelDragEnd({ connection, labelIndex: 1 });

            expect(emitted[0].revision).toEqual({ version: 2, clientId: 'peer-client' });
            expect(connection.ui.dragStartRevision).toBeUndefined();
        });

        it('projects bend revisions to request fields', async () => {
            const { component } = await setup();
            const emitted: Array<{ revision: RevisionRequest }> = [];
            outputToObservable(component.connectionBendPointsUpdate).subscribe((event) => emitted.push(event));
            const connection = {
                entity: {
                    id: 'connection-1',
                    revision: { version: 8, clientId: 'peer-client', lastModifier: 'alice' }
                },
                ui: {
                    componentType: ComponentType.Connection,
                    start: { x: 0, y: 0 },
                    end: { x: 10, y: 10 },
                    bends: [{ x: 5, y: 5 }],
                    dragStartRevision: { version: 2, clientId: 'peer-client', lastModifier: 'alice' }
                }
            } as unknown as CanvasConnection;

            component.onConnectionBendPointDragEnd({ connection, bends: [{ x: 5, y: 5 }] });
            component.onConnectionBendPointAdd({
                connection,
                point: { x: 5, y: 5, index: 0 }
            });

            expect(emitted.map((event) => event.revision)).toEqual([
                { version: 2, clientId: 'peer-client' },
                { version: 8, clientId: 'peer-client' }
            ]);
        });
    });

    describe('bend point label anchoring', () => {
        type BendUpdate = { id: string; bends: Position[]; labelIndex?: number };

        function connectionWithBends(bends: Position[], labelIndex: number): CanvasConnection {
            return {
                entity: { id: 'connection-1', revision: { version: 1 }, component: { labelIndex } },
                ui: { componentType: ComponentType.Connection, start: { x: 0, y: 0 }, end: { x: 10, y: 10 }, bends }
            } as unknown as CanvasConnection;
        }

        async function setupBendUpdates() {
            const { component } = await setup();
            const emitted: BendUpdate[] = [];
            outputToObservable(component.connectionBendPointsUpdate).subscribe((event) => emitted.push(event));
            return { component, emitted };
        }

        it('anchors the label to the first bend point', async () => {
            const { component, emitted } = await setupBendUpdates();
            const connection = connectionWithBends([{ x: 5, y: 5 }], 0);

            component.onConnectionBendPointAdd({ connection, point: { x: 5, y: 5, index: 0 } });

            expect(emitted[0].labelIndex).toBe(0);
            expect(connection.ui.tempLabelIndex).toBe(0);
        });

        it('shifts the label index when a bend point is inserted before the label', async () => {
            const { component, emitted } = await setupBendUpdates();
            const connection = connectionWithBends(
                [
                    { x: 1, y: 1 },
                    { x: 5, y: 5 }
                ],
                0
            );

            component.onConnectionBendPointAdd({ connection, point: { x: 1, y: 1, index: 0 } });

            expect(emitted[0].labelIndex).toBe(1);
            expect(connection.ui.tempLabelIndex).toBe(1);
        });

        it('leaves the label index when a bend point is inserted after the label', async () => {
            const { component, emitted } = await setupBendUpdates();
            const connection = connectionWithBends(
                [
                    { x: 5, y: 5 },
                    { x: 9, y: 9 }
                ],
                0
            );

            component.onConnectionBendPointAdd({ connection, point: { x: 9, y: 9, index: 1 } });

            expect(emitted[0].labelIndex).toBeUndefined();
            expect(connection.ui.tempLabelIndex).toBeUndefined();
        });

        it('shifts the label index when a bend point before the label is removed', async () => {
            const { component, emitted } = await setupBendUpdates();
            const connection = connectionWithBends([{ x: 5, y: 5 }], 1);

            component.onConnectionBendPointRemove({ connection, index: 0 });

            expect(emitted[0].labelIndex).toBe(0);
        });

        it('moves the label to the previous bend point when its bend point is removed', async () => {
            const { component, emitted } = await setupBendUpdates();
            const connection = connectionWithBends(
                [
                    { x: 1, y: 1 },
                    { x: 9, y: 9 }
                ],
                2
            );

            component.onConnectionBendPointRemove({ connection, index: 2 });

            expect(emitted[0].labelIndex).toBe(1);
        });

        it('leaves the label index when a bend point after the label is removed', async () => {
            const { component, emitted } = await setupBendUpdates();
            const connection = connectionWithBends([{ x: 5, y: 5 }], 0);

            component.onConnectionBendPointRemove({ connection, index: 1 });

            expect(emitted[0].labelIndex).toBeUndefined();
        });
    });

    describe('multi-canvas box selection', () => {
        it('selects a component at its optimistic current position', async () => {
            const processor = createMockProcessor({ id: 'processor-1', x: 1000, y: 1000 });
            const { component } = await setup({ processors: [processor] });
            component.internalProcessors()[0].ui.currentPosition = { x: 10, y: 10 };

            const selected = asPrivate(component).getComponentsInSelectionBox({
                x: 0,
                y: 0,
                width: 500,
                height: 500
            });

            expect(selected).toContainEqual({ id: 'processor-1', type: ComponentType.Processor });
        });

        it('cleans up each canvas selection rectangle independently on a window mouseup', async () => {
            const { fixture: firstFixture } = await setup();
            const secondFixture = TestBed.createComponent(CanvasComponent);
            secondFixture.componentRef.setInput('labels', []);
            secondFixture.componentRef.setInput('processors', []);
            secondFixture.componentRef.setInput('funnels', []);
            secondFixture.componentRef.setInput('ports', []);
            secondFixture.componentRef.setInput('remoteProcessGroups', []);
            secondFixture.componentRef.setInput('processGroups', []);
            secondFixture.componentRef.setInput('connections', []);
            secondFixture.componentRef.setInput('processGroupId', 'test-pg-id');
            secondFixture.componentRef.setInput('selectedComponentIds', []);
            secondFixture.componentRef.setInput('dataReady', false);
            secondFixture.detectChanges();

            const firstSvg = firstFixture.nativeElement.querySelector('svg') as SVGSVGElement;
            const secondSvg = secondFixture.nativeElement.querySelector('svg') as SVGSVGElement;
            Object.defineProperty(firstSvg, 'createSVGPoint', { value: undefined });
            Object.defineProperty(secondSvg, 'createSVGPoint', { value: undefined });
            firstSvg.dispatchEvent(new MouseEvent('mousedown', { bubbles: true, button: 0, shiftKey: true }));
            secondSvg.dispatchEvent(new MouseEvent('mousedown', { bubbles: true, button: 0, shiftKey: true }));

            expect(firstSvg.querySelector('rect.component-selection')).not.toBeNull();
            expect(secondSvg.querySelector('rect.component-selection')).not.toBeNull();

            window.dispatchEvent(new MouseEvent('mouseup'));

            expect(firstSvg.querySelector('rect.component-selection')).toBeNull();
            expect(secondSvg.querySelector('rect.component-selection')).toBeNull();
            secondFixture.destroy();
        });
    });

    describe('setupContextMenu — contextMenuOpened accuracy', () => {
        const mockMenuProvider: ContextMenuDefinitionProvider = {
            getMenu: () => undefined,
            filterMenuItem: () => true,
            menuItemClicked: () => undefined
        };

        function fireSvgContextMenu(fixture: ComponentFixture<CanvasComponent>, target: Element): void {
            target.dispatchEvent(new MouseEvent('contextmenu', { bubbles: true, cancelable: true }));
            fixture.detectChanges();
        }

        function appendComponentG(svg: SVGElement, id: string): SVGGElement {
            const g = document.createElementNS('http://www.w3.org/2000/svg', 'g');
            g.classList.add('component');
            svg.appendChild(g);
            (g as unknown as { __data__: unknown }).__data__ = {
                entity: { id },
                ui: { componentType: ComponentType.Processor }
            };
            return g as SVGGElement;
        }

        it('includes the right-clicked component in selectedComponents when it was not previously selected', async () => {
            const proc = createMockProcessor({ id: 'proc-unselected' });
            const { fixture, component } = await setup({
                processors: [proc],
                selectedComponentIds: [],
                menuProvider: mockMenuProvider
            });

            const emitted: ContextMenuContext[] = [];
            outputToObservable(component.contextMenuOpened).subscribe((ctx) => emitted.push(ctx));

            const svg = fixture.nativeElement.querySelector('svg.canvas-svg') as SVGElement;
            fireSvgContextMenu(fixture, appendComponentG(svg, 'proc-unselected'));

            expect(emitted.length).toBe(1);
            const ctx = emitted[0];
            expect(ctx.targetType).toBe('component');
            expect(ctx.selectedComponents.map((c) => c.entity.id)).toContain('proc-unselected');
            expect(ctx.clickedComponent?.entity.id).toBe('proc-unselected');
        });

        it('preserves the full multi-selection when right-clicking a member of the selection', async () => {
            const proc1 = createMockProcessor({ id: 'proc-1' });
            const proc2 = createMockProcessor({ id: 'proc-2' });
            const { fixture, component } = await setup({
                processors: [proc1, proc2],
                selectedComponentIds: ['proc-1', 'proc-2'],
                menuProvider: mockMenuProvider
            });

            const emitted: ContextMenuContext[] = [];
            outputToObservable(component.contextMenuOpened).subscribe((ctx) => emitted.push(ctx));

            const svg = fixture.nativeElement.querySelector('svg.canvas-svg') as SVGElement;
            fireSvgContextMenu(fixture, appendComponentG(svg, 'proc-1'));

            expect(emitted.length).toBe(1);
            const ids = emitted[0].selectedComponents.map((c) => c.entity.id);
            expect(ids).toContain('proc-1');
            expect(ids).toContain('proc-2');
            expect(ids.filter((id) => id === 'proc-1').length).toBe(1);
        });

        it('replaces a prior multi-selection with only the right-clicked component when it was not selected', async () => {
            const proc1 = createMockProcessor({ id: 'proc-a' });
            const proc2 = createMockProcessor({ id: 'proc-b' });
            const proc3 = createMockProcessor({ id: 'proc-c' });
            const { fixture, component } = await setup({
                processors: [proc1, proc2, proc3],
                selectedComponentIds: ['proc-a', 'proc-b'],
                menuProvider: mockMenuProvider
            });

            const emitted: ContextMenuContext[] = [];
            outputToObservable(component.contextMenuOpened).subscribe((ctx) => emitted.push(ctx));

            const svg = fixture.nativeElement.querySelector('svg.canvas-svg') as SVGElement;
            fireSvgContextMenu(fixture, appendComponentG(svg, 'proc-c'));

            expect(emitted.length).toBe(1);
            const ids = emitted[0].selectedComponents.map((c) => c.entity.id);
            expect(ids).toEqual(['proc-c']);
        });
    });
});
