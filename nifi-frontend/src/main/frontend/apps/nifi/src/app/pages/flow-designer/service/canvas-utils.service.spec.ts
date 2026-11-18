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

import { CanvasUtils } from './canvas-utils.service';
import { canvasFeatureKey, CanvasState } from '../state';
import { flowFeatureKey } from '../state/flow';
import * as fromFlow from '../state/flow/flow.reducer';
import { transformFeatureKey } from '../state/transform';
import * as fromTransform from '../state/transform/transform.reducer';
import { MockStore, provideMockStore } from '@ngrx/store/testing';
import {
    selectCanvasPermissions,
    selectConnections,
    selectCurrentProcessGroupDrainSummary,
    selectCurrentProcessGroupId,
    selectFlowState,
    selectProcessGroups
} from '../state/flow/flow.selectors';
import { controllerServicesFeatureKey } from '../state/controller-services';
import * as fromControllerServices from '../state/controller-services/controller-services.reducer';
import { processGroupDrainFeatureKey } from '../state/process-group-drain';
import * as fromProcessGroupDrain from '../state/process-group-drain/process-group-drain.reducer';
import { selectCurrentUser } from '../../../state/current-user/current-user.selectors';
import * as fromUser from '../../../state/current-user/current-user.reducer';
import { parameterFeatureKey } from '../state/parameter';
import * as fromParameter from '../state/parameter/parameter.reducer';
import { selectFlowConfiguration } from '../../../state/flow-configuration/flow-configuration.selectors';
import * as fromFlowConfiguration from '../../../state/flow-configuration/flow-configuration.reducer';
import { flowAnalysisFeatureKey } from '../state/flow-analysis';
import * as fromFlowAnalysis from '../state/flow-analysis/flow-analysis.reducer';
import { BulletinEntity, ComponentType } from '@nifi/shared';
import { createProcessGroupDrainSummary } from '../../../testing/process-group-drain-fixture';
import * as d3 from 'd3';

describe('CanvasUtils', () => {
    let service: CanvasUtils;
    let store: MockStore;

    beforeEach(() => {
        const canvasInitialState: CanvasState = {
            [flowFeatureKey]: fromFlow.initialState,
            [transformFeatureKey]: fromTransform.initialState,
            [controllerServicesFeatureKey]: fromControllerServices.initialState,
            [parameterFeatureKey]: fromParameter.initialState,
            [flowAnalysisFeatureKey]: fromFlowAnalysis.initialState,
            [processGroupDrainFeatureKey]: fromProcessGroupDrain.initialState
        };

        TestBed.configureTestingModule({
            providers: [
                provideMockStore({
                    initialState: {
                        [canvasFeatureKey]: canvasInitialState
                    },
                    selectors: [
                        {
                            selector: selectFlowState,
                            value: canvasInitialState[flowFeatureKey]
                        },
                        {
                            selector: selectCurrentUser,
                            value: fromUser.initialState.user
                        },
                        {
                            selector: selectFlowConfiguration,
                            value: fromFlowConfiguration.initialState.flowConfiguration
                        }
                    ]
                })
            ]
        });
        service = TestBed.inject(CanvasUtils);
        store = TestBed.inject(MockStore);
    });

    afterEach(() => {
        store.resetSelectors();
    });

    it('should be created', () => {
        expect(service).toBeTruthy();
    });

    it('requires read and write to modify the current process group', () => {
        store.overrideSelector(selectCanvasPermissions, { canRead: true, canWrite: true });
        store.refreshState();
        expect(service.canModifyCurrentProcessGroup()).toBe(true);
        expect(service.canReadCurrentProcessGroup()).toBe(true);

        store.overrideSelector(selectCanvasPermissions, { canRead: true, canWrite: false });
        store.refreshState();
        expect(service.canModifyCurrentProcessGroup()).toBe(false);
        expect(service.canReadCurrentProcessGroup()).toBe(true);
    });

    it('exposes the current process group drain summary', () => {
        expect(service.getCurrentProcessGroupDrainRequestId()).toBeNull();
        expect(service.getCurrentProcessGroupDrainSummary()).toBeNull();

        const drainSummary = createProcessGroupDrainSummary();
        store.overrideSelector(selectCurrentProcessGroupDrainSummary, drainSummary);
        store.refreshState();
        expect(service.getCurrentProcessGroupDrainRequestId()).toBe(drainSummary.id);
        expect(service.getCurrentProcessGroupDrainSummary()).toEqual(drainSummary);
    });

    describe('Start and Stop while draining', () => {
        const emptySelection = () => d3.selectAll<Element, unknown>([]);

        function component(componentClass: string, id: string, runStatus: 'Running' | 'Stopped', extra = {}) {
            return d3
                .select(document.createElementNS('http://www.w3.org/2000/svg', 'g'))
                .classed(componentClass, true)
                .datum({
                    id,
                    permissions: { canRead: true, canWrite: true },
                    status: { aggregateSnapshot: { runStatus, activeThreadCount: 0 } },
                    physicalState: runStatus === 'Running' ? 'RUNNING' : 'STOPPED',
                    ...extra
                });
        }

        function drainCurrentGroup(currentCount = 4) {
            store.overrideSelector(
                selectCurrentProcessGroupDrainSummary,
                createProcessGroupDrainSummary({ currentCount })
            );
            store.overrideSelector(selectConnections, [
                { id: 'loop', sourceId: 'source', destinationId: 'source', destinationGroupId: 'current' },
                { id: 'c1', sourceId: 'source', destinationId: 'downstream', destinationGroupId: 'current' },
                { id: 'c2', sourceId: 'source', destinationId: 'stateless-in', destinationGroupId: 'fed-stateless' }
            ] as never);
            store.refreshState();
        }

        it('blocks starting a source processor and an input port of the drained group', () => {
            drainCurrentGroup();
            const source = component('processor', 'source', 'Stopped');
            const inputPort = component('input-port', 'in', 'Stopped');

            expect(service.isRunnable(source)).toBe(false);
            expect(service.isRunnable(inputPort)).toBe(false);
            expect(service.isStartBlockedByDrain(source)).toBe(true);
        });

        it('allows starting a processor that receives data from another component', () => {
            drainCurrentGroup();

            expect(service.isRunnable(component('processor', 'downstream', 'Stopped'))).toBe(true);
        });

        it('blocks stopping a non-source processor, an output port, and a child process group', () => {
            drainCurrentGroup();
            const downstream = component('processor', 'downstream', 'Running');
            const outputPort = component('output-port', 'out', 'Running');
            const childGroup = component('process-group', 'child', 'Running');

            expect(service.isStoppable(downstream)).toBe(false);
            expect(service.isStoppable(outputPort)).toBe(false);
            expect(service.isStoppable(childGroup)).toBe(false);
            expect(service.isStopBlockedByDrain(downstream)).toBe(true);
        });

        it('starts and stops the components the drain allows in a mixed selection', () => {
            drainCurrentGroup();
            const source = component('processor', 'source', 'Stopped').node() as Element;
            const downstream = component('processor', 'downstream', 'Stopped').node() as Element;
            const selection = d3.selectAll([source, downstream]);

            expect(service.areAnyRunnable(selection)).toBe(true);
            expect(service.isStartBlockedByDrain(selection)).toBe(false);
            expect(
                service
                    .getStartable(selection)
                    .data()
                    .map((d: any) => d.id)
            ).toEqual(['downstream']);
        });

        it('blocks starting and stopping the drained current group', () => {
            drainCurrentGroup();

            expect(service.areAnyRunnable(emptySelection())).toBe(false);
            expect(service.areAnyStoppable(emptySelection())).toBe(false);
            expect(service.isStartBlockedByDrain(emptySelection())).toBe(true);
            expect(service.isStopBlockedByDrain(emptySelection())).toBe(true);
        });

        it('blocks starting and stopping the current group when a child group is draining', () => {
            store.overrideSelector(selectCurrentProcessGroupDrainSummary, null);
            store.overrideSelector(selectProcessGroups, [
                { id: 'child', drainSummary: createProcessGroupDrainSummary() }
            ] as never);
            store.refreshState();

            expect(service.areAnyRunnable(emptySelection())).toBe(false);
            expect(service.areAnyStoppable(emptySelection())).toBe(false);
            expect(service.isStartBlockedByDrain(emptySelection())).toBe(true);
            expect(service.isStopBlockedByDrain(emptySelection())).toBe(true);
        });

        it('blocks starting and stopping a selected draining process group', () => {
            const drainingGroup = component('process-group', 'child', 'Stopped', {
                drainSummary: createProcessGroupDrainSummary()
            });

            expect(service.isRunnable(drainingGroup)).toBe(false);
            expect(service.isStoppable(drainingGroup)).toBe(false);
            expect(service.isStartBlockedByDrain(drainingGroup)).toBe(true);
        });

        it('allows Start and Stop once the drain has no FlowFiles queued', () => {
            drainCurrentGroup(0);

            expect(service.isRunnable(component('processor', 'source', 'Stopped'))).toBe(true);
            expect(service.isStoppable(component('processor', 'downstream', 'Running'))).toBe(true);
            expect(service.areAnyRunnable(emptySelection())).toBe(true);
            expect(service.isStartBlockedByDrain(emptySelection())).toBe(false);
        });

        it('blocks stopping a Stateless child group only while it can receive data', () => {
            drainCurrentGroup();
            const stateless = { resolvedExecutionEngine: 'STATELESS' };
            const fedGroup = component('process-group', 'fed-stateless', 'Running', stateless);
            const unfedGroup = component('process-group', 'unfed-stateless', 'Running', stateless);

            expect(service.isStoppable(fedGroup)).toBe(false);
            expect(service.isStopBlockedByDrain(fedGroup)).toBe(true);
            expect(service.isStoppable(unfedGroup)).toBe(true);
            expect(service.isStopBlockedByDrain(unfedGroup)).toBe(false);
        });

        it('treats a child group by its resolved engine even when the user cannot read it', () => {
            drainCurrentGroup();
            const unreadableStateless = component('process-group', 'unfed-stateless', 'Running', {
                resolvedExecutionEngine: 'STATELESS',
                permissions: { canRead: false, canWrite: true }
            });

            expect(service.isStoppable(unreadableStateless)).toBe(true);
        });

        it('does not report a drain block when the component cannot be started anyway', () => {
            drainCurrentGroup();

            expect(service.isStartBlockedByDrain(component('processor', 'source', 'Running'))).toBe(false);
        });
    });

    describe('supportsStopFlowVersioning', () => {
        it('should return null if selection is non empty and version control information is missing', () => {
            const pgDatum = {
                id: '1',
                type: ComponentType.ProcessGroup,
                permissions: {
                    canRead: true,
                    canWrite: true
                },
                component: {
                    id: '1',
                    name: 'Test Process Group',
                    versionControlInformation: null
                }
            };
            const selection = d3.select(document.createElement('div')).classed('process-group', true).datum(pgDatum);
            expect(service.getFlowVersionControlInformation(selection)).toBe(null);
        });

        it('should return vci if selection is non empty and version control information is present', () => {
            const versionControlInformation = {
                groupId: '1',
                registryId: '324e0ab1-0197-1000-ffff-ffffb3123c5c',
                registryName: 'ConnectorFlowRegistryClient',
                branch: 'main',
                bucketId: 'connectors',
                bucketName: 'connectors',
                flowId: 'kafka-json-sasl-topic2table-schemaev',
                flowName: 'kafka-json-sasl-topic2table-schemaev',
                version: '0.1.0-f47ff72',
                state: 'UP_TO_DATE',
                stateExplanation: 'Flow version is current'
            };
            const pgDatum = {
                id: '1',
                type: ComponentType.ProcessGroup,
                permissions: {
                    canRead: true,
                    canWrite: true
                },
                component: {
                    id: '1',
                    name: 'Test Process Group',
                    versionControlInformation
                }
            };
            const selection = d3.select(document.createElement('div')).classed('process-group', true).datum(pgDatum);
            expect(service.getFlowVersionControlInformation(selection)).toBe(versionControlInformation);
        });
    });

    describe('isStoppable', () => {
        it('should return false for empty selection', () => {
            const emptySelection = d3.select(null);
            expect(service.isStoppable(emptySelection)).toBe(false);
        });

        it('should return false for multiple selections', () => {
            const g1 = document.createElement('g');
            const g2 = document.createElement('g');
            const multiSelection = d3.selectAll([g1, g2]);
            expect(service.isStoppable(multiSelection)).toBe(false);
        });

        it('should return true for process groups', () => {
            const pgDatum = {
                id: '1',
                type: ComponentType.ProcessGroup,
                permissions: { canRead: true, canWrite: true },
                operatePermissions: { canWrite: true }
            };
            const selection = d3.select(document.createElement('g')).classed('process-group', true).datum(pgDatum);
            expect(service.isStoppable(selection)).toBe(true);
        });

        it('should return false when lacking operate permissions', () => {
            const processorDatum = {
                id: '1',
                type: ComponentType.Processor,
                permissions: { canRead: true, canWrite: false },
                operatePermissions: { canWrite: false },
                status: {
                    aggregateSnapshot: { runStatus: 'Running' }
                },
                physicalState: 'RUNNING'
            };
            const selection = d3.select(document.createElement('g')).classed('processor', true).datum(processorDatum);
            expect(service.isStoppable(selection)).toBe(false);
        });

        describe('for processors', () => {
            it('should return true when runStatus is Running', () => {
                const processorDatum = {
                    id: '1',
                    type: ComponentType.Processor,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true },
                    status: {
                        aggregateSnapshot: { runStatus: 'Running' }
                    },
                    physicalState: 'RUNNING'
                };
                const selection = d3
                    .select(document.createElement('g'))
                    .classed('processor', true)
                    .datum(processorDatum);
                expect(service.isStoppable(selection)).toBe(true);
            });

            it('should return false when runStatus is Stopped', () => {
                const processorDatum = {
                    id: '1',
                    type: ComponentType.Processor,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true },
                    status: {
                        aggregateSnapshot: { runStatus: 'Stopped' }
                    },
                    physicalState: 'STOPPED'
                };
                const selection = d3
                    .select(document.createElement('g'))
                    .classed('processor', true)
                    .datum(processorDatum);
                expect(service.isStoppable(selection)).toBe(false);
            });

            it('should return true when runStatus is Invalid and physicalState is STARTING', () => {
                const processorDatum = {
                    id: '1',
                    type: ComponentType.Processor,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true },
                    status: {
                        aggregateSnapshot: { runStatus: 'Invalid' }
                    },
                    physicalState: 'STARTING'
                };
                const selection = d3
                    .select(document.createElement('g'))
                    .classed('processor', true)
                    .datum(processorDatum);
                expect(service.isStoppable(selection)).toBe(true);
            });

            it('should return false when runStatus is Invalid and physicalState is STOPPED', () => {
                const processorDatum = {
                    id: '1',
                    type: ComponentType.Processor,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true },
                    status: {
                        aggregateSnapshot: { runStatus: 'Invalid' }
                    },
                    physicalState: 'STOPPED'
                };
                const selection = d3
                    .select(document.createElement('g'))
                    .classed('processor', true)
                    .datum(processorDatum);
                expect(service.isStoppable(selection)).toBe(false);
            });

            it('should return false when runStatus is Invalid and physicalState is DISABLED', () => {
                const processorDatum = {
                    id: '1',
                    type: ComponentType.Processor,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true },
                    status: {
                        aggregateSnapshot: { runStatus: 'Invalid' }
                    },
                    physicalState: 'DISABLED'
                };
                const selection = d3
                    .select(document.createElement('g'))
                    .classed('processor', true)
                    .datum(processorDatum);
                expect(service.isStoppable(selection)).toBe(false);
            });

            it('should return false when runStatus is Invalid and physicalState is null', () => {
                const processorDatum = {
                    id: '1',
                    type: ComponentType.Processor,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true },
                    status: {
                        aggregateSnapshot: { runStatus: 'Invalid' }
                    },
                    physicalState: null
                };
                const selection = d3
                    .select(document.createElement('g'))
                    .classed('processor', true)
                    .datum(processorDatum);
                expect(service.isStoppable(selection)).toBe(false);
            });

            it('should return false when runStatus is Invalid and physicalState is undefined', () => {
                const processorDatum = {
                    id: '1',
                    type: ComponentType.Processor,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true },
                    status: {
                        aggregateSnapshot: { runStatus: 'Invalid' }
                    }
                    // physicalState is undefined
                };
                const selection = d3
                    .select(document.createElement('g'))
                    .classed('processor', true)
                    .datum(processorDatum);
                expect(service.isStoppable(selection)).toBe(false);
            });
        });

        describe('for input ports', () => {
            it('should return true when runStatus is Running', () => {
                const inputPortDatum = {
                    id: '1',
                    type: ComponentType.InputPort,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true },
                    status: {
                        aggregateSnapshot: { runStatus: 'Running' }
                    }
                };
                const selection = d3
                    .select(document.createElement('g'))
                    .classed('input-port', true)
                    .datum(inputPortDatum);
                expect(service.isStoppable(selection)).toBe(true);
            });

            it('should return false when runStatus is Stopped', () => {
                const inputPortDatum = {
                    id: '1',
                    type: ComponentType.InputPort,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true },
                    status: {
                        aggregateSnapshot: { runStatus: 'Stopped' }
                    }
                };
                const selection = d3
                    .select(document.createElement('g'))
                    .classed('input-port', true)
                    .datum(inputPortDatum);
                expect(service.isStoppable(selection)).toBe(false);
            });
        });

        describe('for output ports', () => {
            it('should return true when runStatus is Running', () => {
                const outputPortDatum = {
                    id: '1',
                    type: ComponentType.OutputPort,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true },
                    status: {
                        aggregateSnapshot: { runStatus: 'Running' }
                    }
                };
                const selection = d3
                    .select(document.createElement('g'))
                    .classed('output-port', true)
                    .datum(outputPortDatum);
                expect(service.isStoppable(selection)).toBe(true);
            });

            it('should return false when runStatus is Stopped', () => {
                const outputPortDatum = {
                    id: '1',
                    type: ComponentType.OutputPort,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true },
                    status: {
                        aggregateSnapshot: { runStatus: 'Stopped' }
                    }
                };
                const selection = d3
                    .select(document.createElement('g'))
                    .classed('output-port', true)
                    .datum(outputPortDatum);
                expect(service.isStoppable(selection)).toBe(false);
            });
        });

        describe('for other component types', () => {
            it('should return false for connections', () => {
                const connectionDatum = {
                    id: '1',
                    type: ComponentType.Connection,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true }
                };
                const selection = d3
                    .select(document.createElement('g'))
                    .classed('connection', true)
                    .datum(connectionDatum);
                expect(service.isStoppable(selection)).toBe(false);
            });

            it('should return false for labels', () => {
                const labelDatum = {
                    id: '1',
                    type: ComponentType.Label,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true }
                };
                const selection = d3.select(document.createElement('g')).classed('label', true).datum(labelDatum);
                expect(service.isStoppable(selection)).toBe(false);
            });

            it('should return false for funnels', () => {
                const funnelDatum = {
                    id: '1',
                    type: ComponentType.Funnel,
                    permissions: { canRead: true, canWrite: true },
                    operatePermissions: { canWrite: true }
                };
                const selection = d3.select(document.createElement('g')).classed('funnel', true).datum(funnelDatum);
                expect(service.isStoppable(selection)).toBe(false);
            });
        });
    });

    describe('bulletins', () => {
        let mockSelection: any;

        beforeEach(() => {
            // Create a mock DOM element and selection
            const g = document.createElement('g');
            g.classList.add('component');

            // Create mock bulletin background and icon elements
            const bulletinBackground = document.createElement('rect');
            bulletinBackground.classList.add('bulletin-background');
            const bulletinIcon = document.createElement('text');
            bulletinIcon.classList.add('bulletin-icon');

            g.appendChild(bulletinBackground);
            g.appendChild(bulletinIcon);

            document.body.appendChild(g);

            mockSelection = d3.select(g);
        });

        afterEach(() => {
            // Clean up DOM
            const elements = document.querySelectorAll('g.component');
            elements.forEach((el) => el.remove());
        });

        it('should add has-bulletins class when bulletins are present', () => {
            const bulletins: BulletinEntity[] = [
                {
                    id: 1,
                    canRead: true,
                    timestampIso: new Date().toISOString(),
                    sourceId: 'source1',
                    groupId: 'group1',
                    timestamp: '12:00:00 UTC',
                    bulletin: {
                        id: 1,
                        nodeAddress: 'localhost',
                        category: 'test',
                        groupId: 'group1',
                        sourceId: 'source1',
                        sourceName: 'Test Source',
                        sourceType: 'COMPONENT',
                        level: 'ERROR',
                        message: 'Test error message',
                        timestamp: '12:00:00 UTC',
                        timestampIso: new Date().toISOString()
                    }
                }
            ];

            service.bulletins(mockSelection, bulletins);

            expect(mockSelection.classed('has-bulletins')).toBe(true);
        });

        it('should remove has-bulletins class when no bulletins are present', () => {
            // First add the class
            mockSelection.classed('has-bulletins', true);
            expect(mockSelection.classed('has-bulletins')).toBe(true);

            // Call bulletins with empty array
            service.bulletins(mockSelection, []);

            expect(mockSelection.classed('has-bulletins')).toBe(false);
        });

        it('should remove has-bulletins class when bulletins array is null', () => {
            // First add the class
            mockSelection.classed('has-bulletins', true);
            expect(mockSelection.classed('has-bulletins')).toBe(true);

            // Call bulletins with null
            service.bulletins(mockSelection, null as any);

            expect(mockSelection.classed('has-bulletins')).toBe(false);
        });

        it('should remove has-bulletins class when bulletins array is undefined', () => {
            // First add the class
            mockSelection.classed('has-bulletins', true);
            expect(mockSelection.classed('has-bulletins')).toBe(true);

            // Call bulletins with undefined
            service.bulletins(mockSelection, undefined as any);

            expect(mockSelection.classed('has-bulletins')).toBe(false);
        });

        it('should filter out bulletins with canRead=false and only show readable bulletins', () => {
            const bulletins: BulletinEntity[] = [
                {
                    id: 1,
                    canRead: false, // Not readable
                    timestampIso: new Date().toISOString(),
                    sourceId: 'source1',
                    groupId: 'group1',
                    timestamp: '12:00:00 UTC',
                    bulletin: {
                        id: 1,
                        nodeAddress: 'localhost',
                        category: 'test',
                        groupId: 'group1',
                        sourceId: 'source1',
                        sourceName: 'Test Source',
                        sourceType: 'COMPONENT',
                        level: 'ERROR',
                        message: 'Hidden error message',
                        timestamp: '12:00:00 UTC',
                        timestampIso: new Date().toISOString()
                    }
                },
                {
                    id: 2,
                    canRead: true, // Readable
                    timestampIso: new Date().toISOString(),
                    sourceId: 'source1',
                    groupId: 'group1',
                    timestamp: '12:01:00 UTC',
                    bulletin: {
                        id: 2,
                        nodeAddress: 'localhost',
                        category: 'test',
                        groupId: 'group1',
                        sourceId: 'source1',
                        sourceName: 'Test Source',
                        sourceType: 'COMPONENT',
                        level: 'WARN',
                        message: 'Visible warning message',
                        timestamp: '12:00:00 UTC',
                        timestampIso: new Date().toISOString()
                    }
                }
            ];

            service.bulletins(mockSelection, bulletins);

            // Should add has-bulletins class because there is one readable bulletin
            expect(mockSelection.classed('has-bulletins')).toBe(true);
        });

        it('should remove has-bulletins class when all bulletins have canRead=false', () => {
            const bulletins: BulletinEntity[] = [
                {
                    id: 1,
                    canRead: false, // Not readable
                    timestampIso: new Date().toISOString(),
                    sourceId: 'source1',
                    groupId: 'group1',
                    timestamp: '12:00:00 UTC',
                    bulletin: {
                        id: 1,
                        nodeAddress: 'localhost',
                        category: 'test',
                        groupId: 'group1',
                        sourceId: 'source1',
                        sourceName: 'Test Source',
                        sourceType: 'COMPONENT',
                        level: 'ERROR',
                        message: 'Hidden error message',
                        timestamp: '12:00:00 UTC',
                        timestampIso: new Date().toISOString()
                    }
                }
            ];

            service.bulletins(mockSelection, bulletins);

            // Should not add has-bulletins class because there are no readable bulletins
            expect(mockSelection.classed('has-bulletins')).toBe(false);
        });

        it('should remove has-bulletins class when bulletins have missing bulletin property', () => {
            const bulletins: BulletinEntity[] = [
                {
                    id: 1,
                    canRead: true,
                    timestampIso: new Date().toISOString(),
                    sourceId: 'source1',
                    groupId: 'group1',
                    timestamp: '12:00:00 UTC',
                    bulletin: null as any // Missing bulletin data
                }
            ];

            service.bulletins(mockSelection, bulletins);

            // Should not add has-bulletins class because bulletin data is missing
            expect(mockSelection.classed('has-bulletins')).toBe(false);
        });

        it('should set appropriate level class based on most severe bulletin', () => {
            const bulletins: BulletinEntity[] = [
                {
                    id: 1,
                    canRead: true,
                    timestampIso: new Date().toISOString(),
                    sourceId: 'source1',
                    groupId: 'group1',
                    timestamp: '12:00:00 UTC',
                    bulletin: {
                        id: 1,
                        nodeAddress: 'localhost',
                        category: 'test',
                        groupId: 'group1',
                        sourceId: 'source1',
                        sourceName: 'Test Source',
                        sourceType: 'COMPONENT',
                        level: 'INFO',
                        message: 'Info message',
                        timestamp: '12:00:00 UTC',
                        timestampIso: new Date().toISOString()
                    }
                },
                {
                    id: 2,
                    canRead: true,
                    timestampIso: new Date().toISOString(),
                    sourceId: 'source1',
                    groupId: 'group1',
                    timestamp: '12:01:00 UTC',
                    bulletin: {
                        id: 2,
                        nodeAddress: 'localhost',
                        category: 'test',
                        groupId: 'group1',
                        sourceId: 'source1',
                        sourceName: 'Test Source',
                        sourceType: 'COMPONENT',
                        level: 'ERROR', // Most severe
                        message: 'Error message',
                        timestamp: '12:01:00 UTC',
                        timestampIso: new Date().toISOString()
                    }
                }
            ];

            service.bulletins(mockSelection, bulletins);

            expect(mockSelection.classed('has-bulletins')).toBe(true);

            // Check that the error level class is applied to the bulletin icon
            const bulletinIcon = mockSelection.select('text.bulletin-icon');
            expect(bulletinIcon.classed('error')).toBe(true);
            expect(bulletinIcon.classed('info')).toBe(false);
        });
    });

    describe('calculateBendPointsForCollisionAvoidance', () => {
        it('should return self-loop bend points when source and destination are the same', () => {
            const componentData = {
                id: 'proc-a',
                position: { x: 100, y: 100 },
                dimensions: { width: 200, height: 100 }
            };

            const bends = service.calculateBendPointsForCollisionAvoidance(componentData, componentData);

            expect(bends).toHaveLength(2);
            expect(bends[0].x).toBeGreaterThan(componentData.position.x + componentData.dimensions.width);
            expect(bends[1].x).toBeGreaterThan(componentData.position.x + componentData.dimensions.width);
        });

        it('should return empty bends when no existing connections between components', () => {
            const sourceData = {
                id: 'proc-a',
                position: { x: 0, y: 0 },
                dimensions: { width: 200, height: 100 }
            };
            const destData = {
                id: 'proc-b',
                position: { x: 400, y: 0 },
                dimensions: { width: 200, height: 100 }
            };

            const bends = service.calculateBendPointsForCollisionAvoidance(sourceData, destData);

            expect(bends).toHaveLength(0);
        });

        it('should exclude specified connection from collision checks', () => {
            const sourceData = {
                id: 'proc-a',
                position: { x: 0, y: 0 },
                dimensions: { width: 200, height: 100 }
            };
            const destData = {
                id: 'proc-b',
                position: { x: 400, y: 0 },
                dimensions: { width: 200, height: 100 }
            };

            const bends = service.calculateBendPointsForCollisionAvoidance(sourceData, destData, 'conn-to-exclude');

            expect(bends).toHaveLength(0);
        });

        it('should add a bend point when an existing straight-line connection exists between the same components', () => {
            const store = TestBed.inject(MockStore);

            const existingConnection = {
                id: 'existing-conn',
                sourceId: 'proc-a',
                sourceGroupId: 'root',
                destinationId: 'proc-b',
                destinationGroupId: 'root',
                bends: [],
                labelIndex: 0
            };

            store.overrideSelector(selectConnections, [existingConnection] as any);
            store.overrideSelector(selectCurrentProcessGroupId, 'root');
            store.refreshState();

            const sourceData = {
                id: 'proc-a',
                position: { x: 0, y: 0 },
                dimensions: { width: 200, height: 100 }
            };
            const destData = {
                id: 'proc-b',
                position: { x: 400, y: 0 },
                dimensions: { width: 200, height: 100 }
            };

            const bends = service.calculateBendPointsForCollisionAvoidance(sourceData, destData);

            expect(bends).toHaveLength(1);
            expect(bends[0]).toEqual(expect.objectContaining({ x: expect.any(Number), y: expect.any(Number) }));
        });

        it('should not add a bend point when existing connection already has bends', () => {
            const store = TestBed.inject(MockStore);

            const existingConnection = {
                id: 'existing-conn',
                sourceId: 'proc-a',
                sourceGroupId: 'root',
                destinationId: 'proc-b',
                destinationGroupId: 'root',
                bends: [{ x: 300, y: 100 }],
                labelIndex: 0
            };

            store.overrideSelector(selectConnections, [existingConnection] as any);
            store.overrideSelector(selectCurrentProcessGroupId, 'root');
            store.refreshState();

            const sourceData = {
                id: 'proc-a',
                position: { x: 0, y: 0 },
                dimensions: { width: 200, height: 100 }
            };
            const destData = {
                id: 'proc-b',
                position: { x: 400, y: 0 },
                dimensions: { width: 200, height: 100 }
            };

            const bends = service.calculateBendPointsForCollisionAvoidance(sourceData, destData);

            expect(bends).toHaveLength(0);
        });

        it('should place bend point offset vertically for horizontal connections', () => {
            const store = TestBed.inject(MockStore);

            const existingConnection = {
                id: 'existing-conn',
                sourceId: 'proc-a',
                sourceGroupId: 'root',
                destinationId: 'proc-b',
                destinationGroupId: 'root',
                bends: [],
                labelIndex: 0
            };

            store.overrideSelector(selectConnections, [existingConnection] as any);
            store.overrideSelector(selectCurrentProcessGroupId, 'root');
            store.refreshState();

            const sourceData = {
                id: 'proc-a',
                position: { x: 0, y: 0 },
                dimensions: { width: 200, height: 100 }
            };
            const destData = {
                id: 'proc-b',
                position: { x: 500, y: 0 },
                dimensions: { width: 200, height: 100 }
            };

            const bends = service.calculateBendPointsForCollisionAvoidance(sourceData, destData);

            expect(bends).toHaveLength(1);
            const midX = (100 + 600) / 2;
            expect(bends[0].x).toBe(midX);
            expect(bends[0].y).not.toBe(50);
        });

        it('should place bend point offset horizontally for vertical connections', () => {
            const store = TestBed.inject(MockStore);

            const existingConnection = {
                id: 'existing-conn',
                sourceId: 'proc-a',
                sourceGroupId: 'root',
                destinationId: 'proc-b',
                destinationGroupId: 'root',
                bends: [],
                labelIndex: 0
            };

            store.overrideSelector(selectConnections, [existingConnection] as any);
            store.overrideSelector(selectCurrentProcessGroupId, 'root');
            store.refreshState();

            const sourceData = {
                id: 'proc-a',
                position: { x: 0, y: 0 },
                dimensions: { width: 200, height: 100 }
            };
            const destData = {
                id: 'proc-b',
                position: { x: 0, y: 500 },
                dimensions: { width: 200, height: 100 }
            };

            const bends = service.calculateBendPointsForCollisionAvoidance(sourceData, destData);

            expect(bends).toHaveLength(1);
            const midY = (50 + 550) / 2;
            expect(bends[0].y).toBe(midY);
            expect(bends[0].x).not.toBe(100);
        });

        it('should detect collision for bidirectional connections (destination to source)', () => {
            const store = TestBed.inject(MockStore);

            const existingConnection = {
                id: 'existing-conn',
                sourceId: 'proc-b',
                sourceGroupId: 'root',
                destinationId: 'proc-a',
                destinationGroupId: 'root',
                bends: [],
                labelIndex: 0
            };

            store.overrideSelector(selectConnections, [existingConnection] as any);
            store.overrideSelector(selectCurrentProcessGroupId, 'root');
            store.refreshState();

            const sourceData = {
                id: 'proc-a',
                position: { x: 0, y: 0 },
                dimensions: { width: 200, height: 100 }
            };
            const destData = {
                id: 'proc-b',
                position: { x: 400, y: 0 },
                dimensions: { width: 200, height: 100 }
            };

            const bends = service.calculateBendPointsForCollisionAvoidance(sourceData, destData);

            expect(bends).toHaveLength(1);
        });

        it('should exclude a specific connection by ID during collision check', () => {
            const store = TestBed.inject(MockStore);

            const existingConnection = {
                id: 'conn-being-updated',
                sourceId: 'proc-a',
                sourceGroupId: 'root',
                destinationId: 'proc-b',
                destinationGroupId: 'root',
                bends: [],
                labelIndex: 0
            };

            store.overrideSelector(selectConnections, [existingConnection] as any);
            store.overrideSelector(selectCurrentProcessGroupId, 'root');
            store.refreshState();

            const sourceData = {
                id: 'proc-a',
                position: { x: 0, y: 0 },
                dimensions: { width: 200, height: 100 }
            };
            const destData = {
                id: 'proc-b',
                position: { x: 400, y: 0 },
                dimensions: { width: 200, height: 100 }
            };

            const bends = service.calculateBendPointsForCollisionAvoidance(sourceData, destData, 'conn-being-updated');

            expect(bends).toHaveLength(0);
        });

        it('should avoid colliding with existing bend points when placing new bend', () => {
            const store = TestBed.inject(MockStore);

            const midX = (100 + 500) / 2;
            const midY = 50;

            const connections = [
                {
                    id: 'straight-conn',
                    sourceId: 'proc-a',
                    sourceGroupId: 'root',
                    destinationId: 'proc-b',
                    destinationGroupId: 'root',
                    bends: [],
                    labelIndex: 0
                },
                {
                    id: 'bent-conn',
                    sourceId: 'proc-a',
                    sourceGroupId: 'root',
                    destinationId: 'proc-b',
                    destinationGroupId: 'root',
                    bends: [{ x: midX, y: midY - 75 }],
                    labelIndex: 0
                }
            ];

            store.overrideSelector(selectConnections, connections as any);
            store.overrideSelector(selectCurrentProcessGroupId, 'root');
            store.refreshState();

            const sourceData = {
                id: 'proc-a',
                position: { x: 0, y: 0 },
                dimensions: { width: 200, height: 100 }
            };
            const destData = {
                id: 'proc-b',
                position: { x: 400, y: 0 },
                dimensions: { width: 200, height: 100 }
            };

            const bends = service.calculateBendPointsForCollisionAvoidance(sourceData, destData);

            expect(bends).toHaveLength(1);
            const existingBendY = midY - 75;
            expect(Math.abs(bends[0].y - existingBendY) > 25 || Math.abs(bends[0].x - midX) > 100).toBe(true);
        });
    });

    describe('calculateBendPointsForCollisionAvoidanceByIds', () => {
        afterEach(() => {
            document.querySelectorAll('[id^="id-"]').forEach((el) => el.remove());
        });

        function createDomComponent(
            id: string,
            position: { x: number; y: number },
            dimensions: { width: number; height: number }
        ): void {
            const el = document.createElementNS('http://www.w3.org/2000/svg', 'g');
            el.setAttribute('id', 'id-' + id);
            document.body.appendChild(el);
            d3.select(el).datum({ id, position, dimensions });
        }

        it('should return empty array when source element is not in the DOM', () => {
            createDomComponent('proc-b', { x: 400, y: 0 }, { width: 200, height: 100 });

            const bends = service.calculateBendPointsForCollisionAvoidanceByIds('missing-id', 'proc-b');

            expect(bends).toHaveLength(0);
        });

        it('should return empty array when destination element is not in the DOM', () => {
            createDomComponent('proc-a', { x: 0, y: 0 }, { width: 200, height: 100 });

            const bends = service.calculateBendPointsForCollisionAvoidanceByIds('proc-a', 'missing-id');

            expect(bends).toHaveLength(0);
        });

        it('should delegate to calculateBendPointsForCollisionAvoidance with resolved data', () => {
            createDomComponent('proc-a', { x: 0, y: 0 }, { width: 200, height: 100 });
            createDomComponent('proc-b', { x: 400, y: 0 }, { width: 200, height: 100 });

            const spy = vi.spyOn(service, 'calculateBendPointsForCollisionAvoidance');

            service.calculateBendPointsForCollisionAvoidanceByIds('proc-a', 'proc-b', 'conn-exclude');

            expect(spy).toHaveBeenCalledWith(
                { id: 'proc-a', position: { x: 0, y: 0 }, dimensions: { width: 200, height: 100 } },
                { id: 'proc-b', position: { x: 400, y: 0 }, dimensions: { width: 200, height: 100 } },
                'conn-exclude'
            );
        });
    });

    // These resolve a connection endpoint to the component as it is rendered in the group currently
    // being viewed: a port inside a child group resolves to that group, since that is what the canvas
    // draws and what the user can select. "View Connections" matches on the result, so every component
    // type it offers relies on these.
    describe('connection endpoint resolution', () => {
        const GROUP_ID = 'group-being-viewed';
        const CHILD_GROUP_ID = 'child-group';
        const PARENT_GROUP_ID = 'parent-group';

        function viewing(groupId: string): void {
            const store = TestBed.inject(MockStore);
            store.overrideSelector(selectCurrentProcessGroupId, groupId);
            store.refreshState();
        }

        function connection(
            sourceId: string,
            sourceGroupId: string,
            destinationId: string,
            destinationGroupId: string
        ): any {
            return { id: 'conn', sourceId, sourceGroupId, destinationId, destinationGroupId };
        }

        it('resolves a component in the group being viewed to the component itself', () => {
            viewing(GROUP_ID);

            // a processor wired to a funnel, both drawn in the group being viewed
            const conn = connection('proc-a', GROUP_ID, 'funnel-a', GROUP_ID);

            expect(service.getConnectionSourceComponentId(conn)).toBe('proc-a');
            expect(service.getConnectionDestinationComponentId(conn)).toBe('funnel-a');
        });

        it('resolves a port inside a child group to that child group', () => {
            viewing(GROUP_ID);

            // a processor in the group being viewed feeding an Input Port of a child group, and an
            // Output Port of that same child group feeding back in
            const into = connection('proc-a', GROUP_ID, 'inner-input-port', CHILD_GROUP_ID);
            const outOf = connection('inner-output-port', CHILD_GROUP_ID, 'proc-a', GROUP_ID);

            expect(service.getConnectionDestinationComponentId(into)).toBe(CHILD_GROUP_ID);
            expect(service.getConnectionSourceComponentId(outOf)).toBe(CHILD_GROUP_ID);
        });

        it('resolves a port of the group being viewed to the port when the parent group is searched', () => {
            // an Input Port's upstream connections are defined in the parent group, so that is the
            // group whose flow gets searched — but the endpoint is still reported as belonging to the
            // group being viewed, which is what makes it resolve to the port rather than to the group
            viewing(GROUP_ID);

            const upstreamOfInputPort = connection('parent-proc', PARENT_GROUP_ID, 'input-port', GROUP_ID);
            const downstreamOfOutputPort = connection('output-port', GROUP_ID, 'parent-proc', PARENT_GROUP_ID);

            expect(service.getConnectionDestinationComponentId(upstreamOfInputPort)).toBe('input-port');
            expect(service.getConnectionSourceComponentId(downstreamOfOutputPort)).toBe('output-port');
        });

        it('resolves both ends of a self loop to the same component', () => {
            viewing(GROUP_ID);

            const retry = connection('proc-a', GROUP_ID, 'proc-a', GROUP_ID);

            expect(service.getConnectionSourceComponentId(retry)).toBe('proc-a');
            expect(service.getConnectionDestinationComponentId(retry)).toBe('proc-a');
        });
    });
});
