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

import { ConnectionManager } from './connection-manager.service';
import { CanvasState } from '../../state';
import { flowFeatureKey } from '../../state/flow';
import * as fromFlow from '../../state/flow/flow.reducer';
import { transformFeatureKey } from '../../state/transform';
import * as fromTransform from '../../state/transform/transform.reducer';
import { provideMockStore } from '@ngrx/store/testing';
import { selectFlowState } from '../../state/flow/flow.selectors';
import { selectTransform } from '../../state/transform/transform.selectors';
import { controllerServicesFeatureKey } from '../../state/controller-services';
import * as fromControllerServices from '../../state/controller-services/controller-services.reducer';
import { selectCurrentUser } from '../../../../state/current-user/current-user.selectors';
import * as fromUser from '../../../../state/current-user/current-user.reducer';
import { parameterFeatureKey } from '../../state/parameter';
import * as fromParameter from '../../state/parameter/parameter.reducer';
import { selectFlowConfiguration } from '../../../../state/flow-configuration/flow-configuration.selectors';
import * as fromFlowConfiguration from '../../../../state/flow-configuration/flow-configuration.reducer';
import { ClusterConnectionService } from '../../../../service/cluster-connection.service';
import { flowAnalysisFeatureKey } from '../../state/flow-analysis';
import * as fromFlowAnalysis from '../../state/flow-analysis/flow-analysis.reducer';
import { processGroupDrainFeatureKey } from '../../state/process-group-drain';
import * as fromProcessGroupDrain from '../../state/process-group-drain/process-group-drain.reducer';

describe('ConnectionManager', () => {
    let service: ConnectionManager;

    beforeEach(() => {
        const initialState: CanvasState = {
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
                    initialState,
                    selectors: [
                        {
                            selector: selectFlowState,
                            value: initialState[flowFeatureKey]
                        },
                        {
                            selector: selectTransform,
                            value: initialState[transformFeatureKey]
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
                }),
                {
                    provide: ClusterConnectionService,
                    useValue: {
                        isDisconnectionAcknowledged: vi.fn()
                    }
                }
            ]
        });
        service = TestBed.inject(ConnectionManager);
    });

    it('should be created', () => {
        expect(service).toBeTruthy();
    });

    describe('isRetryConfigured', () => {
        it('should return true when retriedRelationships exist and have length > 0', () => {
            const connection = {
                retriedRelationships: ['failure', 'retry']
            };

            // Access private method via bracket notation for testing
            const result = (service as any).isRetryConfigured(connection);

            expect(result).toBe(true);
        });

        it('should return false when retriedRelationships is null', () => {
            const connection = {
                retriedRelationships: null
            };

            const result = (service as any).isRetryConfigured(connection);

            expect(result).toBe(false);
        });

        it('should return false when retriedRelationships is undefined', () => {
            const connection = {
                retriedRelationships: undefined
            };

            const result = (service as any).isRetryConfigured(connection);

            expect(result).toBe(false);
        });

        it('should return false when retriedRelationships is empty array', () => {
            const connection = {
                retriedRelationships: []
            };

            const result = (service as any).isRetryConfigured(connection);

            expect(result).toBe(false);
        });

        it('should return true when retriedRelationships has one relationship', () => {
            const connection = {
                retriedRelationships: ['failure']
            };

            const result = (service as any).isRetryConfigured(connection);

            expect(result).toBe(true);
        });
    });

    describe('isExpirationConfigured', () => {
        it('should return true when expiration is a positive integer duration', () => {
            const connection = { flowFileExpiration: '30 sec' };

            const result = (service as any).isExpirationConfigured(connection);

            expect(result).toBe(true);
        });

        it('should return false when expiration is zero', () => {
            const connection = { flowFileExpiration: '0 sec' };

            const result = (service as any).isExpirationConfigured(connection);

            expect(result).toBe(false);
        });

        it('should return true when expiration is a decimal with leading number greater than zero', () => {
            const connection = { flowFileExpiration: '1.5 sec' };

            const result = (service as any).isExpirationConfigured(connection);

            expect(result).toBe(true);
        });

        it('should return true when expiration is a decimal with leading zero', () => {
            const connection = { flowFileExpiration: '0.5 sec' };

            const result = (service as any).isExpirationConfigured(connection);

            expect(result).toBe(true);
        });

        it('should return true when expiration is a decimal without leading integer', () => {
            const connection = { flowFileExpiration: '.5 sec' };

            const result = (service as any).isExpirationConfigured(connection);

            expect(result).toBe(true);
        });

        it('should return false when flowFileExpiration is null', () => {
            const connection = { flowFileExpiration: null };

            const result = (service as any).isExpirationConfigured(connection);

            expect(result).toBe(false);
        });

        it('should return false when flowFileExpiration is undefined', () => {
            const connection = { flowFileExpiration: undefined };

            const result = (service as any).isExpirationConfigured(connection);

            expect(result).toBe(false);
        });

        it('should return false when expiration has no numeric value', () => {
            const connection = { flowFileExpiration: 'sec' };

            const result = (service as any).isExpirationConfigured(connection);

            expect(result).toBe(false);
        });

        it('should return true when expiration is a large integer duration', () => {
            const connection = { flowFileExpiration: '3600 sec' };

            const result = (service as any).isExpirationConfigured(connection);

            expect(result).toBe(true);
        });

        it('should return false when expiration is zero decimal', () => {
            const connection = { flowFileExpiration: '0.0 sec' };

            const result = (service as any).isExpirationConfigured(connection);

            expect(result).toBe(false);
        });
    });
    describe('isAtBackPressure', () => {
        it('should return true when only count threshold is configured and reaches 100%', () => {
            const connection = {
                status: {
                    aggregateSnapshot: {
                        percentUseCount: 100
                    }
                }
            };

            const result = (service as any).isAtBackPressure(connection);

            expect(result).toBe(true);
        });

        it('should return true when only bytes threshold is configured and reaches 100%', () => {
            const connection = {
                status: {
                    aggregateSnapshot: {
                        percentUseBytes: 100
                    }
                }
            };

            const result = (service as any).isAtBackPressure(connection);

            expect(result).toBe(true);
        });

        it('should return false when only count threshold is configured and is below 100%', () => {
            const connection = {
                status: {
                    aggregateSnapshot: {
                        percentUseCount: 50
                    }
                }
            };

            const result = (service as any).isAtBackPressure(connection);

            expect(result).toBe(false);
        });

        it('should return false when only bytes threshold is configured and is below 100%', () => {
            const connection = {
                status: {
                    aggregateSnapshot: {
                        percentUseBytes: 50
                    }
                }
            };

            const result = (service as any).isAtBackPressure(connection);

            expect(result).toBe(false);
        });

        it('should return false when neither threshold is configured', () => {
            const connection = {
                status: {
                    aggregateSnapshot: {}
                }
            };

            const result = (service as any).isAtBackPressure(connection);

            expect(result).toBe(false);
        });

        it('should return true when both thresholds are configured and either reaches >= 100%', () => {
            const connection = {
                status: {
                    aggregateSnapshot: {
                        percentUseCount: 25,
                        percentUseBytes: 105
                    }
                }
            };

            const result = (service as any).isAtBackPressure(connection);

            expect(result).toBe(true);
        });
    });

    describe('back pressure tooltips', () => {
        it('should report estimated time to back pressure as now when only count threshold is configured at 100%', () => {
            const connection = {
                permissions: { canRead: true },
                component: { backPressureObjectThreshold: 10 },
                status: {
                    aggregateSnapshot: {
                        percentUseCount: 100,
                        predictions: {
                            predictedPercentCount: 100,
                            predictedMillisUntilCountBackpressure: 0,
                            predictionIntervalSeconds: 300
                        }
                    }
                }
            };

            const lines: string[] = (service as any).getBackPressureCountTip(connection);

            expect(lines).toContain('Estimated time to back pressure: now');
        });

        it('should report estimated time to back pressure as now when only bytes threshold is configured at 100%', () => {
            const connection = {
                permissions: { canRead: true },
                component: { backPressureDataSizeThreshold: '1 GB' },
                status: {
                    aggregateSnapshot: {
                        percentUseBytes: 100,
                        predictions: {
                            predictedPercentBytes: 100,
                            predictedMillisUntilBytesBackpressure: 0,
                            predictionIntervalSeconds: 300
                        }
                    }
                }
            };

            const lines: string[] = (service as any).getBackPressureSizeTip(connection);

            expect(lines).toContain('Estimated time to back pressure: now');
        });
    });
});
