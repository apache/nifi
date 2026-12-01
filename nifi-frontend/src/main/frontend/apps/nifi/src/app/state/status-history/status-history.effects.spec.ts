/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { TestBed } from '@angular/core/testing';
import { provideMockActions } from '@ngrx/effects/testing';
import { Action } from '@ngrx/store';
import { MockStore, provideMockStore } from '@ngrx/store/testing';
import { MatDialog } from '@angular/material/dialog';
import { firstValueFrom, Observable, of } from 'rxjs';
import { ComponentType } from '@nifi/shared';
import { StatusHistoryEffects } from './status-history.effects';
import * as StatusHistoryActions from './status-history.actions';
import { StatusHistoryEntity, StatusHistoryRequest } from './index';
import { StatusHistoryService } from '../../service/status-history.service';
import { ErrorHelper } from '../../service/error-helper.service';

describe('StatusHistoryEffects', () => {
    const statusHistoryEntity: StatusHistoryEntity = {
        canRead: true,
        statusHistory: {
            aggregateSnapshots: [],
            componentDetails: { 'Group Id': 'pg-1', Id: 'proc-1', Name: 'Processor', Type: ComponentType.Processor },
            fieldDescriptors: [],
            generated: '2026-01-01 10:00:00 UTC'
        }
    };
    const expectedResponse = { statusHistory: statusHistoryEntity };

    function request(overrides: Partial<StatusHistoryRequest> = {}): StatusHistoryRequest {
        return {
            source: 'canvas',
            componentType: ComponentType.Processor,
            componentId: 'proc-1',
            ...overrides
        };
    }

    async function setup() {
        let actions$: Observable<Action>;
        const statusHistoryService = {
            getComponentStatusHistory: vi.fn().mockReturnValue(of(statusHistoryEntity)),
            getConnectorComponentStatusHistory: vi.fn().mockReturnValue(of(statusHistoryEntity))
        };

        await TestBed.configureTestingModule({
            providers: [
                StatusHistoryEffects,
                provideMockActions(() => actions$),
                provideMockStore({ initialState: {} }),
                { provide: StatusHistoryService, useValue: statusHistoryService },
                { provide: MatDialog, useValue: { open: vi.fn() } },
                { provide: ErrorHelper, useValue: {} }
            ]
        }).compileComponents();

        TestBed.inject(MockStore);

        return {
            effects: TestBed.inject(StatusHistoryEffects),
            statusHistoryService,
            actions$: (stream: Observable<Action>) => {
                actions$ = stream;
            }
        };
    }

    describe('getStatusHistoryAndOpenDialog$', () => {
        it('loads the flow status history of a component', async () => {
            const { effects, actions$, statusHistoryService } = await setup();
            const flowRequest = request();
            actions$(of(StatusHistoryActions.getStatusHistoryAndOpenDialog({ request: flowRequest })));

            const result = await firstValueFrom(effects.getStatusHistoryAndOpenDialog$);

            expect(statusHistoryService.getComponentStatusHistory).toHaveBeenCalledWith(
                ComponentType.Processor,
                'proc-1'
            );
            expect(statusHistoryService.getConnectorComponentStatusHistory).not.toHaveBeenCalled();
            expect(result).toEqual(
                StatusHistoryActions.loadStatusHistorySuccess({ request: flowRequest, response: expectedResponse })
            );
        });

        it('loads the status history of a Connector component through the Connector endpoint', async () => {
            const { effects, actions$, statusHistoryService } = await setup();
            const connectorRequest = request({ source: 'connector-canvas', connectorId: 'connector-1' });
            actions$(of(StatusHistoryActions.getStatusHistoryAndOpenDialog({ request: connectorRequest })));

            const result = await firstValueFrom(effects.getStatusHistoryAndOpenDialog$);

            expect(statusHistoryService.getConnectorComponentStatusHistory).toHaveBeenCalledWith(
                'connector-1',
                ComponentType.Processor,
                'proc-1'
            );
            expect(statusHistoryService.getComponentStatusHistory).not.toHaveBeenCalled();
            expect(result).toEqual(
                StatusHistoryActions.loadStatusHistorySuccess({ request: connectorRequest, response: expectedResponse })
            );
        });
    });

    describe('reloadComponentStatusHistory$', () => {
        it('reloads the flow status history of a component', async () => {
            const { effects, actions$, statusHistoryService } = await setup();
            actions$(of(StatusHistoryActions.reloadStatusHistory({ request: request() })));

            const result = await firstValueFrom(effects.reloadComponentStatusHistory$);

            expect(statusHistoryService.getComponentStatusHistory).toHaveBeenCalledWith(
                ComponentType.Processor,
                'proc-1'
            );
            expect(result).toEqual(StatusHistoryActions.reloadStatusHistorySuccess({ response: expectedResponse }));
        });

        it('reloads the status history of a Connector component through the Connector endpoint', async () => {
            const { effects, actions$, statusHistoryService } = await setup();
            actions$(
                of(
                    StatusHistoryActions.reloadStatusHistory({
                        request: request({ source: 'connector-canvas', connectorId: 'connector-1' })
                    })
                )
            );

            const result = await firstValueFrom(effects.reloadComponentStatusHistory$);

            expect(statusHistoryService.getConnectorComponentStatusHistory).toHaveBeenCalledWith(
                'connector-1',
                ComponentType.Processor,
                'proc-1'
            );
            expect(statusHistoryService.getComponentStatusHistory).not.toHaveBeenCalled();
            expect(result).toEqual(StatusHistoryActions.reloadStatusHistorySuccess({ response: expectedResponse }));
        });
    });
});
