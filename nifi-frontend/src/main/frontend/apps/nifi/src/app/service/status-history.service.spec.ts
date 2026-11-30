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
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { provideHttpClient } from '@angular/common/http';
import { ComponentType } from '@nifi/shared';
import { StatusHistoryService } from './status-history.service';
import { Client } from './client.service';

describe('StatusHistoryService', () => {
    function setup() {
        TestBed.configureTestingModule({
            providers: [
                StatusHistoryService,
                provideHttpClient(),
                provideHttpClientTesting(),
                { provide: Client, useValue: {} }
            ]
        });

        return {
            service: TestBed.inject(StatusHistoryService),
            httpTesting: TestBed.inject(HttpTestingController)
        };
    }

    afterEach(() => {
        TestBed.inject(HttpTestingController).verify();
    });

    describe('getComponentStatusHistory', () => {
        it.each([
            [ComponentType.Processor, 'processors'],
            [ComponentType.ProcessGroup, 'process-groups'],
            [ComponentType.Connection, 'connections'],
            [ComponentType.RemoteProcessGroup, 'remote-process-groups']
        ])('requests the flow endpoint for %s', (componentType, path) => {
            const { service, httpTesting } = setup();

            service.getComponentStatusHistory(componentType, 'comp-1').subscribe();

            httpTesting.expectOne(`../nifi-api/flow/${path}/comp-1/status/history`).flush({});
        });
    });

    describe('getConnectorComponentStatusHistory', () => {
        it.each([
            [ComponentType.Processor, 'processors'],
            [ComponentType.ProcessGroup, 'process-groups'],
            [ComponentType.Connection, 'connections'],
            [ComponentType.RemoteProcessGroup, 'remote-process-groups']
        ])('requests the Connector endpoint for %s', (componentType, path) => {
            const { service, httpTesting } = setup();

            service.getConnectorComponentStatusHistory('connector-1', componentType, 'comp-1').subscribe();

            httpTesting.expectOne(`../nifi-api/connectors/connector-1/${path}/comp-1/status/history`).flush({});
        });

        it('rejects a path segment that would traverse the API path', () => {
            const { service, httpTesting } = setup();
            const next = vi.fn();
            const error = vi.fn();

            service
                .getConnectorComponentStatusHistory('connector-1', ComponentType.Processor, '../controller')
                .subscribe({ next, error });

            httpTesting.expectNone(() => true);
            expect(next).not.toHaveBeenCalled();
            expect(error).toHaveBeenCalled();
        });
    });
});
