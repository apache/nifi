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
import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { firstValueFrom } from 'rxjs';
import { ComponentType, UnsafeApiPathError } from '@nifi/shared';
import { RemoteProcessGroupPortService, UpdateRemotePortBody } from './remote-process-group-port.service';

describe('RemoteProcessGroupPortService', () => {
    const API = '../nifi-api/remote-process-groups';

    function createUpdateBody(): UpdateRemotePortBody {
        return {
            revision: { version: 3, clientId: 'client-1' },
            disconnectedNodeAcknowledged: false,
            remoteProcessGroupPort: {
                id: 'port-1',
                concurrentlySchedulableTaskCount: 2,
                useCompression: true,
                batchSettings: { count: 5, size: '1 MB', duration: '1 sec' }
            }
        };
    }

    function setup() {
        TestBed.configureTestingModule({
            providers: [RemoteProcessGroupPortService, provideHttpClient(), provideHttpClientTesting()]
        });

        const service = TestBed.inject(RemoteProcessGroupPortService);
        const httpTesting = TestBed.inject(HttpTestingController);

        return { service, httpTesting };
    }

    afterEach(() => {
        TestBed.inject(HttpTestingController).verify();
    });

    it('should get the remote process group', async () => {
        const { service, httpTesting } = setup();

        const response = firstValueFrom(service.getRemoteProcessGroup('rpg-1'));

        const request = httpTesting.expectOne(`${API}/rpg-1`);
        expect(request.request.method).toBe('GET');
        request.flush({ id: 'rpg-1' });

        await expect(response).resolves.toEqual({ id: 'rpg-1' });
    });

    it('should update an input port and set the group id from the remote process group id', async () => {
        const { service, httpTesting } = setup();
        const body = createUpdateBody();

        const response = firstValueFrom(service.updateRemotePort('rpg-1', ComponentType.InputPort, 'port-1', body));

        const request = httpTesting.expectOne(`${API}/rpg-1/input-ports/port-1`);
        expect(request.request.method).toBe('PUT');
        expect(request.request.body).toEqual({
            ...body,
            remoteProcessGroupPort: { ...body.remoteProcessGroupPort, groupId: 'rpg-1' }
        });
        request.flush({ revision: { version: 4 } });

        await expect(response).resolves.toEqual({ revision: { version: 4 } });
    });

    it('should update an output port', async () => {
        const { service, httpTesting } = setup();

        const response = firstValueFrom(
            service.updateRemotePort('rpg-1', ComponentType.OutputPort, 'port-1', createUpdateBody())
        );

        const request = httpTesting.expectOne(`${API}/rpg-1/output-ports/port-1`);
        expect(request.request.method).toBe('PUT');
        request.flush({ revision: { version: 4 } });

        await response;
    });

    it('should update the run status of a remote port', async () => {
        const { service, httpTesting } = setup();
        const body = {
            revision: { version: 3, clientId: 'client-1' },
            disconnectedNodeAcknowledged: true,
            state: 'TRANSMITTING' as const
        };

        const response = firstValueFrom(
            service.updateRemotePortRunStatus('rpg-1', ComponentType.OutputPort, 'port-1', body)
        );

        const request = httpTesting.expectOne(`${API}/rpg-1/output-ports/port-1/run-status`);
        expect(request.request.method).toBe('PUT');
        expect(request.request.body).toEqual(body);
        request.flush({ revision: { version: 4 } });

        await response;
    });

    it('should encode identifiers in the path', async () => {
        const { service, httpTesting } = setup();

        const response = firstValueFrom(service.getRemoteProcessGroup('rpg 1'));

        httpTesting.expectOne(`${API}/rpg%201`).flush({ id: 'rpg 1' });

        await response;
    });

    it.each(['../x', '%2e%2e', 'a/b'])(
        'should reject the unsafe identifier %s without sending a request',
        async (unsafe) => {
            const { service, httpTesting } = setup();

            await expect(firstValueFrom(service.getRemoteProcessGroup(unsafe))).rejects.toBeInstanceOf(
                UnsafeApiPathError
            );
            await expect(
                firstValueFrom(service.updateRemotePort('rpg-1', ComponentType.InputPort, unsafe, createUpdateBody()))
            ).rejects.toBeInstanceOf(UnsafeApiPathError);
            await expect(
                firstValueFrom(
                    service.updateRemotePortRunStatus(unsafe, ComponentType.InputPort, 'port-1', {
                        revision: { version: 1 },
                        disconnectedNodeAcknowledged: false,
                        state: 'STOPPED'
                    })
                )
            ).rejects.toBeInstanceOf(UnsafeApiPathError);

            httpTesting.expectNone(() => true);
        }
    );
});
