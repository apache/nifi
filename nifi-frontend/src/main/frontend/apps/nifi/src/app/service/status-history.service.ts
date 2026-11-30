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

import { Injectable, inject } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { defer } from 'rxjs';
import { ComponentType, safeApiPath } from '@nifi/shared';
import { Client } from './client.service';

@Injectable({ providedIn: 'root' })
export class StatusHistoryService {
    private httpClient = inject(HttpClient);
    private client = inject(Client);

    private static readonly API: string = '../nifi-api';

    private getComponentPath(componentType: ComponentType): string {
        switch (componentType) {
            case ComponentType.Processor:
                return 'processors';
            case ComponentType.ProcessGroup:
                return 'process-groups';
            case ComponentType.Connection:
                return 'connections';
            case ComponentType.RemoteProcessGroup:
                return 'remote-process-groups';
            default:
                return 'processors';
        }
    }

    getComponentStatusHistory(componentType: ComponentType, componentId: string) {
        const componentPath = this.getComponentPath(componentType);
        return this.httpClient.get(
            `${StatusHistoryService.API}/flow/${componentPath}/${encodeURIComponent(componentId)}/status/history`
        );
    }

    getConnectorComponentStatusHistory(connectorId: string, componentType: ComponentType, componentId: string) {
        return defer(() => {
            const componentPath = this.getComponentPath(componentType);
            return this.httpClient.get(
                `${StatusHistoryService.API}/connectors/${safeApiPath(connectorId)}` +
                    `/${componentPath}/${safeApiPath(componentId)}/status/history`
            );
        });
    }

    getNodeStatusHistory() {
        return this.httpClient.get(`${StatusHistoryService.API}/controller/status/history`);
    }
}
