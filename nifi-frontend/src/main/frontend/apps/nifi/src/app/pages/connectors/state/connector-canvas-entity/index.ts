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

import { ConnectorEntity } from '@nifi/shared';

export const connectorCanvasEntityFeatureKey = 'connectorCanvasEntity';

/**
 * How often pages outside the canvas reload the connector entity so a Troubleshooting exit is noticed.
 */
export const CONNECTOR_ENTITY_POLL_MS = 15_000;

export interface ConnectorCanvasEntityState {
    connectorEntity: ConnectorEntity | null;
    loadingStatus: 'pending' | 'loading' | 'success' | 'error';
    saving: boolean;
    error: string | null;
}

export const initialConnectorCanvasEntityState: ConnectorCanvasEntityState = {
    connectorEntity: null,
    loadingStatus: 'pending',
    saving: false,
    error: null
};
