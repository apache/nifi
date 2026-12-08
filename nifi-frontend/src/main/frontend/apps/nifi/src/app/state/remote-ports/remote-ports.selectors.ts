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

import { createFeatureSelector, createSelector } from '@ngrx/store';
import { RemotePort, remotePortsFeatureKey, RemotePortsState } from './index';

export const selectRemotePortsState = createFeatureSelector<RemotePortsState>(remotePortsFeatureKey);

export const selectRemotePorts = createSelector(selectRemotePortsState, (state) => state.ports);

export const selectRemotePortsRpg = createSelector(selectRemotePortsState, (state) => state.rpg);

export const selectRemotePortsSaving = createSelector(selectRemotePortsState, (state) => state.saving);

export const selectRemotePortsLoadedTimestamp = createSelector(
    selectRemotePortsState,
    (state) => state.loadedTimestamp
);

export const selectRemotePortsStatus = createSelector(selectRemotePortsState, (state) => state.status);

export const selectRemotePort = (portId: string) =>
    createSelector(selectRemotePorts, (ports: RemotePort[]) => ports.find((port) => port.id === portId) ?? null);
