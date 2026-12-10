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

import { createAction, props } from '@ngrx/store';
import {
    ConfigureRemotePortFailure,
    ConfigureRemotePortRequest,
    ConfigureRemotePortSuccess,
    LoadRemotePortsRequest,
    LoadRemotePortsResponse,
    RemotePortsFailure,
    RemoteProcessGroupLoaded,
    UpdateRemotePortRunStatusRequest,
    UpdateRemotePortRunStatusSuccess
} from './index';

export const loadRemotePorts = createAction(
    '[Remote Ports] Load Remote Ports',
    props<{ request: LoadRemotePortsRequest }>()
);

export const remoteProcessGroupLoaded = createAction(
    '[Remote Ports] Remote Process Group Loaded',
    props<{ response: RemoteProcessGroupLoaded }>()
);

export const loadRemotePortsSuccess = createAction(
    '[Remote Ports] Load Remote Ports Success',
    props<{ response: LoadRemotePortsResponse }>()
);

export const loadRemotePortsFailure = createAction(
    '[Remote Ports] Load Remote Ports Failure',
    props<{ failure: RemotePortsFailure }>()
);

export const configureRemotePort = createAction(
    '[Remote Ports] Configure Remote Port',
    props<{ request: ConfigureRemotePortRequest }>()
);

export const configureRemotePortSuccess = createAction(
    '[Remote Ports] Configure Remote Port Success',
    props<{ response: ConfigureRemotePortSuccess }>()
);

export const configureRemotePortFailure = createAction(
    '[Remote Ports] Configure Remote Port Failure',
    props<{ failure: ConfigureRemotePortFailure }>()
);

export const updateRemotePortRunStatus = createAction(
    '[Remote Ports] Update Remote Port Run Status',
    props<{ request: UpdateRemotePortRunStatusRequest }>()
);

export const updateRemotePortRunStatusSuccess = createAction(
    '[Remote Ports] Update Remote Port Run Status Success',
    props<{ response: UpdateRemotePortRunStatusSuccess }>()
);

export const updateRemotePortRunStatusFailure = createAction(
    '[Remote Ports] Update Remote Port Run Status Failure',
    props<{ failure: RemotePortsFailure }>()
);

export const resetRemotePortsState = createAction('[Remote Ports] Reset State');
