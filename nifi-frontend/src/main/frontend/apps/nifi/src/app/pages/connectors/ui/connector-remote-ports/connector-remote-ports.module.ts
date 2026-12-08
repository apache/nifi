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

import { NgModule } from '@angular/core';
import { CommonModule } from '@angular/common';
import { RouterModule, Routes } from '@angular/router';
import { StoreModule } from '@ngrx/store';
import { EffectsModule } from '@ngrx/effects';
import { MatButtonModule } from '@angular/material/button';
import { NgxSkeletonLoaderModule } from 'ngx-skeleton-loader';
import { Navigation } from '../../../../ui/common/navigation/navigation.component';
import { ContextErrorBanner } from '../../../../ui/common/context-error-banner/context-error-banner.component';
import { RemotePortTable } from '../../../../ui/common/remote-port-table/remote-port-table.component';
import { remotePortsFeatureKey } from '../../../../state/remote-ports';
import { remotePortsReducer } from '../../../../state/remote-ports/remote-ports.reducer';
import { RemotePortsEffects } from '../../../../state/remote-ports/remote-ports.effects';
import { ConnectorRemotePortsEffects } from '../../state/connector-remote-ports/connector-remote-ports.effects';
import { ConnectorRemotePortsComponent } from './connector-remote-ports.component';

const routes: Routes = [
    {
        path: '',
        component: ConnectorRemotePortsComponent,
        children: [
            {
                path: ':portId',
                component: ConnectorRemotePortsComponent,
                children: [{ path: 'edit', component: ConnectorRemotePortsComponent }]
            }
        ]
    }
];

@NgModule({
    declarations: [ConnectorRemotePortsComponent],
    imports: [
        CommonModule,
        RouterModule.forChild(routes),
        StoreModule.forFeature(remotePortsFeatureKey, remotePortsReducer),
        EffectsModule.forFeature(RemotePortsEffects, ConnectorRemotePortsEffects),
        MatButtonModule,
        NgxSkeletonLoaderModule,
        Navigation,
        ContextErrorBanner,
        RemotePortTable
    ]
})
export class ConnectorRemotePortsModule {}
