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

import { Component, computed, input, ChangeDetectionStrategy } from '@angular/core';
import { NgTemplateOutlet } from '@angular/common';
import { ConnectorEntity } from '../../types';
import { StatusBadge } from '../status-badge/status-badge.component';
import { getConnectorStateVariant } from '../../utils/connector-permissions.utils';

@Component({
    selector: 'connector-detail-header',
    standalone: true,
    imports: [NgTemplateOutlet, StatusBadge],
    templateUrl: './connector-detail-header.component.html',
    changeDetection: ChangeDetectionStrategy.Eager,
    styleUrls: ['./connector-detail-header.component.scss']
})
export class ConnectorDetailHeader {
    connector = input.required<ConnectorEntity>();
    condensed = input<boolean>(false);

    simpleType = computed(() => {
        const type = this.connector().component.type || '';
        const parts = type.split('.');
        return parts[parts.length - 1];
    });

    /**
     * Computed signal that checks if the connector has unapplied edits.
     */
    hasUnappliedEdits = computed(() => {
        const action = this.connector().component.availableActions?.find(
            (a) => a.name === 'DISCARD_WORKING_CONFIGURATION'
        );
        return action?.allowed ?? false;
    });

    protected readonly getStateVariant = getConnectorStateVariant;
}
