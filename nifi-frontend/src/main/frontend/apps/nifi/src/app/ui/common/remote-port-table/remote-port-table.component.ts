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

import { Component, EventEmitter, Input, Output, inject, ChangeDetectionStrategy } from '@angular/core';
import { MatButtonModule } from '@angular/material/button';
import { MatTableDataSource, MatTableModule } from '@angular/material/table';
import { MatSortModule, Sort } from '@angular/material/sort';
import { MatMenu, MatMenuItem, MatMenuTrigger } from '@angular/material/menu';
import { ComponentType, NifiTooltipDirective, NiFiCommon, TextTip } from '@nifi/shared';
import { isRemotePortConfigurable, RemotePort } from '../../../state/remote-ports';

export type RemotePortSortColumn =
    | 'name'
    | 'type'
    | 'transmitting'
    | 'tasks'
    | 'count'
    | 'size'
    | 'duration'
    | 'compression';

/**
 * Lists the remote input and output ports of a Remote Process Group. The table only emits intent; the hosting page
 * decides what selecting, configuring, or toggling transmission does.
 */
@Component({
    selector: 'remote-port-table',
    templateUrl: './remote-port-table.component.html',
    imports: [
        MatButtonModule,
        MatTableModule,
        MatSortModule,
        NifiTooltipDirective,
        MatMenu,
        MatMenuItem,
        MatMenuTrigger
    ],
    changeDetection: ChangeDetectionStrategy.Eager,
    styleUrls: ['./remote-port-table.component.scss']
})
export class RemotePortTable {
    private nifiCommon = inject(NiFiCommon);

    activeSort: Sort = {
        active: 'name',
        direction: 'asc'
    };

    @Input() set initialSortColumn(column: RemotePortSortColumn) {
        this.sortData({ ...this.activeSort, active: column });
    }

    @Input() set initialSortDirection(direction: 'asc' | 'desc') {
        this.sortData({ ...this.activeSort, direction });
    }

    @Input() set ports(ports: RemotePort[]) {
        this.dataSource.data = this.sortEntities(ports, this.activeSort);
    }

    @Input() selectedPortId: string | null = null;
    @Input() canModify = false;
    @Input() canOperate = false;

    @Output() selectPort: EventEmitter<RemotePort> = new EventEmitter<RemotePort>();
    @Output() configurePort: EventEmitter<RemotePort> = new EventEmitter<RemotePort>();
    @Output() toggleTransmission: EventEmitter<RemotePort> = new EventEmitter<RemotePort>();

    protected readonly TextTip = TextTip;

    displayedColumns: string[] = [
        'moreDetails',
        'name',
        'type',
        'transmitting',
        'tasks',
        'count',
        'size',
        'duration',
        'compression',
        'actions'
    ];
    dataSource: MatTableDataSource<RemotePort> = new MatTableDataSource<RemotePort>([]);

    formatName(port: RemotePort): string {
        return port.name ?? port.id;
    }

    formatType(port: RemotePort): string {
        return port.type === ComponentType.InputPort ? 'Input Port' : 'Output Port';
    }

    formatTransmitting(port: RemotePort): string {
        return port.transmitting ? 'Transmitting' : 'Not Transmitting';
    }

    getTransmissionStatusIcon(port: RemotePort): string {
        return port.transmitting
            ? 'transmitting success-color-variant fa fa-bullseye'
            : 'not-transmitting icon icon-transmit-false neutral-color';
    }

    /**
     * Transmission cannot be changed for a removed port that is not transmitting or for a port without a connection,
     * though a port that is already transmitting can still be stopped.
     */
    getTransmissionUnavailableReason(port: RemotePort): string | null {
        if (!port.exists && !port.transmitting) {
            return 'This port has been removed.';
        }
        if (!port.connected && !port.transmitting) {
            return port.type === ComponentType.InputPort
                ? 'This remote input port does not have any incoming connections.'
                : 'This remote output port does not have any outgoing connections.';
        }
        return null;
    }

    formatTasks(port: RemotePort): string {
        return port.concurrentlySchedulableTaskCount ? `${port.concurrentlySchedulableTaskCount}` : 'No value set';
    }

    formatCount(port: RemotePort): string {
        return this.isCountBlank(port) ? 'No value set' : `${port.batchSettings.count}`;
    }

    isCountBlank(port: RemotePort): boolean {
        return this.nifiCommon.isUndefined(port.batchSettings.count);
    }

    formatSize(port: RemotePort): string {
        return this.isSizeBlank(port) ? 'No value set' : `${port.batchSettings.size}`;
    }

    isSizeBlank(port: RemotePort): boolean {
        return this.nifiCommon.isBlank(port.batchSettings.size);
    }

    formatDuration(port: RemotePort): string {
        return this.isDurationBlank(port) ? 'No value set' : `${port.batchSettings.duration}`;
    }

    isDurationBlank(port: RemotePort): boolean {
        return this.nifiCommon.isBlank(port.batchSettings.duration);
    }

    formatCompression(port: RemotePort): string {
        return port.useCompression ? 'Yes' : 'No';
    }

    hasComments(port: RemotePort): boolean {
        return !this.nifiCommon.isBlank(port.comments);
    }

    isRemoved(port: RemotePort): boolean {
        return !port.exists;
    }

    canConfigure(port: RemotePort): boolean {
        return this.canModify && isRemotePortConfigurable(port);
    }

    canEnableTransmission(port: RemotePort): boolean {
        return this.canOperate && !port.transmitting && port.exists && port.connected;
    }

    canDisableTransmission(port: RemotePort): boolean {
        return this.canOperate && port.transmitting;
    }

    hasActions(port: RemotePort): boolean {
        return this.canConfigure(port) || this.canEnableTransmission(port) || this.canDisableTransmission(port);
    }

    select(port: RemotePort): void {
        this.selectPort.next(port);
    }

    isSelected(port: RemotePort): boolean {
        return this.selectedPortId != null && port.id === this.selectedPortId;
    }

    configureClicked(port: RemotePort): void {
        this.configurePort.next(port);
    }

    toggleTransmissionClicked(port: RemotePort): void {
        this.toggleTransmission.next(port);
    }

    sortData(sort: Sort): void {
        this.activeSort = sort;
        this.dataSource.data = this.sortEntities(this.dataSource.data, sort);
    }

    private sortEntities(data: RemotePort[], sort: Sort): RemotePort[] {
        if (!data) {
            return [];
        }
        return data.slice().sort((a, b) => {
            const isAsc = sort.direction === 'asc';
            let retVal: number;

            switch (sort.active) {
                case 'name':
                    retVal = this.nifiCommon.compareString(this.formatName(a), this.formatName(b));
                    break;
                case 'type':
                    retVal = this.nifiCommon.compareString(this.formatType(a), this.formatType(b));
                    break;
                case 'transmitting':
                    retVal = this.nifiCommon.compareString(this.formatTransmitting(a), this.formatTransmitting(b));
                    break;
                case 'tasks':
                    retVal = this.nifiCommon.compareNumber(
                        a.concurrentlySchedulableTaskCount,
                        b.concurrentlySchedulableTaskCount
                    );
                    break;
                case 'compression':
                    retVal = this.nifiCommon.compareString(this.formatCompression(a), this.formatCompression(b));
                    break;
                case 'count':
                    retVal = this.nifiCommon.compareNumber(a.batchSettings.count ?? 0, b.batchSettings.count ?? 0);
                    break;
                case 'size':
                    retVal = this.nifiCommon.compareString(this.formatSize(a), this.formatSize(b));
                    break;
                case 'duration':
                    retVal = this.nifiCommon.compareString(this.formatDuration(a), this.formatDuration(b));
                    break;
                default:
                    return 0;
            }
            return retVal * (isAsc ? 1 : -1);
        });
    }
}
