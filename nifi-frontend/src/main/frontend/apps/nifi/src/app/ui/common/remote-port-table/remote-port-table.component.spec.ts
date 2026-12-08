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
import { NoopAnimationsModule } from '@angular/platform-browser/animations';
import { ComponentType } from '@nifi/shared';
import { RemotePortTable } from './remote-port-table.component';
import { RemotePort } from '../../../state/remote-ports';

describe('RemotePortTable', () => {
    function createPort(overrides: Partial<RemotePort> = {}): RemotePort {
        return {
            id: 'port-1',
            groupId: 'rpg-1',
            name: 'Alpha',
            concurrentlySchedulableTaskCount: 1,
            transmitting: false,
            useCompression: false,
            exists: true,
            targetRunning: true,
            connected: true,
            batchSettings: { count: 1 },
            type: ComponentType.InputPort,
            ...overrides
        };
    }

    interface SetupOptions {
        ports?: RemotePort[];
        canModify?: boolean;
        canOperate?: boolean;
        selectedPortId?: string | null;
    }

    async function setup({
        ports = [createPort()],
        canModify = true,
        canOperate = true,
        selectedPortId = null
    }: SetupOptions = {}) {
        await TestBed.configureTestingModule({
            imports: [RemotePortTable, NoopAnimationsModule]
        }).compileComponents();

        const fixture = TestBed.createComponent(RemotePortTable);
        const component = fixture.componentInstance;
        component.ports = ports;
        component.canModify = canModify;
        component.canOperate = canOperate;
        component.selectedPortId = selectedPortId;
        fixture.detectChanges();

        return { fixture, component };
    }

    it('should sort ports by name', async () => {
        const { component } = await setup({
            ports: [createPort({ id: 'b', name: 'Bravo' }), createPort({ id: 'a', name: 'Alpha' })]
        });

        expect(component.dataSource.data.map((port) => port.id)).toEqual(['a', 'b']);
    });

    it('should apply an initial sort provided by the host', async () => {
        const { component, fixture } = await setup({
            ports: [createPort({ id: 'a', name: 'Alpha' }), createPort({ id: 'b', name: 'Bravo' })]
        });

        fixture.componentRef.setInput('initialSortDirection', 'desc');

        expect(component.activeSort).toEqual({ active: 'name', direction: 'desc' });
        expect(component.dataSource.data.map((port) => port.id)).toEqual(['b', 'a']);
    });

    it('should format port type and blank batch settings', async () => {
        const { component } = await setup();
        const output = createPort({ type: ComponentType.OutputPort, batchSettings: { count: undefined as never } });

        expect(component.formatType(createPort())).toBe('Input Port');
        expect(component.formatType(output)).toBe('Output Port');
        expect(component.formatCount(output)).toBe('No value set');
        expect(component.formatSize(output)).toBe('No value set');
        expect(component.formatDuration(output)).toBe('No value set');
    });

    it('should show the transmission status of each port', async () => {
        const { fixture } = await setup({
            ports: [createPort({ id: 'a', name: 'Alpha' }), createPort({ id: 'b', name: 'Bravo', transmitting: true })]
        });

        const cells: HTMLElement[] = Array.from(fixture.nativeElement.querySelectorAll('td.mat-column-transmitting'));
        expect(cells.map((cell) => cell.textContent?.trim())).toEqual(['Not Transmitting', 'Transmitting']);
        expect(cells[0].querySelector('.icon-transmit-false')).not.toBeNull();
        expect(cells[1].querySelector('.fa-bullseye')).not.toBeNull();
    });

    it('should explain when transmission cannot be changed', async () => {
        const { component } = await setup();

        expect(component.getTransmissionUnavailableReason(createPort())).toBeNull();
        expect(component.getTransmissionUnavailableReason(createPort({ connected: false }))).toBe(
            'This remote input port does not have any incoming connections.'
        );
        expect(component.getTransmissionUnavailableReason(createPort({ connected: false, transmitting: true }))).toBe(
            'This remote input port does not have any incoming connections.'
        );
        expect(
            component.getTransmissionUnavailableReason(createPort({ connected: false, type: ComponentType.OutputPort }))
        ).toBe('This remote output port does not have any outgoing connections.');
        expect(component.getTransmissionUnavailableReason(createPort({ exists: false }))).toBe(
            'This port has been removed.'
        );
        expect(
            component.getTransmissionUnavailableReason(createPort({ exists: false, transmitting: true }))
        ).toBeNull();
        expect(component.getTransmissionUnavailableReason(createPort({ exists: false, connected: false }))).toBe(
            'This port has been removed.'
        );
    });

    it('should dim the status of a port whose transmission cannot be changed', async () => {
        const { fixture } = await setup({
            ports: [createPort({ id: 'a', name: 'Alpha' }), createPort({ id: 'b', name: 'Bravo', connected: false })]
        });

        const statuses: HTMLElement[] = Array.from(
            fixture.nativeElement.querySelectorAll('td.mat-column-transmitting > div')
        );
        expect(statuses.map((status) => status.classList.contains('opacity-50'))).toEqual([false, true]);
    });

    it('should sort ports by transmission status', async () => {
        const { component } = await setup({
            ports: [createPort({ id: 'a', name: 'Alpha', transmitting: true }), createPort({ id: 'b', name: 'Bravo' })]
        });

        component.sortData({ active: 'transmitting', direction: 'asc' });

        expect(component.dataSource.data.map((port) => port.id)).toEqual(['b', 'a']);
    });

    it('should offer configuration only for an existing, connected, stopped port', async () => {
        const { component } = await setup();

        expect(component.canConfigure(createPort())).toBe(true);
        expect(component.canConfigure(createPort({ transmitting: true }))).toBe(false);
        expect(component.canConfigure(createPort({ exists: false }))).toBe(false);
        expect(component.canConfigure(createPort({ connected: false }))).toBe(false);
    });

    it('should offer the matching transmission toggle', async () => {
        const { component } = await setup();

        expect(component.canEnableTransmission(createPort())).toBe(true);
        expect(component.canDisableTransmission(createPort())).toBe(false);
        expect(component.canEnableTransmission(createPort({ transmitting: true }))).toBe(false);
        expect(component.canDisableTransmission(createPort({ transmitting: true }))).toBe(true);
        expect(component.canEnableTransmission(createPort({ connected: false }))).toBe(false);
    });

    it('should hide every action without modify or operate permission', async () => {
        const { component, fixture } = await setup({ canModify: false, canOperate: false });

        expect(component.hasActions(createPort())).toBe(false);
        expect(component.hasActions(createPort({ transmitting: true }))).toBe(false);
        expect(fixture.nativeElement.querySelector('button[mat-icon-button]')).toBeNull();
    });

    it('should offer transmission but not configuration with only operate permission', async () => {
        const { component } = await setup({ canModify: false });

        expect(component.canConfigure(createPort())).toBe(false);
        expect(component.canEnableTransmission(createPort())).toBe(true);
        expect(component.canDisableTransmission(createPort({ transmitting: true }))).toBe(true);
    });

    it('should offer configuration but not transmission with only modify permission', async () => {
        const { component } = await setup({ canOperate: false });

        expect(component.canConfigure(createPort())).toBe(true);
        expect(component.canEnableTransmission(createPort())).toBe(false);
        expect(component.canDisableTransmission(createPort({ transmitting: true }))).toBe(false);
    });

    it('should show the action menu trigger when actions exist', async () => {
        const { fixture } = await setup();

        expect(fixture.nativeElement.querySelector('button[mat-icon-button]')).not.toBeNull();
    });

    it('should emit intent without performing it', async () => {
        const { component } = await setup();
        const port = createPort();
        const selectSpy = vi.fn();
        const configureSpy = vi.fn();
        const toggleSpy = vi.fn();
        component.selectPort.subscribe(selectSpy);
        component.configurePort.subscribe(configureSpy);
        component.toggleTransmission.subscribe(toggleSpy);

        component.select(port);
        component.configureClicked(port);
        component.toggleTransmissionClicked(port);

        expect(selectSpy).toHaveBeenCalledWith(port);
        expect(configureSpy).toHaveBeenCalledWith(port);
        expect(toggleSpy).toHaveBeenCalledWith(port);
    });

    it('should mark the selected row', async () => {
        const { component, fixture } = await setup({ selectedPortId: 'port-1' });

        expect(component.isSelected(createPort())).toBe(true);
        expect(component.isSelected(createPort({ id: 'other' }))).toBe(false);
        expect(fixture.nativeElement.querySelector('tr.selected')).not.toBeNull();
    });
});
