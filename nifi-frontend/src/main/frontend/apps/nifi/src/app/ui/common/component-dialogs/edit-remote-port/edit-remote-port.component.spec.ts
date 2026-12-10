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
import { MAT_DIALOG_DATA, MatDialogRef } from '@angular/material/dialog';
import { NoopAnimationsModule } from '@angular/platform-browser/animations';
import { provideMockStore } from '@ngrx/store/testing';
import { of } from 'rxjs';
import { ComponentType, RemoteProcessGroupEntity } from '@nifi/shared';
import { EditRemotePortDialog } from './edit-remote-port.component';
import { EditRemotePortDialogData, RemotePort } from '../../../../state/remote-ports';
import { initialState as initialErrorState } from '../../../../state/error/error.reducer';
import { BannerErrors, ErrorContextKey, errorFeatureKey } from '../../../../state/error';

describe('EditRemotePortDialog', () => {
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
            batchSettings: { count: 3, size: '1 MB', duration: '5 sec' },
            type: ComponentType.InputPort,
            ...overrides
        };
    }

    async function setup(port: RemotePort = createPort(), bannerErrors: BannerErrors = {}) {
        const data: EditRemotePortDialogData = {
            rpg: { id: 'rpg-1', revision: { version: 1 } } as RemoteProcessGroupEntity,
            port
        };

        await TestBed.configureTestingModule({
            imports: [EditRemotePortDialog, NoopAnimationsModule],
            providers: [
                { provide: MAT_DIALOG_DATA, useValue: data },
                provideMockStore({ initialState: { [errorFeatureKey]: { ...initialErrorState, bannerErrors } } }),
                { provide: MatDialogRef, useValue: null }
            ]
        }).compileComponents();

        const fixture = TestBed.createComponent(EditRemotePortDialog);
        const component = fixture.componentInstance;
        component.saving$ = of(false);
        fixture.detectChanges();

        const emitted = vi.fn();
        component.editRemotePort.subscribe(emitted);

        return { fixture, component, emitted };
    }

    it('should label the dialog with the port type', async () => {
        const { component: input } = await setup();
        expect(input.portTypeLabel).toBe('Input Port');

        TestBed.resetTestingModule();
        const { component: output } = await setup(createPort({ type: ComponentType.OutputPort }));
        expect(output.portTypeLabel).toBe('Output Port');
    });

    it('should populate the form from the port', async () => {
        const { component } = await setup();

        expect(component.editPortForm.value).toEqual({
            concurrentTasks: 1,
            compressed: false,
            count: 3,
            size: '1 MB',
            duration: '5 sec'
        });
    });

    it('should emit the configuration with numeric values', async () => {
        const { component, emitted } = await setup();
        component.editPortForm.patchValue({ concurrentTasks: '4', compressed: true, count: '10' });

        component.submitForm();

        expect(emitted).toHaveBeenCalledWith({
            rpgId: 'rpg-1',
            portType: ComponentType.InputPort,
            configuration: {
                id: 'port-1',
                concurrentlySchedulableTaskCount: 4,
                useCompression: true,
                batchSettings: { count: 10, size: '1 MB', duration: '5 sec' }
            }
        });
    });

    it('should omit a blank batch count', async () => {
        const { component, emitted } = await setup();
        component.editPortForm.patchValue({ count: '' });

        component.submitForm();

        expect(emitted.mock.calls[0][0].configuration.batchSettings.count).toBeUndefined();
    });

    it('should reject non-numeric task and count values', async () => {
        const { component } = await setup();

        component.editPortForm.patchValue({ concurrentTasks: 'abc' });
        expect(component.editPortForm.invalid).toBe(true);

        component.editPortForm.patchValue({ concurrentTasks: '2', count: '1.5' });
        expect(component.editPortForm.invalid).toBe(true);

        component.editPortForm.patchValue({ count: '' });
        expect(component.editPortForm.valid).toBe(true);
    });

    it('should require at least one concurrent task', async () => {
        const { component } = await setup();

        component.editPortForm.patchValue({ concurrentTasks: '0' });
        expect(component.editPortForm.invalid).toBe(true);

        component.editPortForm.patchValue({ concurrentTasks: '1' });
        expect(component.editPortForm.valid).toBe(true);
    });

    it('should show errors for the edit dialog but not for the remote ports page', async () => {
        const { fixture } = await setup(createPort(), {
            [ErrorContextKey.EDIT_REMOTE_PORT]: ['Configuration failed'],
            [ErrorContextKey.MANAGE_REMOTE_PORTS]: ['Listing failed']
        });
        const element: HTMLElement = fixture.nativeElement;

        expect(element.textContent).toContain('Configuration failed');
        expect(element.textContent).not.toContain('Listing failed');
    });

    it('should report dirty state for close confirmation', async () => {
        const { component } = await setup();
        expect(component.isDirty()).toBe(false);

        component.editPortForm.markAsDirty();
        expect(component.isDirty()).toBe(true);
    });
});
