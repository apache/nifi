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
import { ComponentType } from '@nifi/shared';
import { ChangeColorRequest } from '../../../../../state/flow-shared';
import { ChangeColorDialog } from './change-color-dialog.component';

describe('ChangeColorDialog', () => {
    function createRequest(overrides: Partial<ChangeColorRequest> = {}): ChangeColorRequest {
        return {
            id: 'processor-1',
            uri: 'https://localhost/nifi-api/processors/processor-1',
            type: ComponentType.Processor,
            color: null,
            revision: { version: 0 },
            style: null,
            ...overrides
        };
    }

    async function setup(requests: ChangeColorRequest[]) {
        await TestBed.configureTestingModule({
            imports: [ChangeColorDialog, NoopAnimationsModule],
            providers: [
                { provide: MAT_DIALOG_DATA, useValue: requests },
                { provide: MatDialogRef, useValue: null }
            ]
        }).compileComponents();

        const fixture = TestBed.createComponent(ChangeColorDialog);
        fixture.detectChanges();

        const emitted: ChangeColorRequest[][] = [];
        fixture.componentInstance.changeColor.subscribe((result) => emitted.push(result));

        return { component: fixture.componentInstance, emitted };
    }

    it('starts with the current color and a contrasting preview', async () => {
        const { component } = await setup([createRequest({ color: '#000000' })]);

        expect(component.color).toBe('#000000');
        expect(component.contrastColor).toBe('#ffffff');
        expect(component.changeColorForm.get('noColor')?.value).toBe(false);
    });

    it('previews the default label color for a label without a color', async () => {
        const { component } = await setup([createRequest({ type: ComponentType.Label })]);

        expect(component.color).toBe('#fff7d7');
        expect(component.contrastColor).toBe('#000000');
        expect(component.changeColorForm.get('noColor')?.value).toBe(true);
    });

    it('applies a null color when the default color is used', async () => {
        const { component, emitted } = await setup([createRequest({ color: '#abcdef' })]);

        component.changeColorForm.get('noColor')?.setValue(true);
        component.noColorChanged();
        component.applyClicked();

        expect(emitted).toEqual([[createRequest({ color: null })]]);
    });

    it('applies the selected color to every request', async () => {
        const { component, emitted } = await setup([
            createRequest(),
            createRequest({ id: 'processor-2', uri: 'https://localhost/nifi-api/processors/processor-2' })
        ]);

        component.changeColorForm.get('color')?.setValue('#123456');
        component.colorChanged();
        component.applyClicked();

        expect(emitted[0].map((request) => request.color)).toEqual(['#123456', '#123456']);
    });
});
