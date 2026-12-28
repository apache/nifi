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
import { MAT_DIALOG_DATA, MatDialogModule } from '@angular/material/dialog';
import { FormBuilder, FormControl, FormGroup, ReactiveFormsModule, Validators } from '@angular/forms';
import { MatInputModule } from '@angular/material/input';
import { MatCheckboxModule } from '@angular/material/checkbox';
import { MatButtonModule } from '@angular/material/button';
import { AsyncPipe } from '@angular/common';
import { Observable } from 'rxjs';
import { CloseOnEscapeDialog, ComponentType, NifiSpinnerDirective, NifiTooltipDirective, TextTip } from '@nifi/shared';
import { ConfigureRemotePortRequest, EditRemotePortDialogData } from '../../../../state/remote-ports';
import { ErrorContextKey } from '../../../../state/error';
import { ContextErrorBanner } from '../../context-error-banner/context-error-banner.component';

const WHOLE_NUMBER = /^\d+$/;

/**
 * Edits the settings of a single remote port. The dialog only emits the requested configuration; the hosting page
 * dispatches it and closes the dialog once the update succeeds.
 */
@Component({
    templateUrl: './edit-remote-port.component.html',
    imports: [
        ReactiveFormsModule,
        MatDialogModule,
        MatInputModule,
        MatCheckboxModule,
        MatButtonModule,
        AsyncPipe,
        NifiSpinnerDirective,
        NifiTooltipDirective,
        ContextErrorBanner
    ],
    changeDetection: ChangeDetectionStrategy.Eager,
    styleUrls: ['./edit-remote-port.component.scss']
})
export class EditRemotePortDialog extends CloseOnEscapeDialog {
    data = inject<EditRemotePortDialogData>(MAT_DIALOG_DATA);
    private formBuilder = inject(FormBuilder);

    @Input() saving$!: Observable<boolean>;
    @Output() editRemotePort: EventEmitter<ConfigureRemotePortRequest> = new EventEmitter<ConfigureRemotePortRequest>();

    protected readonly TextTip = TextTip;
    protected readonly ErrorContextKey = ErrorContextKey;

    editPortForm: FormGroup;
    portTypeLabel: string;

    constructor() {
        super();
        const port = this.data.port;

        this.portTypeLabel = port.type === ComponentType.InputPort ? 'Input Port' : 'Output Port';

        this.editPortForm = this.formBuilder.group({
            concurrentTasks: new FormControl(port.concurrentlySchedulableTaskCount, [
                Validators.required,
                Validators.pattern(WHOLE_NUMBER),
                Validators.min(1)
            ]),
            compressed: new FormControl(port.useCompression),
            count: new FormControl(port.batchSettings.count, Validators.pattern(WHOLE_NUMBER)),
            size: new FormControl(port.batchSettings.size),
            duration: new FormControl(port.batchSettings.duration)
        });
    }

    submitForm(): void {
        const port = this.data.port;
        const count = this.editPortForm.get('count')?.value;

        this.editRemotePort.next({
            rpgId: this.data.rpg.id,
            portType: port.type,
            configuration: {
                id: port.id,
                concurrentlySchedulableTaskCount: Number(this.editPortForm.get('concurrentTasks')?.value),
                useCompression: this.editPortForm.get('compressed')?.value,
                batchSettings: {
                    count: count === null || count === undefined || count === '' ? undefined : Number(count),
                    size: this.editPortForm.get('size')?.value,
                    duration: this.editPortForm.get('duration')?.value
                }
            }
        });
    }

    override isDirty(): boolean {
        return this.editPortForm.dirty;
    }
}
