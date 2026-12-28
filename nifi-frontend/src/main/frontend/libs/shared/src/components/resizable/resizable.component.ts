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

import {
    Component,
    ElementRef,
    EventEmitter,
    Input,
    OnDestroy,
    Output,
    inject,
    ChangeDetectionStrategy
} from '@angular/core';
import { MatDialogModule } from '@angular/material/dialog';
import { MatButtonModule } from '@angular/material/button';
import { CdkDrag, CdkDragEnd, CdkDragMove } from '@angular/cdk/drag-drop';
import { auditTime, merge, of, Subject, tap, withLatestFrom } from 'rxjs';
import { AsyncPipe } from '@angular/common';

@Component({
    // Attribute selector required: this component is applied as a behavior on existing elements
    // eslint-disable-next-line @angular-eslint/component-selector
    selector: '[resizable]',
    imports: [MatDialogModule, MatButtonModule, CdkDrag, AsyncPipe],
    templateUrl: './resizable.component.html',
    changeDetection: ChangeDetectionStrategy.Eager,
    styleUrls: ['./resizable.component.scss']
})
export class Resizable implements OnDestroy {
    private el = inject<ElementRef<HTMLElement>>(ElementRef);

    @Output() resized = new EventEmitter<DOMRect>();
    @Input() minHeight = 0;
    @Input() minWidth = 0;
    @Input() resizeDisabled = false;

    private startSize$ = new Subject<DOMRect>();
    private dragMove$ = new Subject<CdkDragMove>();
    private dragMoveAudited$ = this.dragMove$.pipe(
        withLatestFrom(this.startSize$),
        auditTime(25),
        tap(([{ distance }, rect]) => {
            let resized = false;
            if (rect.width + distance.x >= this.minWidth) {
                this.el.nativeElement.style.width = `${rect.width + distance.x}px`;
                resized = true;
            }
            if (rect.height + distance.y >= this.minHeight) {
                this.el.nativeElement.style.height = `${rect.height + distance.y}px`;
                resized = true;
            }
            if (resized) {
                this.resized.emit(this.el.nativeElement.getBoundingClientRect());
            }
        })
    );

    sub$ = merge(this.dragMoveAudited$, of(true));

    dragStarted(): void {
        this.startSize$.next(this.el.nativeElement.getBoundingClientRect());
    }

    dragEnded($event: CdkDragEnd): void {
        $event.source._dragRef.reset();
        this.resized.emit(this.el.nativeElement.getBoundingClientRect());
    }

    dragMoved($event: CdkDragMove): void {
        this.dragMove$.next($event);
    }

    ngOnDestroy(): void {
        this.startSize$.complete();
        this.dragMove$.complete();
    }
}
