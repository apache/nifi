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

import { Component, OnDestroy, OnInit, inject, ChangeDetectionStrategy } from '@angular/core';
import { BirdseyeView } from '../../../../../service/birdseye-view.service';

@Component({
    selector: 'birdseye',
    standalone: true,
    templateUrl: './birdseye.component.html',
    changeDetection: ChangeDetectionStrategy.Eager,
    styleUrls: ['./birdseye.component.scss']
})
export class Birdseye implements OnInit, OnDestroy {
    private birdseyeView = inject(BirdseyeView);

    ngOnInit(): void {
        const birdseye: any = document.getElementById('birdseye');
        this.birdseyeView.init(birdseye);
        this.birdseyeView.refresh();
    }

    ngOnDestroy(): void {
        this.birdseyeView.destroy();
    }
}
