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

import { Component, Input, ChangeDetectionStrategy } from '@angular/core';
import { BulletinsTipInput } from '../../../../state/shared';
import { BulletinEntity, CopyDirective } from '@nifi/shared';

@Component({
    selector: 'bulletins-tip',
    templateUrl: './bulletins-tip.component.html',
    imports: [CopyDirective],
    changeDetection: ChangeDetectionStrategy.Eager,
    styleUrls: ['./bulletins-tip.component.scss']
})
export class BulletinsTip {
    @Input() data: BulletinsTipInput | undefined;

    getSeverity(severity: string) {
        switch (severity.toLowerCase()) {
            case 'error':
                return 'bulletin-error error-color';
            case 'warn':
            case 'warning':
                return 'bulletin-warn caution-color';
            default:
                return 'bulletin-normal success-color-default';
        }
    }

    getBulletinCopyMessage(bulletin: BulletinEntity): string {
        if (!bulletin.bulletin) {
            return '';
        }
        if (bulletin.bulletin.stackTrace) {
            return bulletin.bulletin.message + '\n\n' + bulletin.bulletin.stackTrace;
        }
        return bulletin.bulletin.message;
    }
}
