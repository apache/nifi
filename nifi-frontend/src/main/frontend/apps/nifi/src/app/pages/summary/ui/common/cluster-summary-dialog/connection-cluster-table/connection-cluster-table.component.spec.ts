/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { ComponentFixture, TestBed } from '@angular/core/testing';

import { ConnectionClusterTable } from './connection-cluster-table.component';
import { NoopAnimationsModule } from '@angular/platform-browser/animations';

describe('ConnectionClusterTable', () => {
    let component: ConnectionClusterTable;
    let fixture: ComponentFixture<ConnectionClusterTable>;

    beforeEach(async () => {
        await TestBed.configureTestingModule({
            imports: [ConnectionClusterTable, NoopAnimationsModule]
        }).compileComponents();

        fixture = TestBed.createComponent(ConnectionClusterTable);
        component = fixture.componentInstance;
        fixture.detectChanges();
    });

    it('should create', () => {
        expect(component).toBeTruthy();
    });

    it('should format threshold percentages and use fallback when unset', () => {
        const makeSnapshot = (percentUseCount?: number, percentUseBytes?: number): any => ({
            nodeId: 'node-1',
            address: 'localhost',
            apiPort: 8443,
            statusSnapshot: {
                percentUseCount,
                percentUseBytes
            }
        });

        expect(component.formatThreshold(makeSnapshot(25, 50))).toBe('25% | 50%');
        expect(component.formatThreshold(makeSnapshot(0, 0))).toBe('0% | 0%');
        expect(component.formatThreshold(makeSnapshot(undefined, 40))).toBe('- | 40%');
        expect(component.formatThreshold(makeSnapshot(15, undefined))).toBe('15% | -');
        expect(component.formatThreshold(makeSnapshot(undefined, undefined))).toBe('- | -');
    });
});
