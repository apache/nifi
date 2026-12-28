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
import { MatCard, MatCardHeader, MatCardTitle, MatCardContent } from '@angular/material/card';
import { MatLabel, MatError } from '@angular/material/form-field';
import { EllipsisTooltipDirective } from '../../directives/ellipsis-tooltip/ellipsis-tooltip.directive';
import {
    AssetReference,
    ConfigVerificationResult,
    ConnectorPropertyDescriptor,
    PropertyGroupConfiguration
} from '../../types';
import { hasPropertyValue } from '../../utils/connector-validation.utils';

/**
 * Read-only display card for a property group's configured values.
 * Used in the connector configuration summary step.
 */
@Component({
    selector: 'property-group-card',
    imports: [MatCard, MatCardHeader, MatCardTitle, MatCardContent, MatLabel, MatError, EllipsisTooltipDirective],
    changeDetection: ChangeDetectionStrategy.Eager,
    templateUrl: './property-group-card.component.html'
})
export class PropertyGroupCard {
    readonly propertyGroup = input.required<PropertyGroupConfiguration>();
    readonly hideGroupName = input(false);
    readonly verificationErrors = input<ConfigVerificationResult[]>([]);

    readonly fieldErrors = computed(() => {
        const errors = this.verificationErrors();
        const group = this.propertyGroup();
        if (!errors.length || !group) return {} as Record<string, string>;
        const propertyNames = new Set(Object.keys(group.propertyDescriptors || {}));
        return errors
            .filter((e) => e.subject && propertyNames.has(e.subject))
            .reduce(
                (acc, e) => {
                    acc[e.subject!] = e.explanation;
                    return acc;
                },
                {} as Record<string, string>
            );
    });

    getPropertyNames(): string[] {
        return Object.keys(this.propertyGroup().propertyDescriptors || {});
    }

    getDescriptor(propertyName: string): ConnectorPropertyDescriptor | undefined {
        return this.propertyGroup().propertyDescriptors[propertyName];
    }

    isRequired(propertyName: string): boolean {
        return this.getDescriptor(propertyName)?.required ?? false;
    }

    getFieldError(propertyName: string): string | null {
        return this.fieldErrors()[propertyName] ?? null;
    }

    hasValue(propertyName: string): boolean {
        const valueRef = this.propertyGroup().propertyValues?.[propertyName];
        const descriptor = this.getDescriptor(propertyName);
        return hasPropertyValue(valueRef, descriptor?.type ?? 'STRING', descriptor?.defaultValue);
    }

    getDisplayValueForProperty(propertyName: string): string {
        const valueRef = this.propertyGroup().propertyValues?.[propertyName];
        const descriptor = this.getDescriptor(propertyName);

        // Mask by type, not just a saved SECRET_REFERENCE, so a SECRET defaultValue cannot leak.
        if (descriptor?.type === 'SECRET' || valueRef?.valueType === 'SECRET_REFERENCE') return '••••••••';
        if (valueRef?.valueType === 'ASSET_REFERENCE') {
            const refs = valueRef.assetReferences;
            return refs?.map((r: AssetReference) => r.name || r.id).join(', ') || '';
        }

        return valueRef?.value ?? descriptor?.defaultValue ?? '';
    }
}
