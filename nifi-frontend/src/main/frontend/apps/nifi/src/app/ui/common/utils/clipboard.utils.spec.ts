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

import { afterEach, describe, expect, it, vi } from 'vitest';
import { isClipboardAvailable } from './clipboard.utils';

describe('isClipboardAvailable', () => {
    const originalClipboardItem = Object.getOwnPropertyDescriptor(window, 'ClipboardItem');

    afterEach(() => {
        vi.unstubAllGlobals();
        if (originalClipboardItem) {
            Object.defineProperty(window, 'ClipboardItem', originalClipboardItem);
        } else {
            delete (window as unknown as Record<string, unknown>)['ClipboardItem'];
        }
    });

    it('is available in a secure context with ClipboardItem', () => {
        vi.stubGlobal('isSecureContext', true);
        Object.defineProperty(window, 'ClipboardItem', { configurable: true, value: class {} });

        expect(isClipboardAvailable()).toBe(true);
    });

    it('is unavailable outside a secure context', () => {
        vi.stubGlobal('isSecureContext', false);
        Object.defineProperty(window, 'ClipboardItem', { configurable: true, value: class {} });

        expect(isClipboardAvailable()).toBe(false);
    });

    it('is unavailable without ClipboardItem', () => {
        vi.stubGlobal('isSecureContext', true);
        delete (window as unknown as Record<string, unknown>)['ClipboardItem'];

        expect(isClipboardAvailable()).toBe(false);
    });
});
