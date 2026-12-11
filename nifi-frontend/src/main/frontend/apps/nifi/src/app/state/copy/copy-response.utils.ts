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

import { CopyResponseEntity } from './index';

const SUPPORTED_KEYS: ReadonlyArray<string> = [
    'processGroups',
    'remoteProcessGroups',
    'processors',
    'inputPorts',
    'outputPorts',
    'connections',
    'labels',
    'funnels'
];

interface MaybeFlowDefinition {
    flowContents?: { identifier?: string; [key: string]: unknown };
    parameterContexts?: CopyResponseEntity['parameterContexts'];
    parameterProviders?: CopyResponseEntity['parameterProviders'];
    externalControllerServices?: CopyResponseEntity['externalControllerServiceReferences'];
}

/**
 * Parses clipboard text into a {@link CopyResponseEntity}, or returns `null` when the text is not
 * pastable canvas content. Two formats are accepted:
 * - A copy response with at least one non-empty component array.
 * - A flow definition whose `flowContents` has at least one component array. It is wrapped as the
 *   single entry of `processGroups`, carrying over parameter contexts, parameter providers, and
 *   external controller services.
 */
export function parseCopyResponseEntity(json: string): CopyResponseEntity | null {
    try {
        const parsed = JSON.parse(json);
        if (parsed == null || typeof parsed !== 'object') {
            return null;
        }

        const hasCopiedContent = Object.entries(parsed).some(
            ([key, value]) => SUPPORTED_KEYS.includes(key) && Array.isArray(value) && value.length > 0
        );
        if (hasCopiedContent) {
            return parsed as CopyResponseEntity;
        }

        const maybeFlowDefinition = parsed as MaybeFlowDefinition;
        if (maybeFlowDefinition.flowContents == null) {
            return null;
        }

        const flowHasCopiedContent = Object.entries(maybeFlowDefinition.flowContents).some(
            ([key, value]) => SUPPORTED_KEYS.includes(key) && Array.isArray(value)
        );
        if (!flowHasCopiedContent) {
            return null;
        }

        const copiedFlow: CopyResponseEntity = {
            id: maybeFlowDefinition.flowContents.identifier ?? '',
            processGroups: [{ ...maybeFlowDefinition.flowContents }]
        };
        if (maybeFlowDefinition.parameterContexts != null) {
            copiedFlow.parameterContexts = { ...maybeFlowDefinition.parameterContexts };
        }
        if (maybeFlowDefinition.parameterProviders != null) {
            copiedFlow.parameterProviders = { ...maybeFlowDefinition.parameterProviders };
        }
        if (maybeFlowDefinition.externalControllerServices != null) {
            copiedFlow.externalControllerServiceReferences = { ...maybeFlowDefinition.externalControllerServices };
        }
        return copiedFlow;
    } catch (_e) {
        return null;
    }
}
