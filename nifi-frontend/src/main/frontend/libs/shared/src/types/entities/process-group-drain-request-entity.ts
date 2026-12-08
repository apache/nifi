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

export type DrainRequestState = 'DRAINING' | 'FAILED' | 'ENDED';

export type DrainBlockingComponentType = 'PROCESSOR' | 'INPUT_PORT' | 'OUTPUT_PORT' | 'REMOTE_INPUT_PORT';

export type DrainBlockingReason = 'INVALID' | 'DISABLED';

/**
 * @nifi-source: nifi-framework-bundle/nifi-framework/nifi-client-dto/src/main/java/org/apache/nifi/web/api/dto/DrainBlockingComponentDTO.java
 * @nifi-revision: 7bbd200d294a (2026-12-04)
 * @vetted: 2026-12-08
 */
export interface DrainBlockingComponent {
    id: string;
    groupId: string;
    remoteProcessGroupId?: string;
    type: DrainBlockingComponentType;
    name?: string;
    reason: DrainBlockingReason;
    validationErrors?: string[];
    queuedCount: number;
}

/**
 * @nifi-source: nifi-framework-bundle/nifi-framework/nifi-client-dto/src/main/java/org/apache/nifi/web/api/dto/ProcessGroupDrainRequestDTO.java
 * @nifi-revision: 7bbd200d294a (2026-12-04)
 * @vetted: 2026-12-08
 */
export interface ProcessGroupDrainRequest {
    id: string;
    processGroupId: string;
    uri: string;
    state: DrainRequestState;
    failureReason?: string;
    prepared: boolean;
    originalCount: number;
    originalSize: number;
    currentCount: number;
    currentSize: number;
    blockingComponents: DrainBlockingComponent[];
}

/**
 * @nifi-source: nifi-framework-bundle/nifi-framework/nifi-client-dto/src/main/java/org/apache/nifi/web/api/entity/ProcessGroupDrainRequestEntity.java
 * @nifi-revision: 7bbd200d294a (2026-12-04)
 * @vetted: 2026-12-08
 *
 * `drainRequest` is missing when the drain no longer exists, for example because NiFi was restarted.
 */
export interface ProcessGroupDrainRequestEntity {
    drainRequest?: ProcessGroupDrainRequest;
}
