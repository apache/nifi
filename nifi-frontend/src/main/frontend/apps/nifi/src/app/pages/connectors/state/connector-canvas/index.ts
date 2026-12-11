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
    ComponentType,
    ConnectionEntity,
    FunnelEntity,
    LabelEntity,
    Permissions,
    PortEntity,
    ProcessGroupDrainSummary,
    ProcessGroupEntity,
    ProcessorEntity,
    RemoteProcessGroupEntity,
    ResolvedExecutionEngine,
    Revision
} from '@nifi/shared';
import { BreadcrumbEntity, ParameterContextEntity, RegistryClientEntity } from '../../../../state/shared';
import { ErrorContextKey } from '../../../../state/error';
import type { ConnectorComponentUpdateRequest } from '../../service/connector-edit.service';
import {
    CreateComponentRequest,
    CreateLabelRequest,
    CreatePortRequest,
    CreateProcessGroupRequest,
    CreateProcessorRequest,
    CreateRemoteProcessGroupRequest
} from '../../../../state/flow-shared';

export const connectorCanvasFeatureKey = 'connectorCanvas';

export type ConnectorCanvasComponentEntity =
    | ProcessorEntity
    | PortEntity
    | ProcessGroupEntity
    | RemoteProcessGroupEntity
    | (FunnelEntity & {
          dimensions?: never;
          zIndex?: never;
      })
    | ConnectionEntity
    | LabelEntity;

/**
 * Create requests accepted by the connector canvas, discriminated by component type.
 */
export type ConnectorCanvasCreateRequest =
    | (CreateProcessorRequest & { type: ComponentType.Processor })
    | (CreatePortRequest & { type: ComponentType.InputPort | ComponentType.OutputPort })
    | (CreateProcessGroupRequest & { type: ComponentType.ProcessGroup })
    | (CreateRemoteProcessGroupRequest & { type: ComponentType.RemoteProcessGroup })
    | (CreateComponentRequest & { type: ComponentType.Funnel })
    | (CreateLabelRequest & { type: ComponentType.Label });

/**
 * A component created on the connector canvas, discriminated by component type.
 */
export type ConnectorCanvasCreatedComponent =
    | { type: ComponentType.Processor; payload: ProcessorEntity }
    | { type: ComponentType.InputPort | ComponentType.OutputPort; payload: PortEntity }
    | { type: ComponentType.ProcessGroup; payload: ProcessGroupEntity }
    | { type: ComponentType.RemoteProcessGroup; payload: RemoteProcessGroupEntity }
    | { type: ComponentType.Funnel; payload: FunnelEntity }
    | { type: ComponentType.Label; payload: LabelEntity };

/**
 * A component selected for deletion from the connector canvas.
 */
export interface ConnectorCanvasDeleteRequest {
    id: string;
    type: ComponentType;
    revision: Revision;
}

/** Identifies status history opened from the Connector canvas, so closing it restores the canvas selection. */
export const CONNECTOR_CANVAS_STATUS_HISTORY_SOURCE = 'connector-canvas';

/** `flowRefreshed` placeholder shown while a Remote Process Group refresh is in progress. */
export const REFRESHING_REMOTE_PROCESS_GROUP = 'Refreshing...';

/** Polls a Remote Process Group refresh session makes before giving up on the remote. */
export const MAX_REMOTE_PROCESS_GROUP_REFRESH_POLLS = 20;

/**
 * A single-component update dispatched from a canvas dialog. `errorContextKey` names the banner
 * of the dialog that submitted it; the failure is shown there while that dialog is open,
 * otherwise on the canvas banner.
 */
export type CanvasComponentUpdateRequest = ConnectorComponentUpdateRequest & { errorContextKey?: ErrorContextKey };

/**
 * A Remote Process Group refresh session. The session belongs to the Connector and
 * Process Group it started on, and `refreshTimestamp` is the `flowRefreshed` value
 * observed when it started, or undefined if the remote has never been refreshed.
 */
export interface RefreshRemoteProcessGroupRequest {
    connectorId: string;
    processGroupId: string;
    id: string;
    refreshTimestamp?: string;
}

/**
 * Raises a label or connection above its peers. `zIndex` is the component's current value.
 */
export interface ConnectorCanvasMoveToFrontRequest {
    componentType: ComponentType.Connection | ComponentType.Label;
    id: string;
    revision: Revision;
    zIndex: number;
}

/** Response body of a paste into the current process group. */
export interface ConnectorCanvasPasteResponse {
    flow: {
        processGroups?: ProcessGroupEntity[];
        remoteProcessGroups?: RemoteProcessGroupEntity[];
        processors?: ProcessorEntity[];
        inputPorts?: PortEntity[];
        outputPorts?: PortEntity[];
        connections?: ConnectionEntity[];
        labels?: LabelEntity[];
        funnels?: FunnelEntity[];
    };
    revision: Revision;
}

export interface RefreshRemoteProcessGroupPollingDetailsRequest {
    request: RefreshRemoteProcessGroupRequest;
    polling: boolean;
}

export interface ConnectorCanvasState {
    connectorId: string;
    processGroupId: string | null;
    processGroupRevision: Revision | null;
    parentProcessGroupId: string | null;
    breadcrumb: BreadcrumbEntity | null;
    /**
     * Flow-level permissions for the currently loaded process group, from
     * `ProcessGroupFlowEntity.permissions`. Null until the first flow load completes.
     */
    permissions: Permissions | null;
    /**
     * Drain summary for the currently loaded process group, from `ProcessGroupFlowDTO.drainSummary`.
     * Null when the group is not draining.
     */
    currentProcessGroupDrainSummary: ProcessGroupDrainSummary | null;
    /** Execution engine of the currently loaded process group. Null until the first flow load completes. */
    resolvedExecutionEngine: ResolvedExecutionEngine | null;
    labels: LabelEntity[];
    funnels: FunnelEntity[];
    inputPorts: PortEntity[];
    outputPorts: PortEntity[];
    remoteProcessGroups: RemoteProcessGroupEntity[];
    processGroups: ProcessGroupEntity[];
    processors: ProcessorEntity[];
    connections: ConnectionEntity[];
    addedCache: string[];
    removedCache: string[];
    pendingAuthoritativeSnapshot: boolean;
    registryClients: RegistryClientEntity[];
    skipTransform: boolean;
    hasLoadedFlow: boolean;
    loadingStatus: 'pending' | 'loading' | 'success' | 'refresh-error' | 'error';
    error: string | null;
    parameterContext: ParameterContextEntity | null;
    saving: boolean;
    /** True while the user is dragging a palette chip toward the canvas. */
    dragging: boolean;
    refreshRpgDetails: RefreshRemoteProcessGroupPollingDetailsRequest | null;
}

export const initialConnectorCanvasState: ConnectorCanvasState = {
    connectorId: '',
    processGroupId: null,
    processGroupRevision: null,
    parentProcessGroupId: null,
    breadcrumb: null,
    permissions: null,
    currentProcessGroupDrainSummary: null,
    resolvedExecutionEngine: null,
    labels: [],
    funnels: [],
    inputPorts: [],
    outputPorts: [],
    remoteProcessGroups: [],
    processGroups: [],
    processors: [],
    connections: [],
    addedCache: [],
    removedCache: [],
    pendingAuthoritativeSnapshot: false,
    registryClients: [],
    skipTransform: false,
    hasLoadedFlow: false,
    loadingStatus: 'pending',
    error: null,
    parameterContext: null,
    saving: false,
    dragging: false,
    refreshRpgDetails: null
};
