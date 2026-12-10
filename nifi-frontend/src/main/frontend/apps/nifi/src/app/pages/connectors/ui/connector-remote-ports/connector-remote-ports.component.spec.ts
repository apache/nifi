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

import { NO_ERRORS_SCHEMA } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { MockStore, provideMockStore } from '@ngrx/store/testing';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ComponentType, ConnectorEntity, RemoteProcessGroupEntity, selectRouteParams } from '@nifi/shared';
import { ConnectorRemotePortsComponent } from './connector-remote-ports.component';
import { initialRemotePortsState, RemotePort, RemotePortsState } from '../../../../state/remote-ports';
import {
    loadRemotePorts,
    resetRemotePortsState,
    updateRemotePortRunStatus
} from '../../../../state/remote-ports/remote-ports.actions';
import { selectRemotePorts, selectRemotePortsState } from '../../../../state/remote-ports/remote-ports.selectors';
import { loadConnectorEntity } from '../../state/connector-canvas-entity/connector-canvas-entity.actions';
import { selectConnectorCanvasEntity } from '../../state/connector-canvas-entity/connector-canvas-entity.selectors';
import {
    navigateToEditConnectorRemotePort,
    openEditConnectorRemotePortDialog,
    selectConnectorRemotePort,
    startConnectorRemotePortsEntityPolling,
    stopConnectorRemotePortsEntityPolling
} from '../../state/connector-remote-ports/connector-remote-ports.actions';
import {
    selectEditedRemotePortIdFromRoute,
    selectRemotePortIdFromRoute
} from '../../state/connector-remote-ports/connector-remote-ports.selectors';

describe('ConnectorRemotePortsComponent', () => {
    const routeParams = { id: 'conn-1', processGroupId: 'pg-1', rpgId: 'rpg-1' };

    function createPort(overrides: Partial<RemotePort> = {}): RemotePort {
        return {
            id: 'port-1',
            groupId: 'rpg-1',
            concurrentlySchedulableTaskCount: 1,
            transmitting: false,
            useCompression: false,
            exists: true,
            targetRunning: true,
            connected: true,
            batchSettings: { count: 1 },
            type: ComponentType.OutputPort,
            ...overrides
        };
    }

    interface SetupOptions {
        params?: Record<string, string>;
        state?: Partial<RemotePortsState>;
        connectorState?: string | null;
        editedPortId?: string | null;
        renderTemplate?: boolean;
    }

    function setup(options: SetupOptions = {}) {
        const state: RemotePortsState = { ...initialRemotePortsState, rpgId: 'rpg-1', ...options.state };
        const connectorEntity =
            options.connectorState === null
                ? null
                : ({
                      id: 'conn-1',
                      component: { state: options.connectorState ?? 'TROUBLESHOOTING' }
                  } as ConnectorEntity);

        TestBed.configureTestingModule({
            declarations: [ConnectorRemotePortsComponent],
            providers: [
                provideRouter([]),
                provideMockStore({
                    selectors: [
                        { selector: selectRouteParams, value: options.params ?? routeParams },
                        { selector: selectRemotePortsState, value: state },
                        { selector: selectRemotePorts, value: state.ports },
                        { selector: selectRemotePortIdFromRoute, value: null },
                        { selector: selectEditedRemotePortIdFromRoute, value: options.editedPortId ?? null },
                        { selector: selectConnectorCanvasEntity, value: connectorEntity }
                    ]
                })
            ],
            schemas: options.renderTemplate ? [NO_ERRORS_SCHEMA] : []
        });
        if (!options.renderTemplate) {
            TestBed.overrideComponent(ConnectorRemotePortsComponent, { set: { template: '' } });
        }

        const store = TestBed.inject(MockStore);
        const dispatch = vi.spyOn(store, 'dispatch');
        const fixture = TestBed.createComponent(ConnectorRemotePortsComponent);
        return { component: fixture.componentInstance, dispatch, fixture, store };
    }

    afterEach(() => {
        TestBed.resetTestingModule();
    });

    it('should load the ports and connector entity and start polling on mount', () => {
        const { dispatch } = setup();

        expect(dispatch).toHaveBeenCalledWith(loadRemotePorts({ request: { rpgId: 'rpg-1' } }));
        expect(dispatch).toHaveBeenCalledWith(loadConnectorEntity({ connectorId: 'conn-1' }));
        expect(dispatch).toHaveBeenCalledWith(startConnectorRemotePortsEntityPolling({ connectorId: 'conn-1' }));
    });

    it('should not load without a Remote Process Group in the route', () => {
        const { dispatch } = setup({ params: { id: 'conn-1', processGroupId: 'pg-1' } });

        expect(dispatch).not.toHaveBeenCalled();
    });

    it('should stop polling and reset the state on destroy', () => {
        const { dispatch, fixture } = setup();

        fixture.destroy();

        expect(dispatch).toHaveBeenCalledWith(stopConnectorRemotePortsEntityPolling());
        expect(dispatch).toHaveBeenCalledWith(resetRemotePortsState());
    });

    it('should map table outputs to page actions', () => {
        const { component, dispatch } = setup();
        const port = createPort();

        component.selectPort(port);
        component.configurePort(port);
        component.refreshRemotePorts();

        expect(dispatch).toHaveBeenCalledWith(selectConnectorRemotePort({ request: { portId: 'port-1' } }));
        expect(dispatch).toHaveBeenCalledWith(navigateToEditConnectorRemotePort({ request: { portId: 'port-1' } }));
        expect(dispatch).toHaveBeenLastCalledWith(loadRemotePorts({ request: { rpgId: 'rpg-1' } }));
    });

    it.each([
        [false, 'TRANSMITTING'],
        [true, 'STOPPED']
    ] as const)('should toggle a port transmitting=%s to %s', (transmitting, runStatus) => {
        const { component, dispatch } = setup();

        component.toggleTransmission(createPort({ transmitting }));

        expect(dispatch).toHaveBeenCalledWith(
            updateRemotePortRunStatus({
                request: { rpgId: 'rpg-1', portId: 'port-1', portType: ComponentType.OutputPort, state: runStatus }
            })
        );
    });

    it.each([
        ['TROUBLESHOOTING', true],
        ['RUNNING', false]
    ])('should report troubleshooting for a %s connector', (connectorState, expected) => {
        const { component } = setup({ connectorState });

        expect(component.inTroubleshooting()).toBe(expected);
    });

    function createRpg(canWrite: boolean, canOperate: boolean): RemoteProcessGroupEntity {
        return {
            id: 'rpg-1',
            permissions: { canRead: true, canWrite },
            operatePermissions: { canRead: true, canWrite: canOperate }
        } as RemoteProcessGroupEntity;
    }

    it.each([
        [true, true, true, true],
        [false, true, false, true],
        [false, false, false, false]
    ])(
        'should derive permissions from the group (write=%s, operate=%s)',
        (canWrite, canOperate, expectedModify, expectedOperate) => {
            const { component } = setup({ state: { rpg: createRpg(canWrite, canOperate) } });

            expect(component.canModifyPorts()).toBe(expectedModify);
            expect(component.canOperatePorts()).toBe(expectedOperate);
        }
    );

    it('should not allow changes outside troubleshooting', () => {
        const { component } = setup({ connectorState: 'RUNNING', state: { rpg: createRpg(true, true) } });

        expect(component.canModifyPorts()).toBe(false);
        expect(component.canOperatePorts()).toBe(false);
    });

    it('should not report troubleshooting before the connector loads', () => {
        const { component } = setup({ connectorState: null });

        expect(component.inTroubleshooting()).toBe(false);
    });

    it('should show the placeholder only until the first load resolves', () => {
        const { component: loading } = setup({ state: { status: 'loading' } });
        expect(loading.isInitialLoading()).toBe(true);

        TestBed.resetTestingModule();
        const { component: loaded } = setup({ state: { status: 'loading', hasAttemptedLoad: true } });
        expect(loaded.isInitialLoading()).toBe(false);
    });

    it('should open the edit dialog for a deep linked port once it is loaded', () => {
        const { dispatch, store } = setup({ editedPortId: 'port-1' });
        expect(dispatch).not.toHaveBeenCalledWith(openEditConnectorRemotePortDialog({ request: { portId: 'port-1' } }));

        store.overrideSelector(selectRemotePorts, [createPort()]);
        store.refreshState();

        expect(dispatch).toHaveBeenCalledWith(openEditConnectorRemotePortDialog({ request: { portId: 'port-1' } }));
    });

    it('should wait for the connector before opening a deep linked edit', () => {
        const { dispatch, store } = setup({
            editedPortId: 'port-1',
            connectorState: null,
            state: { ports: [createPort()] }
        });
        const openDialog = openEditConnectorRemotePortDialog({ request: { portId: 'port-1' } });
        store.overrideSelector(selectRemotePorts, [createPort()]);
        store.refreshState();
        expect(dispatch).not.toHaveBeenCalledWith(openDialog);

        store.overrideSelector(selectConnectorCanvasEntity, {
            id: 'conn-1',
            component: { state: 'TROUBLESHOOTING' }
        } as ConnectorEntity);
        store.refreshState();

        expect(dispatch).toHaveBeenCalledWith(openDialog);
    });

    it('should reopen the edit dialog when the same port is edited again', () => {
        const { dispatch, store } = setup({ editedPortId: 'port-1', state: { ports: [createPort()] } });
        store.overrideSelector(selectEditedRemotePortIdFromRoute, null);
        store.refreshState();
        dispatch.mockClear();

        store.overrideSelector(selectEditedRemotePortIdFromRoute, 'port-1');
        store.refreshState();

        expect(dispatch).toHaveBeenCalledWith(openEditConnectorRemotePortDialog({ request: { portId: 'port-1' } }));
    });

    it('should render only the placeholder during the initial load', () => {
        const { fixture } = setup({ state: { status: 'loading', hasAttemptedLoad: false }, renderTemplate: true });
        fixture.detectChanges();
        const element: HTMLElement = fixture.nativeElement;

        expect(element.querySelector('ngx-skeleton-loader')).toBeTruthy();
        expect(element.querySelector('remote-port-table')).toBeNull();
        expect(element.textContent).not.toContain('URLs');
    });
});
