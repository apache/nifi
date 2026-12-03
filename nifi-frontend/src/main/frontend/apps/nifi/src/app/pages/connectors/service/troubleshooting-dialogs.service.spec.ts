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

import { TestBed } from '@angular/core/testing';
import { MatDialogRef } from '@angular/material/dialog';
import { Subject } from 'rxjs';
import { MockStore, provideMockStore } from '@ngrx/store/testing';
import { ConnectorEntity } from '@nifi/shared';
import { ErrorContextKey } from '../../../state/error';
import * as ErrorActions from '../../../state/error/error.actions';
import { selectConnectorCanvasEntity } from '../state/connector-canvas-entity/connector-canvas-entity.selectors';
import { TROUBLESHOOTING_ENDED_MESSAGE, TroubleshootingDialogsService } from './troubleshooting-dialogs.service';

describe('TroubleshootingDialogsService', () => {
    function connector(state: string): ConnectorEntity {
        return { id: 'connector-1', component: { state } } as ConnectorEntity;
    }

    function dialog() {
        const closed$ = new Subject<void>();
        const dialogRef = {
            afterClosed: () => closed$.asObservable(),
            close: vi.fn(() => closed$.next())
        };
        return dialogRef as unknown as MatDialogRef<unknown> & { close: ReturnType<typeof vi.fn> };
    }

    function setup(initialState = 'TROUBLESHOOTING') {
        TestBed.configureTestingModule({ providers: [provideMockStore()] });
        const store = TestBed.inject(MockStore);
        store.overrideSelector(selectConnectorCanvasEntity, connector(initialState));
        const dispatch = vi.spyOn(store, 'dispatch');
        const service = TestBed.inject(TroubleshootingDialogsService);

        const transitionTo = (state: string) => {
            store.overrideSelector(selectConnectorCanvasEntity, connector(state));
            store.refreshState();
        };
        return { service, dispatch, transitionTo };
    }

    function banner(context: ErrorContextKey) {
        return ErrorActions.addBannerError({ errorContext: { errors: [TROUBLESHOOTING_ENDED_MESSAGE], context } });
    }

    it('closes every tracked dialog and posts one banner when troubleshooting ends', () => {
        const { service, dispatch, transitionTo } = setup();
        const first = dialog();
        const second = dialog();
        service.closeOnTroubleshootingExit(first, ErrorContextKey.CONNECTOR_CANVAS);
        service.closeOnTroubleshootingExit(second, ErrorContextKey.CONTROLLER_SERVICES);

        transitionTo('STOPPED');

        expect(first.close).toHaveBeenCalledTimes(1);
        expect(second.close).toHaveBeenCalledTimes(1);
        expect(dispatch).toHaveBeenCalledTimes(1);
        expect(dispatch).toHaveBeenCalledWith(banner(ErrorContextKey.CONNECTOR_CANVAS));
    });

    it('does nothing while the Connector stays in troubleshooting', () => {
        const { service, dispatch, transitionTo } = setup();
        const tracked = dialog();
        service.closeOnTroubleshootingExit(tracked, ErrorContextKey.CONNECTOR_CANVAS);

        transitionTo('TROUBLESHOOTING');

        expect(tracked.close).not.toHaveBeenCalled();
        expect(dispatch).not.toHaveBeenCalled();
    });

    it('closes a dialog opened after the Connector already left troubleshooting', () => {
        const { service, dispatch } = setup('STOPPED');
        const tracked = dialog();
        service.closeOnTroubleshootingExit(tracked, ErrorContextKey.CONNECTOR_CANVAS);

        expect(tracked.close).toHaveBeenCalledTimes(1);
        expect(dispatch).toHaveBeenCalledTimes(1);
        expect(dispatch).toHaveBeenCalledWith(banner(ErrorContextKey.CONNECTOR_CANVAS));
    });

    it('tracks dialogs opened after an immediate close', () => {
        const { service, dispatch, transitionTo } = setup('STOPPED');
        service.closeOnTroubleshootingExit(dialog(), ErrorContextKey.CONNECTOR_CANVAS);
        dispatch.mockClear();

        transitionTo('TROUBLESHOOTING');
        const reopened = dialog();
        service.closeOnTroubleshootingExit(reopened, ErrorContextKey.CONNECTOR_CANVAS);
        transitionTo('STOPPED');

        expect(reopened.close).toHaveBeenCalledTimes(1);
        expect(dispatch).toHaveBeenCalledWith(banner(ErrorContextKey.CONNECTOR_CANVAS));
    });

    it('posts no banner once every tracked dialog has closed', () => {
        const { service, dispatch, transitionTo } = setup();
        const tracked = dialog();
        service.closeOnTroubleshootingExit(tracked, ErrorContextKey.CONNECTOR_CANVAS);
        tracked.close();
        tracked.close.mockClear();

        transitionTo('STOPPED');

        expect(tracked.close).not.toHaveBeenCalled();
        expect(dispatch).not.toHaveBeenCalled();
    });

    it('tracks dialogs opened after a previous troubleshooting exit', () => {
        const { service, dispatch, transitionTo } = setup();
        service.closeOnTroubleshootingExit(dialog(), ErrorContextKey.CONNECTOR_CANVAS);
        transitionTo('STOPPED');
        dispatch.mockClear();

        transitionTo('TROUBLESHOOTING');
        const reopened = dialog();
        service.closeOnTroubleshootingExit(reopened, ErrorContextKey.CONNECTOR_CANVAS);
        transitionTo('STOPPED');

        expect(reopened.close).toHaveBeenCalledTimes(1);
        expect(dispatch).toHaveBeenCalledWith(banner(ErrorContextKey.CONNECTOR_CANVAS));
    });
});
