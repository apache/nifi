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
import { Router } from '@angular/router';
import { MatDialog } from '@angular/material/dialog';
import { provideMockActions } from '@ngrx/effects/testing';
import { Action } from '@ngrx/store';
import { MockStore, provideMockStore } from '@ngrx/store/testing';
import { NiFiCommon } from '@nifi/shared';
import { Observable, of, ReplaySubject, Subject, throwError } from 'rxjs';
import { describe, expect, it, vi } from 'vitest';
import { ProvenanceEventListingEffects } from './provenance-event-listing.effects';
import * as ProvenanceEventListingActions from './provenance-event-listing.actions';
import * as ErrorActions from '../../../../state/error/error.actions';
import { ProvenanceService } from '../../service/provenance.service';
import { ErrorHelper } from '../../../../service/error-helper.service';
import { ClusterService } from '../../../../service/cluster.service';
import { ConnectorService } from '../../../connectors/service/connector.service';
import { selectAbout } from '../../../../state/about/about.selectors';
import { ProvenanceEvent } from '../../../../state/shared';

interface SetupOptions {
    connectorId?: string;
    connectorState?: string;
    connectorError?: boolean;
}

function event(connectorId?: string): ProvenanceEvent {
    return { id: 'e1', eventId: 7, replayAvailable: true, connectorId } as ProvenanceEvent;
}

async function setup(options: SetupOptions = {}) {
    const actions$ = new ReplaySubject<Action>(1);
    const dialogRef = {
        componentInstance: {
            contentViewerAvailable: false,
            downloadContent: new Subject<string>(),
            viewContent: new Subject<string>(),
            replay: new Subject<void>()
        },
        afterClosed: () => new Subject<void>(),
        close: vi.fn()
    };
    const provenanceService = {
        getProvenanceEvent: vi.fn().mockReturnValue(of({ provenanceEvent: event(options.connectorId) })),
        replay: vi.fn().mockReturnValue(of({}))
    };
    const connectorService = {
        getConnector: vi.fn(
            (): Observable<unknown> =>
                options.connectorError
                    ? throwError(() => new Error('lookup failed'))
                    : of({ component: { state: options.connectorState ?? 'TROUBLESHOOTING' } })
        )
    };
    const dialog = { open: vi.fn().mockReturnValue(dialogRef) };

    await TestBed.configureTestingModule({
        providers: [
            ProvenanceEventListingEffects,
            provideMockActions(() => actions$),
            provideMockStore({ selectors: [{ selector: selectAbout, value: null }] }),
            { provide: ProvenanceService, useValue: provenanceService },
            { provide: ConnectorService, useValue: connectorService },
            { provide: ErrorHelper, useValue: { getErrorString: vi.fn().mockReturnValue('Error message') } },
            { provide: ClusterService, useValue: {} },
            { provide: NiFiCommon, useValue: {} },
            { provide: MatDialog, useValue: dialog },
            { provide: Router, useValue: { navigate: vi.fn() } }
        ]
    }).compileComponents();

    const effects = TestBed.inject(ProvenanceEventListingEffects);
    const dispatchSpy = vi.spyOn(TestBed.inject(MockStore), 'dispatch');

    const openDialog = () => {
        const subscription = effects.openProvenanceEventDialog$.subscribe();
        actions$.next(ProvenanceEventListingActions.openProvenanceEventDialog({ request: { eventId: 7 } }));
        subscription.unsubscribe();
        return dialog.open.mock.calls[0]?.[1]?.data;
    };

    return { effects, dialog, dialogRef, provenanceService, connectorService, dispatchSpy, openDialog };
}

describe('ProvenanceEventListingEffects', () => {
    describe('openProvenanceEventDialog$ replay gating', () => {
        it('allows replay for an event outside any connector', async () => {
            const { openDialog, connectorService } = await setup();

            expect(openDialog()).toEqual({ event: event(), canReplay: true });
            expect(connectorService.getConnector).not.toHaveBeenCalled();
        });

        it('allows replay for a connector event while the connector is in troubleshooting', async () => {
            const { openDialog, connectorService } = await setup({ connectorId: 'connector-1' });

            expect(openDialog()).toEqual({ event: event('connector-1'), canReplay: true });
            expect(connectorService.getConnector).toHaveBeenCalledWith('connector-1');
        });

        it('disallows replay for a connector event outside troubleshooting', async () => {
            const { openDialog } = await setup({ connectorId: 'connector-1', connectorState: 'RUNNING' });

            expect(openDialog().canReplay).toBe(false);
        });

        it('disallows replay when the connector lookup fails', async () => {
            const { openDialog } = await setup({ connectorId: 'connector-1', connectorError: true });

            expect(openDialog().canReplay).toBe(false);
        });

        it('replays a connector event when the connector is still in troubleshooting', async () => {
            const { openDialog, dialogRef, provenanceService, dispatchSpy } = await setup({
                connectorId: 'connector-1'
            });
            openDialog();

            dialogRef.componentInstance.replay.next();

            expect(provenanceService.replay).toHaveBeenCalledWith(7, undefined);
            expect(dispatchSpy).toHaveBeenCalledWith(
                ProvenanceEventListingActions.showOkDialog({
                    title: 'Provenance',
                    message: 'Successfully submitted replay request.'
                })
            );
        });

        it('does not replay when the connector left troubleshooting while the dialog was open', async () => {
            const { openDialog, dialogRef, provenanceService, connectorService, dispatchSpy } = await setup({
                connectorId: 'connector-1'
            });
            openDialog();
            connectorService.getConnector.mockReturnValue(of({ component: { state: 'RUNNING' } }));

            dialogRef.componentInstance.replay.next();

            expect(provenanceService.replay).not.toHaveBeenCalled();
            expect(dispatchSpy).toHaveBeenCalledWith(
                ErrorActions.snackBarError({
                    error: 'Replay is only available while the connector is in troubleshooting.'
                })
            );
        });
    });
});
