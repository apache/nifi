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

import { Injectable, inject } from '@angular/core';
import { MatDialogRef } from '@angular/material/dialog';
import { Subscription, distinctUntilChanged, filter, map, pairwise, startWith, take } from 'rxjs';
import { Store } from '@ngrx/store';
import { ConnectorEntity, isConnectorInTroubleshooting } from '@nifi/shared';
import { selectConnectorCanvasEntity } from '../state/connector-canvas-entity/connector-canvas-entity.selectors';

/**
 * Closes dialogs that modify the Connector's flow once the Connector leaves troubleshooting,
 * since the framework rejects modifications outside of it. All tracked dialogs close together;
 * the exit toast posted by `ConnectorCanvasEntityEffects` tells the user why.
 * Dialogs are only offered while troubleshooting, so a dialog registered after the Connector
 * already left troubleshooting closes immediately.
 */
@Injectable({ providedIn: 'root' })
export class TroubleshootingDialogsService {
    private readonly store = inject(Store);
    private readonly trackedDialogs: MatDialogRef<unknown>[] = [];
    private exitSubscription: Subscription | null = null;

    closeOnTroubleshootingExit(dialogRef: MatDialogRef<unknown>): void {
        this.trackedDialogs.push(dialogRef);
        dialogRef
            .afterClosed()
            .pipe(take(1))
            .subscribe(() => this.untrack(dialogRef));

        if (this.exitSubscription === null) {
            this.exitSubscription = this.store
                .select(selectConnectorCanvasEntity)
                .pipe(
                    filter((connectorEntity): connectorEntity is ConnectorEntity => connectorEntity !== null),
                    map((connectorEntity) => isConnectorInTroubleshooting(connectorEntity)),
                    startWith(true),
                    distinctUntilChanged(),
                    pairwise(),
                    filter(([wasTroubleshooting, isTroubleshooting]) => wasTroubleshooting && !isTroubleshooting),
                    take(1)
                )
                .subscribe(() => this.closeTrackedDialogs());
            if (this.exitSubscription.closed) {
                this.exitSubscription = null;
            }
        }
    }

    private untrack(dialogRef: MatDialogRef<unknown>): void {
        const index = this.trackedDialogs.indexOf(dialogRef);
        if (index < 0) {
            return;
        }
        this.trackedDialogs.splice(index, 1);
        if (this.trackedDialogs.length === 0) {
            this.stopWatching();
        }
    }

    private closeTrackedDialogs(): void {
        const closing = this.trackedDialogs.splice(0);
        this.stopWatching();
        closing.forEach((dialogRef) => dialogRef.close());
    }

    private stopWatching(): void {
        this.exitSubscription?.unsubscribe();
        this.exitSubscription = null;
    }
}
