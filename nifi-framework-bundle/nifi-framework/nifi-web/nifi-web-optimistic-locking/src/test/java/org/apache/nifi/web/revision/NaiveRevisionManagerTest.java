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

package org.apache.nifi.web.revision;

import org.apache.nifi.authorization.user.NiFiUser;
import org.apache.nifi.web.FlowModification;
import org.apache.nifi.web.InvalidRevisionException;
import org.apache.nifi.web.Revision;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

@Timeout(30)
class NaiveRevisionManagerTest {
    private static final String FIRST_COMPONENT_ID = "first-component";
    private static final String SECOND_COMPONENT_ID = "second-component";
    private static final String CLIENT_ID = "client";

    private final NiFiUser user = mock(NiFiUser.class);

    private NaiveRevisionManager revisionManager;

    @BeforeEach
    void setRevisionManager() {
        revisionManager = new NaiveRevisionManager();
    }

    @Test
    void testNoUpdateInProgressInitially() {
        assertFalse(revisionManager.isRevisionUpdateInProgress());
        assertEquals(0, revisionManager.getRevisionUpdateCount());
    }

    @Test
    void testUpdateInProgressWhileUpdateTaskRunning() {
        final Revision revision = revisionManager.getRevision(FIRST_COMPONENT_ID);

        revisionManager.updateRevision(new StandardRevisionClaim(revision), user, () -> {
            // The update has not been counted yet, so the update must be reported as in progress
            assertTrue(revisionManager.isRevisionUpdateInProgress());
            assertEquals(0, revisionManager.getRevisionUpdateCount());
            return createUpdate(revision);
        });

        assertFalse(revisionManager.isRevisionUpdateInProgress());
        assertEquals(1, revisionManager.getRevisionUpdateCount());
    }

    @Test
    void testUpdateInProgressWhileDeleteTaskRunning() {
        final Revision revision = revisionManager.getRevision(FIRST_COMPONENT_ID);

        revisionManager.deleteRevision(new StandardRevisionClaim(revision), user, () -> {
            assertTrue(revisionManager.isRevisionUpdateInProgress());
            assertEquals(0, revisionManager.getRevisionUpdateCount());
            return null;
        });

        assertFalse(revisionManager.isRevisionUpdateInProgress());
        assertEquals(1, revisionManager.getRevisionUpdateCount());
    }

    @Test
    void testNotInProgressAfterUpdateTaskFails() {
        final Revision revision = revisionManager.getRevision(FIRST_COMPONENT_ID);

        assertThrows(IllegalStateException.class, () -> revisionManager.updateRevision(new StandardRevisionClaim(revision), user, () -> {
            assertTrue(revisionManager.isRevisionUpdateInProgress());
            throw new IllegalStateException("Update failed");
        }));

        assertFalse(revisionManager.isRevisionUpdateInProgress());
        assertEquals(0, revisionManager.getRevisionUpdateCount());
    }

    @Test
    void testNotInProgressAfterDeleteTaskFails() {
        final Revision revision = revisionManager.getRevision(FIRST_COMPONENT_ID);

        assertThrows(IllegalStateException.class, () -> revisionManager.deleteRevision(new StandardRevisionClaim(revision), user, () -> {
            assertTrue(revisionManager.isRevisionUpdateInProgress());
            throw new IllegalStateException("Delete failed");
        }));

        assertFalse(revisionManager.isRevisionUpdateInProgress());
        assertEquals(0, revisionManager.getRevisionUpdateCount());
    }

    @Test
    void testNotInProgressAfterStaleRevisionRejected() {
        final Revision staleRevision = new Revision(5L, CLIENT_ID, FIRST_COMPONENT_ID);

        assertThrows(InvalidRevisionException.class, () -> revisionManager.updateRevision(new StandardRevisionClaim(staleRevision), user, () -> createUpdate(staleRevision)));
        assertThrows(ExpiredRevisionClaimException.class, () -> revisionManager.deleteRevision(new StandardRevisionClaim(staleRevision), user, () -> null));

        assertFalse(revisionManager.isRevisionUpdateInProgress());
        assertEquals(0, revisionManager.getRevisionUpdateCount());
    }

    /**
     * An update that is waiting for another update to finish has not been counted yet either, and the other node may have
     * completed it, so it must be reported as in progress. This also verifies that there is no point at which the manager reports
     * that no update is in progress while a waiting update is handed the lock.
     */
    @Test
    void testUpdateInProgressWhileWaitingForAnotherUpdate() throws Exception {
        final Revision firstRevision = revisionManager.getRevision(FIRST_COMPONENT_ID);
        final Revision secondRevision = revisionManager.getRevision(SECOND_COMPONENT_ID);

        final CountDownLatch firstTaskStarted = new CountDownLatch(1);
        final CountDownLatch releaseFirstTask = new CountDownLatch(1);
        final CountDownLatch secondTaskStarted = new CountDownLatch(1);
        final CountDownLatch releaseSecondTask = new CountDownLatch(1);

        final ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            final Future<?> firstUpdate = executor.submit(() -> revisionManager.updateRevision(new StandardRevisionClaim(firstRevision), user, () -> {
                firstTaskStarted.countDown();
                await(releaseFirstTask);
                return createUpdate(firstRevision);
            }));
            assertTrue(firstTaskStarted.await(10, TimeUnit.SECONDS));

            final Thread[] secondUpdateThread = new Thread[1];
            final Future<?> secondUpdate = executor.submit(() -> {
                secondUpdateThread[0] = Thread.currentThread();
                return revisionManager.updateRevision(new StandardRevisionClaim(secondRevision), user, () -> {
                    secondTaskStarted.countDown();
                    await(releaseSecondTask);
                    return createUpdate(secondRevision);
                });
            });

            // Wait until the second update is blocked waiting for the first update to complete
            while (secondUpdateThread[0] == null || secondUpdateThread[0].getState() != Thread.State.BLOCKED) {
                Thread.sleep(5L);
            }

            assertTrue(revisionManager.isRevisionUpdateInProgress());
            assertEquals(0, revisionManager.getRevisionUpdateCount());

            releaseFirstTask.countDown();
            firstUpdate.get(10, TimeUnit.SECONDS);

            // The second update obtains the lock only after the first update is counted, and is still in progress
            assertTrue(secondTaskStarted.await(10, TimeUnit.SECONDS));
            assertTrue(revisionManager.isRevisionUpdateInProgress());
            assertEquals(1, revisionManager.getRevisionUpdateCount());

            releaseSecondTask.countDown();
            secondUpdate.get(10, TimeUnit.SECONDS);

            assertFalse(revisionManager.isRevisionUpdateInProgress());
            assertEquals(2, revisionManager.getRevisionUpdateCount());
        } finally {
            releaseFirstTask.countDown();
            releaseSecondTask.countDown();
            executor.shutdownNow();
        }
    }

    private RevisionUpdate<String> createUpdate(final Revision revision) {
        final Revision updatedRevision = revision.incrementRevision(CLIENT_ID);
        return new StandardRevisionUpdate<>(revision.getComponentId(), new FlowModification(updatedRevision, "user"));
    }

    private void await(final CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted waiting for latch", e);
        }
    }
}
