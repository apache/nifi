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
package org.apache.nifi.controller.repository;

import org.apache.nifi.components.state.StateMap;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * A state update that a Process Session holds until it is committed. The update always provides the full state as the session sees it,
 * along with the state that the session retrieved from the State Manager before it made its first pending update for the same scope.
 * When the update was made only by patching state, it also provides the patches, so that only the patches need to be sent to the
 * State Manager on commit.
 */
final class SessionStateUpdate {
    private final StateMap stateMap;
    private final StateMap retrievedStateMap;
    private final Map<String, String> patches;

    private SessionStateUpdate(final StateMap stateMap, final StateMap retrievedStateMap, final Map<String, String> patches) {
        this.stateMap = stateMap;
        this.retrievedStateMap = retrievedStateMap;
        this.patches = patches;
    }

    /**
     * Creates an update that replaces the whole state with the given state
     *
     * @param stateMap the new state
     * @param retrievedStateMap the state that the session retrieved from the State Manager before it made its first pending update for the same scope,
     *                          including an update held by a checkpoint
     * @return an update that replaces the whole state
     */
    static SessionStateUpdate createWholeStateUpdate(final StateMap stateMap, final StateMap retrievedStateMap) {
        return new SessionStateUpdate(stateMap, retrievedStateMap, null);
    }

    /**
     * Creates an update that changes only the keys in the given patches
     *
     * @param stateMap the full state that results from applying the patches
     * @param retrievedStateMap the state that the session retrieved from the State Manager before it made its first pending update for the same scope,
     *                          including an update held by a checkpoint
     * @param patches the keys to change, where a {@code null} value means that the key is removed
     * @return an update that changes only the keys in the given patches
     */
    static SessionStateUpdate createPatchUpdate(final StateMap stateMap, final StateMap retrievedStateMap, final Map<String, String> patches) {
        // Map.copyOf does not allow null values, which are needed to indicate removed keys
        return new SessionStateUpdate(stateMap, retrievedStateMap, Collections.unmodifiableMap(new HashMap<>(patches)));
    }

    /**
     * @return the full state as the session sees it once this update is applied
     */
    StateMap getStateMap() {
        return stateMap;
    }

    /**
     * @return the state exactly as the State Manager returned it to the session before the session made its first pending update for the same
     *         scope, including an update held by a checkpoint. Later updates in the same session keep this state rather than retrieving it again,
     *         so that the commit can tell whether another writer stored state at any point after the session first retrieved it. A whole-state
     *         update is stored only if the State Manager still holds this state when the session commits. The same instance must be given back
     *         to the State Manager, because some State Providers recognize the state by its instance or by details that only their own
     *         instances carry.
     */
    StateMap getRetrievedStateMap() {
        return retrievedStateMap;
    }

    /**
     * @return an unmodifiable map of the keys to change, where a {@code null} value means that the key is removed, or {@code null} if this update
     *         replaces the whole state
     */
    Map<String, String> getPatches() {
        return patches;
    }
}
