/*
 * Copyright 2026 Bad Monkey, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package ai.badmonkey.agentspaces.api.space;

import ai.badmonkey.agentspaces.common.id.PeerId;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;

/**
 * A replica's caught-up state and why (SPEC §7.3, <em>The caught-up state</em>; srad/replica-caught-up.md §3.1).
 *
 * @param state   the state
 * @param reason  why it is in that state
 * @param since   when it entered the state, on the space's clock; {@link Instant#EPOCH} for a local space
 * @param covers  the holders whose evidence covered this replica in the current catch-up, as of the last transition or
 *                now while catching up
 * @param holders the members in view known to hold the space, as of the last transition or now while catching up
 * @param detail  a short human line: how the last transition came about (the cover's kind, an import, a re-arm); empty
 *                when there is nothing to add
 */
public record ReplicaStatus(ReplicaState state, Reason reason, Instant since, Set<PeerId> covers,
                            Set<PeerId> holders, String detail) {

    /** Why a replica is in its state. */
    public enum Reason {
        /** A local or writer-local space, or one that is not replicated: caught up from the start. */
        LOCAL,
        /** Catching up: the evidence is not in yet. */
        PENDING,
        /** Enough holders covered this replica, one of them a keeper when a keeper holder is in view. */
        COVERED,
        /** No holder was in view for the lone bound after the later of opening and the last admission. */
        ALONE,
        /** The ceiling passed since the catch-up began; logged as a warning. */
        CEILING
    }

    /** The status of a local space: caught up, for the reason {@link Reason#LOCAL}, since the epoch. */
    public static final ReplicaStatus LOCAL = new ReplicaStatus(ReplicaState.CAUGHT_UP, Reason.LOCAL, Instant.EPOCH,
            Set.of(), Set.of(), "");

    /** Copies the sets and checks the fields. */
    public ReplicaStatus {
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(reason, "reason");
        Objects.requireNonNull(since, "since");
        covers = Set.copyOf(covers);
        holders = Set.copyOf(holders);
        detail = detail == null ? "" : detail;
    }

    /**
     * A status with no detail.
     *
     * @param state   the state
     * @param reason  the reason
     * @param since   when it entered the state
     * @param covers  the covering holders
     * @param holders the holders in view
     */
    public ReplicaStatus(ReplicaState state, Reason reason, Instant since, Set<PeerId> covers, Set<PeerId> holders) {
        this(state, reason, since, covers, holders, "");
    }
}
