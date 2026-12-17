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

package ai.badmonkey.agentspaces.connect.hitl;

import ai.badmonkey.agentspaces.api.space.EntryHandle;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.ReplicaState;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.id.PeerId;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Optional;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;

/**
 * Single-use approvals across the fleet (srad/springai-callback-updates.md SCU-A-02): a desk issues an
 * {@link ApprovalTicket} with each approving decision, and the one that acts on the approval takes it. The take names the
 * desk's issuer as the writer, so a ticket another member wrote with the same content is never the one taken.
 */
public final class HitlTickets {

    /** How long past its validity a ticket stays in the space, so a late taker finds it used, not missing. */
    static final Duration GRACE = Duration.ofMinutes(5);
    /** How long a take waits for a ticket that has not reached this replica yet before calling it used. */
    static final Duration ARRIVAL = Duration.ofSeconds(1);

    private HitlTickets() {
    }

    /**
     * Desk side: writes the ticket for an approving decision. The desk also marks the decision {@link Hitl#TICKET}
     * {@code =true} in its result, so a taker knows a ticket exists.
     *
     * @param deskSpace the space the desk takes asks in
     * @param approving the approving decision
     * @param clock     the clock
     * @return the ticket's handle
     */
    public static EntryHandle issue(Space deskSpace, Hitl.Decision approving, InstantSource clock) {
        if (!approving.approves()) {
            throw new IllegalArgumentException("a ticket is issued for an approving decision, not " + approving.verdict());
        }
        Instant now = (clock == null ? InstantSource.system() : clock).instant();
        Instant until = approving.validUntil() == null ? now.plus(Hitl.DEFAULT_VALIDITY) : approving.validUntil();
        Duration lease = Duration.between(now, until).plus(GRACE);
        return deskSpace.write(ApprovalTicket.of(approving), Lease.of(lease.isNegative() ? GRACE : lease));
    }

    /**
     * Taker side: takes the desk's ticket for an approval and completes the take, so no one else can use it.
     *
     * @param deskSpace    the space the desk takes asks in
     * @param deskIssuer   the desk's issuer, the only writer whose ticket counts
     * @param invocationId the approval
     * @param argsHash     the hash it must approve
     * @param wait         how long to wait for the take
     * @return whether this caller took it
     */
    public static boolean take(Space deskSpace, PeerId deskIssuer, String invocationId, String argsHash, Duration wait) {
        // a used (or never issued) ticket answers at once: the wait is for a take of a ticket that is here, which
        // settles in the space's window; waiting for one that is gone held a caller's own lease for nothing
        // (found 2026-12-10, srad/springai-callback-updates.md §10.4)
        // ...and a ticket still in flight is given a moment: the decision and its ticket are separate entries, and a
        // replica may hold the decision before the ticket (review finding 8). At most ARRIVAL, never the whole wait.
        if (!present(deskSpace, deskIssuer, invocationId, argsHash)) {
            Duration arrival = wait == null || wait.compareTo(ARRIVAL) > 0 ? ARRIVAL : wait;
            if (deskSpace.read(template(deskIssuer, invocationId, argsHash), arrival).isEmpty()) {
                return false;
            }
        }
        Optional<TakenEntry<ApprovalTicket>> taken = deskSpace.take(template(deskIssuer, invocationId, argsHash),
                Lease.of(Duration.ofMinutes(1)), wait);
        if (taken.isEmpty()) {
            return false;
        }
        deskSpace.complete(taken.get());
        return true;
    }

    /**
     * Whether a ticket this replica does not hold may still be on its way (srad/replica-caught-up.md §20): the desk's
     * space is still catching up here, so a missing ticket proves nothing yet, and the approval is pending, not used.
     * Once the replica has caught up, a ticket that is not here (after {@link #ARRIVAL}) was used.
     *
     * @param deskSpace the space the desk takes asks in
     * @return whether that space is still catching up on this replica
     */
    public static boolean mayStillArrive(Space deskSpace) {
        return deskSpace.replicaState() == ReplicaState.CATCHING_UP;
    }

    /** The reason a missing ticket is pending while its replica catches up. */
    static String notHereYet(Space deskSpace, String invocationId) {
        return "the ticket of " + invocationId + " is not on this replica yet: the space " + deskSpace.name()
                + " is still catching up here; ask again";
    }

    /** Whether the desk's ticket for an approval is still there, unused; reads only. */
    public static boolean present(Space deskSpace, PeerId deskIssuer, String invocationId, String argsHash) {
        return !deskSpace.readAll(template(deskIssuer, invocationId, argsHash), 1).isEmpty();
    }

    static Template<ApprovalTicket> template(PeerId deskIssuer, String invocationId, String argsHash) {
        return Template.of(ApprovalTicket.class).where("invocationId", eq(invocationId)).where("argsHash", eq(argsHash))
                .writtenBy(deskIssuer);
    }
}
