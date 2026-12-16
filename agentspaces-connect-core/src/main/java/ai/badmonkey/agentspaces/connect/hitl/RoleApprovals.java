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

import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocationResult;
import ai.badmonkey.agentspaces.constraints.ApprovalBinding;
import ai.badmonkey.agentspaces.constraints.Event;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A role holder's decision on a draft (srad/springai-callback-updates.md §10.16, SCU-R-09, SCU-S-13, S-14): written
 * into the rules' space as the same {@link Hitl.Decision} a desk writes, bound to the draft's hash, with its single-use
 * {@link ApprovalTicket} when it approves. The writer's own peer signs it; a rule gate accepts it only when that writer
 * holds the role ({@link RoleApprovalVerifier}). An edit changes some of the draft's fields (D14): the decision then
 * binds to the edited draft, says {@code amended}, and carries the changed fields, so the run settles the edited entry.
 */
public final class RoleApprovals {

    /** How long a role holder's approval may be used, unless the caller says otherwise. */
    public static final Duration DEFAULT_VALIDITY = Hitl.DEFAULT_VALIDITY;

    private RoleApprovals() {
    }

    /**
     * Writes a role holder's decision, and the ticket of an approving one.
     *
     * @param space      the rules' space
     * @param approvalId the approval's id (the waiting run's question)
     * @param draft      the entry the rule judged, as a record or a map of its fields
     * @param wireType   the type the gate judges it as, or null for the draft's class
     * @param role       the role the decider acts in
     * @param approve    whether the decider approves
     * @param edits      fields the decider changed, or empty; only fields the draft has (D14)
     * @param by         who decided, for the record (the writer's signature is the proof)
     * @param reason     why, or empty
     * @param validFor   how long an approval may be used
     * @param clock      the clock
     * @return the decision as written
     */
    public static Hitl.Decision decide(Space space, String approvalId, Object draft, String wireType, String role,
                                       boolean approve, Map<String, Object> edits, String by, String reason, Duration validFor,
                                       InstantSource clock) {
        Objects.requireNonNull(space, "space");
        Objects.requireNonNull(approvalId, "approvalId");
        Objects.requireNonNull(draft, "draft");
        Map<String, Object> changed = edits == null ? Map.of() : edits;
        String wire = wireType == null || wireType.isBlank() ? draft.getClass().getName() : wireType;
        Event e = Event.of(draft, wire, Map.of(), Instant.EPOCH, Event.Kind.WRITTEN);
        Map<String, Object> fields = new LinkedHashMap<>(e.fields());
        for (Map.Entry<String, Object> edit : changed.entrySet()) {
            if (!fields.containsKey(edit.getKey()) || ApprovalBinding.FIELD.equals(edit.getKey())) {
                throw new IllegalArgumentException("an edit changes a field the draft has; " + Event.simpleName(e.type())
                        + " has no field '" + edit.getKey() + "' to edit");
            }
            fields.put(edit.getKey(), edit.getValue());
        }
        Instant now = (clock == null ? InstantSource.system() : clock).instant();
        Map<String, String> result = new LinkedHashMap<>();
        result.put(Hitl.VERDICT, !approve ? Hitl.REJECTED : changed.isEmpty() ? Hitl.APPROVED : Hitl.AMENDED);
        result.put(Hitl.BY, by == null ? "" : by);
        result.put(Hitl.PROOF, "role:" + role);
        result.put(Hitl.CHANNEL, "role");
        result.put(Hitl.REASON, reason == null ? "" : reason);
        result.put(Hitl.ARGS_HASH, ApprovalBinding.hash(e.type(), fields));
        if (!changed.isEmpty()) {
            result.put(Hitl.AMENDED_ARGUMENTS, ApprovalBinding.arguments(changed));
        }
        result.put(Hitl.DECIDED_AT, now.toString());
        result.put(Hitl.VALID_UNTIL, now.plus(validFor == null ? DEFAULT_VALIDITY : validFor).toString());
        if (approve) {
            result.put(Hitl.TICKET, "true");
        }
        AssetInvocationResult written = new AssetInvocationResult(1, approvalId, "role:" + role, "decide", true, result, null);
        Hitl.Decision decision = Hitl.Decision.of(written);
        if (approve) {
            HitlTickets.issue(space, decision, clock); // the ticket first, so a gate never sees a ticketed decision without it
        }
        Duration keep = Duration.between(now, decision.validUntil() == null ? now.plus(DEFAULT_VALIDITY) : decision.validUntil())
                .plus(Duration.ofMinutes(5));
        space.write(written, Lease.of(keep.isNegative() ? Duration.ofMinutes(5) : keep));
        return decision;
    }
}
