/*
 * Copyright 2026 Bad Monkey, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ai.badmonkey.agentspaces.constraints;

import java.util.Objects;

/**
 * Checks a person's approval for a unit whose B needs one (srad/springai-callback-updates.md SCU-R-04): the desk the unit
 * names, the approval the entry carries, and the hash {@link ApprovalBinding} gives the entry. The constraints module
 * defines the question; {@code agentspaces-connect-core}'s {@code HitlApprovalVerifier} answers it from the desk's
 * signed decisions and single-use tickets. A gate with no verifier refuses every bound B.
 */
@FunctionalInterface
public interface ApprovalVerifier {

    /** What the verifier found. */
    enum Outcome {
        /** The desk approved this entry, and (when consuming) its ticket is now used. */
        ACCEPTED,
        /** No decision yet, or no such desk or approval here. */
        PENDING,
        /** The desk rejected it, it expired, or the desk could not be trusted. */
        REFUSED,
        /** The desk approved another entry. */
        MISMATCH,
        /** The approval ran an entry already. */
        USED
    }

    /** The finding and its reason, for the refusal the gate gives. */
    record Result(Outcome outcome, String reason) {
        public Result {
            Objects.requireNonNull(outcome, "outcome");
            reason = reason == null ? "" : reason;
        }

        /** The approval holds. */
        public static Result ok() {
            return new Result(Outcome.ACCEPTED, "");
        }

        public boolean accepted() {
            return outcome == Outcome.ACCEPTED;
        }
    }

    /**
     * @param desk       the desk the unit names: {@code #name} or a desk card's id
     * @param approvalId the approval the entry carries: the desk ask's invocation id
     * @param argsHash   the entry's hash ({@link ApprovalBinding#hash})
     * @param consume    whether to use the approval up (a result being written); false for a claim or a dry check
     * @return the finding
     */
    Result verify(String desk, String approvalId, String argsHash, boolean consume);

    /**
     * One verifier for both kinds of approver (srad/springai-callback-updates.md §10.16): a unit that names a role
     * ({@code role:<name>}) goes to {@code roles}, and any other to {@code desks}. Either may be null, and then its kind
     * of approval is refused.
     *
     * @param desks the verifier of desks' decisions
     * @param roles the verifier of role holders' decisions
     * @return the verifier
     */
    static ByApprover byApprover(ApprovalVerifier desks, ApprovalVerifier roles) {
        return new ByApprover(desks, roles);
    }

    /**
     * The verifier {@link #byApprover} gives: desks' decisions for units that name a desk, role holders' for units that
     * name a role.
     *
     * @param desks the verifier of desks' decisions, or null
     * @param roles the verifier of role holders' decisions, or null
     */
    record ByApprover(ApprovalVerifier desks, ApprovalVerifier roles) implements ApprovalVerifier {
        @Override
        public Result verify(String approver, String approvalId, String argsHash, boolean consume) {
            ApprovalVerifier v = Constraint.namesRole(approver) ? roles : desks;
            if (v == null) {
                return new Result(Outcome.REFUSED, "no verifier on this peer for approvals of " + approver);
            }
            return v.verify(approver, approvalId, argsHash, consume);
        }
    }
}
