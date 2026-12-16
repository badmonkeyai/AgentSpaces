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

import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocationResult;
import ai.badmonkey.agentspaces.constraints.ApprovalVerifier;
import ai.badmonkey.agentspaces.constraints.Constraint;

import java.time.Duration;
import java.time.InstantSource;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;

/**
 * The rule gate's {@link ApprovalVerifier} for units whose approver is a role (srad/springai-callback-updates.md
 * §10.16, SCU-R-09, R-10): it reads the decisions written for the approval in the rules' space (D13), keeps the one
 * whose writer holds the role, and then judges it as a desk's decision is judged ({@link HitlApprovalVerifier#judge}):
 * approving, bound to the entry's hash, valid, and its single-use ticket there. Who may decide is the only difference
 * from a desk, and the group's warrants are the only proof of a role: with none, every approval is refused.
 */
public final class RoleApprovalVerifier implements ApprovalVerifier {

    private final Space space;
    private final Function<AgentId, Optional<Set<String>>> roles;
    private final InstantSource clock;
    private final Duration takeWait;

    /**
     * @param space    the rules' space, where role holders write their decisions and tickets
     * @param roles    the roles an agent holds now; empty when the group cannot prove roles (no warrants)
     * @param clock    the clock
     * @param takeWait how long a consuming check waits to take the ticket
     */
    public RoleApprovalVerifier(Space space, Function<AgentId, Optional<Set<String>>> roles, InstantSource clock,
                                Duration takeWait) {
        this.space = Objects.requireNonNull(space, "space");
        this.roles = Objects.requireNonNull(roles, "roles");
        this.clock = clock == null ? InstantSource.system() : clock;
        this.takeWait = takeWait == null ? Duration.ofSeconds(2) : takeWait;
    }

    @Override
    public Result verify(String approver, String approvalId, String argsHash, boolean consume) {
        String role = Constraint.roleOf(approver);
        if (role.isEmpty()) {
            return new Result(Outcome.REFUSED, approver + " names no role");
        }
        List<Space.Issued<AssetInvocationResult>> written = space.readAllIssued(
                Template.of(AssetInvocationResult.class).where("invocationId", eq(approvalId)), 16);
        boolean provable = false;
        for (Space.Issued<AssetInvocationResult> w : written) {
            Optional<Set<String>> held = roles.apply(w.issuer());
            provable |= held != null && held.isPresent();
            if (held != null && held.isPresent() && held.get().contains(role)) {
                return HitlApprovalVerifier.judge(approver, Hitl.Decision.of(w.entry()), approvalId, argsHash, consume, space,
                        w.issuer().peer(), clock, takeWait);
            }
        }
        if (!written.isEmpty() && !provable) {
            return new Result(Outcome.REFUSED, "approval-role: role " + role + " is proven by the group's warrants, and"
                    + " this group has none");
        }
        if (!written.isEmpty()) {
            return new Result(Outcome.REFUSED, "approval-role: the decision on " + approvalId + " is not by a holder of"
                    + " role " + role);
        }
        return new Result(Outcome.PENDING, "no holder of role " + role + " has decided " + approvalId);
    }
}
