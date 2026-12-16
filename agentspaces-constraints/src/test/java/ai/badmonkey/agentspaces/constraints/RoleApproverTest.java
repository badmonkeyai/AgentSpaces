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

package ai.badmonkey.agentspaces.constraints;

import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.constraints.ApprovalVerifier.Outcome;
import ai.badmonkey.agentspaces.constraints.ApprovalVerifier.Result;
import ai.badmonkey.agentspaces.constraints.BoundApprovalTest.Refund;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import org.junit.jupiter.api.Test;

import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static ai.badmonkey.agentspaces.constraints.BoundApprovalTest.refunds;
import static ai.badmonkey.agentspaces.constraints.ConstraintGateTest.publish;
import static ai.badmonkey.agentspaces.constraints.ConstraintGateTest.space;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * srad/springai-callback-updates.md §10.16, SCU-R-07 to R-10: a unit's approver is a desk or a role. A writer that holds
 * the role performs the B with no approval; anyone else needs a role holder's approval; with no warrants, no role is
 * proven.
 */
class RoleApproverTest {

    private static final AgentId SELF = PeerIdentity.generate().agent("tools");

    private static Optional<Set<String>> holding(AgentId agent, AgentId holder) {
        return Optional.of(agent.equals(holder) ? Set.of("member", "refund-lead") : Set.of("member"));
    }

    @Test
    void anApproverNamesADeskOrARole() {
        assertThat(Constraint.namesRole("role:refund-lead")).isTrue();
        assertThat(Constraint.roleOf("role: refund-lead ")).isEqualTo("refund-lead");
        assertThat(Constraint.namesRole("role:")).as("a role with no name is a desk name, which no desk has").isFalse();
        assertThat(Constraint.namesRole("#refund")).isFalse();
        assertThat(Constraint.roleOf("aspace://g/asset/p/refund")).isEmpty();
        assertThat(Constraint.namesRole(null)).isFalse();
    }

    @Test
    void aWriterThatHoldsTheRolePerformsTheBWithNoApproval() {
        Space constraints = space("constraints");
        publish(constraints, refunds("role:refund-lead"));
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", InstantSource.system(), "g")) {
            gate.roles(agent -> holding(agent, SELF), SELF);
            assertThat(gate.beforeResult(new Refund("c-1", "B-220", 180, ""), null, Map.of()).admitted())
                    .as("the authorized user performs it").isTrue();
            // a dry check cannot know who will write the entry: it still says a role holder decides
            ConstraintGate.Decision dry = gate.check(new Refund("c-1", "B-220", 180, ""), null, Map.of(), Event.Kind.WRITTEN);
            assertThat(dry.kind()).isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
            assertThat(dry.desk()).isEqualTo("role:refund-lead");
        }
    }

    @Test
    void aWriterWithoutTheRoleNeedsARoleHoldersApproval() {
        Space constraints = space("constraints");
        publish(constraints, refunds("role:refund-lead"));
        AgentId lead = PeerIdentity.generate().agent("lead");
        List<String> calls = new ArrayList<>();
        ApprovalVerifier roles = (approver, id, hash, consume) -> {
            calls.add(approver + "|" + id + "|" + consume);
            return id.equals("ok") ? Result.ok() : new Result(Outcome.PENDING, "not decided");
        };
        ApprovalVerifier desks = (approver, id, hash, consume) -> {
            throw new AssertionError("a role approval never goes to the desks");
        };
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", InstantSource.system(), "g")) {
            gate.roles(agent -> holding(agent, lead), SELF).approvals(ApprovalVerifier.byApprover(desks, roles));
            ConstraintGate.Decision none = gate.beforeResult(new Refund("c-1", "B-220", 180, ""), null, Map.of());
            assertThat(none.kind()).isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
            assertThat(none.reason()).contains("holder of role refund-lead").doesNotContain("no warrants");
            assertThat(gate.beforeResult(new Refund("c-1", "B-220", 180, "waiting"), null, Map.of()).kind())
                    .isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
            assertThat(gate.beforeResult(new Refund("c-1", "B-220", 180, "ok"), null, Map.of()).admitted()).isTrue();
            assertThat(calls).contains("role:refund-lead|ok|true");
            // outside the guard, no one is asked
            assertThat(gate.beforeResult(new Refund("c-2", "B-221", 80, ""), null, Map.of()).admitted()).isTrue();
        }
    }

    @Test
    void withoutWarrantsNoRoleIsProvenAndTheBIsRefused() {
        Space constraints = space("constraints");
        publish(constraints, refunds("role:refund-lead"));
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", InstantSource.system(), "g")) {
            ConstraintGate.Decision noSource = gate.beforeResult(new Refund("c-1", "B-220", 180, ""), null, Map.of());
            assertThat(noSource.admitted()).isFalse();
            assertThat(noSource.reason()).contains("no warrants");
            // a source that cannot prove roles (a group without warrants) proves none, even for the writer
            gate.roles(agent -> Optional.empty(), SELF);
            ConstraintGate.Decision unproven = gate.beforeResult(new Refund("c-1", "B-220", 180, ""), null, Map.of());
            assertThat(unproven.kind()).isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
            assertThat(unproven.reason()).contains("no warrants");
            // a failing source fails closed too
            gate.roles(agent -> {
                throw new IllegalStateException("index gone");
            }, SELF);
            assertThat(gate.beforeResult(new Refund("c-1", "B-220", 180, ""), null, Map.of()).admitted()).isFalse();
        }
    }

    @Test
    void oneVerifierSendsEachApproverToItsKind() {
        ApprovalVerifier desks = (approver, id, hash, consume) -> new Result(Outcome.ACCEPTED, "desk");
        ApprovalVerifier roles = (approver, id, hash, consume) -> new Result(Outcome.ACCEPTED, "role");
        ApprovalVerifier both = ApprovalVerifier.byApprover(desks, roles);
        assertThat(both.verify("#refund", "a", "h", false).reason()).isEqualTo("desk");
        assertThat(both.verify("role:refund-lead", "a", "h", false).reason()).isEqualTo("role");
        Result noRoles = ApprovalVerifier.byApprover(desks, null).verify("role:refund-lead", "a", "h", false);
        assertThat(noRoles.outcome()).isEqualTo(Outcome.REFUSED);
        assertThat(ApprovalVerifier.byApprover(null, roles).verify("#refund", "a", "h", false).outcome())
                .isEqualTo(Outcome.REFUSED);
    }
}
