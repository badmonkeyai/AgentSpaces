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
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.constraints.ApprovalBinding;
import ai.badmonkey.agentspaces.constraints.ApprovalVerifier.Outcome;
import ai.badmonkey.agentspaces.constraints.ApprovalVerifier.Result;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.space.local.LocalSpace;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * srad/springai-callback-updates.md §10.16, SCU-R-09, R-10, S-13: a role holder's decision in the rules' space admits
 * exactly the entry it approved (or the one it edited), once; a decision by someone without the role, or in a group
 * that cannot prove roles, admits nothing.
 */
class RoleApprovalVerifierTest {

    public record Refund(String caseId, String order, long amount, String approval) {
    }

    private static final Instant NOW = Instant.parse("2026-12-16T12:00:00Z");
    private static final String ROLE = "role:refund-lead";

    private final PeerIdentity leadPeer = PeerIdentity.generate();
    private final AgentId lead = leadPeer.agent("lead");
    /** The rules' space, as the lead's peer writes into it. */
    private final Space rules = LocalSpace.builder("constraints", lead).build();
    private final InstantSource clock = () -> NOW;
    private final Refund draft = new Refund("B-220", "B-220", 180, "");

    private static Function<AgentId, Optional<Set<String>>> holder(AgentId who) {
        return agent -> Optional.of(agent.equals(who) ? Set.of("member", "refund-lead") : Set.of("member"));
    }

    private RoleApprovalVerifier verifier(Function<AgentId, Optional<Set<String>>> roles) {
        return new RoleApprovalVerifier(rules, roles, clock, Duration.ofMillis(300));
    }

    private Hitl.Decision decide(String id, boolean approve, Map<String, Object> edits) {
        return RoleApprovals.decide(rules, id, draft, null, "refund-lead", approve, edits, "person:lead", "receipt checked",
                Duration.ofHours(1), clock);
    }

    @Test
    void aHoldersApprovalAdmitsTheEntryItApprovedOnce() {
        Hitl.Decision d = decide("a-1", true, Map.of());
        assertThat(d.verdict()).isEqualTo(Hitl.APPROVED);
        assertThat(d.ticketed()).isTrue();
        RoleApprovalVerifier v = verifier(holder(lead));
        String hash = ApprovalBinding.hashOf(new Refund("B-220", "B-220", 180, "a-1"), null);
        assertThat(v.verify(ROLE, "a-1", hash, false).accepted()).as("a dry check uses nothing").isTrue();
        assertThat(v.verify(ROLE, "a-1", hash, true).accepted()).isTrue();
        assertThat(v.verify(ROLE, "a-1", hash, true).outcome()).isEqualTo(Outcome.USED);
        // another entry under the same approval
        decide("a-2", true, Map.of());
        assertThat(v.verify(ROLE, "a-2", ApprovalBinding.hashOf(new Refund("B-220", "B-220", 1800, "a-2"), null), true)
                .outcome()).isEqualTo(Outcome.MISMATCH);
    }

    @Test
    void anEditedDraftBindsTheApprovalToTheEditedEntry() {
        Hitl.Decision d = decide("e-1", true, Map.of("amount", 150));
        assertThat(d.verdict()).isEqualTo(Hitl.AMENDED);
        assertThat(d.approves()).isTrue();
        assertThat(d.amendedArguments()).isEqualTo("{\"amount\":150}");
        RoleApprovalVerifier v = verifier(holder(lead));
        assertThat(v.verify(ROLE, "e-1", ApprovalBinding.hashOf(new Refund("B-220", "B-220", 180, "e-1"), null), false).outcome())
                .as("the entry as first drafted is not what was approved").isEqualTo(Outcome.MISMATCH);
        assertThat(v.verify(ROLE, "e-1", ApprovalBinding.hashOf(new Refund("B-220", "B-220", 150, "e-1"), null), true).accepted())
                .isTrue();
        assertThatThrownBy(() -> decide("e-2", true, Map.of("note", "x")))
                .as("an edit changes a field the draft has (D14)").isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("no field 'note'");
    }

    @Test
    void aDecisionBySomeoneWithoutTheRoleAdmitsNothing() {
        decide("n-1", true, Map.of());
        Result r = verifier(holder(PeerIdentity.generate().agent("someone-else"))).verify(ROLE, "n-1",
                ApprovalBinding.hashOf(draft, null), true);
        assertThat(r.outcome()).isEqualTo(Outcome.REFUSED);
        assertThat(r.reason()).contains("not by a holder of role refund-lead");
        assertThat(verifier(holder(lead)).verify(ROLE, "n-1", ApprovalBinding.hashOf(draft, null), false).accepted())
                .as("the ticket is still there for the real holder").isTrue();
    }

    @Test
    void withoutWarrantsNoDecisionIsTrusted() {
        decide("w-1", true, Map.of());
        Result r = verifier(agent -> Optional.empty()).verify(ROLE, "w-1", ApprovalBinding.hashOf(draft, null), true);
        assertThat(r.outcome()).isEqualTo(Outcome.REFUSED);
        assertThat(r.reason()).contains("warrants");
    }

    @Test
    void noDecisionYetIsPendingAndARejectionRefuses() {
        RoleApprovalVerifier v = verifier(holder(lead));
        assertThat(v.verify(ROLE, "p-1", ApprovalBinding.hashOf(draft, null), false).outcome()).isEqualTo(Outcome.PENDING);
        Hitl.Decision no = decide("r-1", false, Map.of());
        assertThat(no.ticketed()).isFalse();
        Result r = v.verify(ROLE, "r-1", ApprovalBinding.hashOf(draft, null), true);
        assertThat(r.outcome()).isEqualTo(Outcome.REFUSED);
        assertThat(r.reason()).contains("rejected");
        assertThat(v.verify("#refund", "r-1", "h", false).outcome()).as("a desk is not a role").isEqualTo(Outcome.REFUSED);
    }
}
