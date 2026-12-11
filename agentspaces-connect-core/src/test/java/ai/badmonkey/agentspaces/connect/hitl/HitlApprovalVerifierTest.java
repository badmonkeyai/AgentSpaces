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

import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement.MembershipPolicy;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocation;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocationResult;
import ai.badmonkey.agentspaces.constraints.ApprovalBinding;
import ai.badmonkey.agentspaces.constraints.ApprovalVerifier.Outcome;
import ai.badmonkey.agentspaces.constraints.Constraint;
import ai.badmonkey.agentspaces.constraints.ConstraintGate;
import ai.badmonkey.agentspaces.constraints.Vocabulary;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.space.local.LocalSpace;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * srad/springai-callback-updates.md SCU-A-01 to A-04: a desk's decision on a bound ask admits exactly the entry it
 * approved, once across the fleet: the verifier the rule gate calls, two gates standing for two replicas, and the
 * connector source gate on the same tickets.
 */
class HitlApprovalVerifierTest {

    public record Refund(String claimId, String order, long amount, String approval) {
    }

    private static final Instant NOW = Instant.parse("2026-12-10T12:00:00Z");

    private final PeerIdentity deskPeer = PeerIdentity.generate();
    private final Space deskSpace = LocalSpace.builder("data", deskPeer.agent("refund-desk")).build();
    private final AssetCard desk = HitlTest.desk(deskPeer.peerId(), "refund", Map.of());
    private final InstantSource clock = () -> NOW;

    private HitlApprovalVerifier verifier() {
        return new HitlApprovalVerifier(() -> List.of(desk), () -> MembershipPolicy.INVITE, HitlClient.Trust.openCore(),
                card -> deskSpace, clock, Duration.ofMillis(300));
    }

    /** The desk's side: a decision on the ask, written by the desk's peer, with or without its ticket. */
    private String decide(AssetInvocation ask, String verdict, boolean ticket) {
        Map<String, String> result = new LinkedHashMap<>(Map.of(Hitl.VERDICT, verdict, Hitl.BY, "person:ana", Hitl.PROOF, "oidc:https://idp",
                Hitl.ARGS_HASH, ask.params().get(Hitl.ARGS_HASH), Hitl.DECIDED_AT, NOW.toString(),
                Hitl.VALID_UNTIL, NOW.plusSeconds(3600).toString()));
        if (ticket) {
            result.put(Hitl.TICKET, "true");
        }
        AssetInvocationResult r = new AssetInvocationResult(1, ask.invocationId(), "refund", "ask", true, result, null);
        deskSpace.write(r, Lease.of(Duration.ofHours(1)));
        if (ticket) {
            HitlTickets.issue(deskSpace, Hitl.Decision.of(r), clock);
        }
        return ask.invocationId();
    }

    private AssetInvocation boundAsk(Refund draft) {
        return HitlClient.ask(desk, Hitl.boundAsk(draft, null, "Refund 180 EUR for B-220?", "model-desk", Duration.ofHours(1), "case B-220"));
    }

    @Test
    void aBoundAskCarriesTheEntrysHash() {
        Refund draft = new Refund("c-1", "B-220", 180, "");
        AssetInvocation ask = boundAsk(draft);
        assertThat(ask.params().get(Hitl.ACTION)).isEqualTo("entry:Refund");
        assertThat(ask.params().get(Hitl.ARGS_HASH)).isEqualTo(ApprovalBinding.hashOf(draft, null))
                .isEqualTo(Hitl.argsHash(ask.params().get(Hitl.ACTION), ask.params().get(Hitl.ARGUMENTS)));
        assertThat(ask.params().get(Hitl.ARGUMENTS)).doesNotContain("approval");
    }

    @Test
    void theVerifierAcceptsTheApprovedEntryOnceAndSaysWhyOtherwise() {
        Refund draft = new Refund("c-1", "B-220", 180, "");
        String hash = ApprovalBinding.hashOf(draft, null);
        HitlApprovalVerifier v = verifier();
        AssetInvocation ask = boundAsk(draft);
        assertThat(v.verify("#refund", ask.invocationId(), hash, false).outcome()).isEqualTo(Outcome.PENDING);
        String id = decide(ask, Hitl.APPROVED, true);
        assertThat(v.verify("#refund", id, ApprovalBinding.hashOf(new Refund("c-1", "B-220", 1800, ""), null), true).outcome())
                .isEqualTo(Outcome.MISMATCH);
        assertThat(v.verify("#refund", id, hash, false).outcome()).as("a dry check leaves the ticket").isEqualTo(Outcome.ACCEPTED);
        assertThat(v.verify("#refund", id, hash, true).outcome()).isEqualTo(Outcome.ACCEPTED);
        assertThat(v.verify("#refund", id, hash, true).outcome()).isEqualTo(Outcome.USED);
        assertThat(v.verify("#refund", id, hash, false).outcome()).isEqualTo(Outcome.USED);

        // a desk that wrote no ticket cannot back a rule's approval
        AssetInvocation second = boundAsk(new Refund("c-2", "B-221", 150, ""));
        String untickted = decide(second, Hitl.APPROVED, false);
        assertThat(v.verify("#refund", untickted, second.params().get(Hitl.ARGS_HASH), false))
                .satisfies(r -> {
                    assertThat(r.outcome()).isEqualTo(Outcome.REFUSED);
                    assertThat(r.reason()).contains("ticket");
                });
        AssetInvocation third = boundAsk(new Refund("c-3", "B-222", 150, ""));
        assertThat(v.verify("#refund", decide(third, Hitl.REJECTED, false), third.params().get(Hitl.ARGS_HASH), false).outcome())
                .isEqualTo(Outcome.REFUSED);
        assertThat(v.verify("#nobody", id, hash, false).outcome()).isEqualTo(Outcome.REFUSED);
        HitlApprovalVerifier blind = new HitlApprovalVerifier(() -> List.of(desk), () -> MembershipPolicy.INVITE, null,
                card -> null, clock, null);
        assertThat(blind.verify("#refund", id, hash, false).outcome()).isEqualTo(Outcome.PENDING);
    }

    /** Review finding 8 (2026-12-10): a ticket that arrives after its decision is waited for briefly, not called used. */
    @Test
    void aTicketThatArrivesAfterItsDecisionIsStillTaken() throws Exception {
        Refund draft = new Refund("c-5", "B-225", 150, "");
        AssetInvocation ask = boundAsk(draft);
        Map<String, String> result = new LinkedHashMap<>(Map.of(Hitl.VERDICT, Hitl.APPROVED, Hitl.ARGS_HASH, ask.params().get(Hitl.ARGS_HASH),
                Hitl.DECIDED_AT, NOW.toString(), Hitl.VALID_UNTIL, NOW.plusSeconds(3600).toString(), Hitl.TICKET, "true"));
        AssetInvocationResult r = new AssetInvocationResult(1, ask.invocationId(), "refund", "ask", true, result, null);
        deskSpace.write(r, Lease.of(Duration.ofHours(1)));
        Thread late = Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(100); // inside the verifier's 300 ms wait
            } catch (InterruptedException e) {
                return;
            }
            HitlTickets.issue(deskSpace, Hitl.Decision.of(r), clock);
        });
        assertThat(verifier().verify("#refund", ask.invocationId(), ApprovalBinding.hashOf(draft, null), true).outcome())
                .isEqualTo(Outcome.ACCEPTED);
        late.join();
    }

    @Test
    void twoReplicasOfTheRefundToolRunOneApprovalOnce() {
        Space constraints = LocalSpace.builder("constraints", deskPeer.agent("rules")).build();
        Vocabulary vocabulary = new Vocabulary(1, "refunds", 1, "h1", Map.of());
        constraints.write(vocabulary, Lease.of(Duration.ofDays(1)), vocabulary.tags());
        Constraint rule = new Constraint(1, "refunds", 1, "r1", Constraint.PRECEDENCE, "", List.of(), "Refund", List.of("amount>100"),
                0, "", "field:claimId", List.of("gate", "approval"), Map.of(), "#refund");
        constraints.write(rule, Lease.of(Duration.ofDays(1)), rule.tags("h1"));
        try (ConstraintGate replicaA = ConstraintGate.attach(constraints, null, "constraints", clock, "a");
             ConstraintGate replicaB = ConstraintGate.attach(constraints, null, "constraints", clock, "b")) {
            replicaA.approvals(verifier()).require("refunds", List.of("Refund"));
            replicaB.approvals(verifier()).require("refunds", List.of("Refund"));
            AssetInvocation ask = boundAsk(new Refund("c-1", "B-220", 180, ""));
            String id = decide(ask, Hitl.APPROVED, true);

            ConstraintGate.Decision talkedUp = replicaA.beforeResult(new Refund("c-1", "B-220", 1800, id), null, Map.of());
            assertThat(talkedUp.kind()).isEqualTo(ConstraintGate.Decision.APPROVAL_MISMATCH);
            assertThat(replicaA.check(new Refund("c-1", "B-220", 180, id), null, Map.of(),
                    ai.badmonkey.agentspaces.constraints.Event.Kind.WRITTEN).admitted()).isTrue();
            assertThat(replicaA.beforeResult(new Refund("c-1", "B-220", 180, id), null, Map.of()).admitted()).isTrue();
            ConstraintGate.Decision again = replicaB.beforeResult(new Refund("c-1", "B-220", 180, id), null, Map.of());
            assertThat(again.admitted()).as("the other replica finds the ticket taken").isFalse();
            assertThat(again.kind()).isEqualTo(ConstraintGate.Decision.APPROVAL_USED);
            assertThat(replicaB.beforeResult(new Refund("c-9", "B-229", 50, ""), null, Map.of()).admitted())
                    .as("under the limit, no person").isTrue();
        }
    }

    @Test
    void theSourceGateUsesATicketedApprovalOnceAcrossReplicas() {
        AssetCard orders = HitlTest.tool(PeerIdentity.generate().peerId(), Map.of("hitl.refund", "#refund"));
        Map<String, String> args = Map.of("order", "o-7", "amount", "250");
        AssetInvocation ask = HitlClient.ask(desk, new HitlClient.Ask("orders#refund", Hitl.argumentsOf(args), "Refund 250?", "",
                "agent", "", Duration.ofHours(1), ""));
        String id = decide(ask, Hitl.APPROVED, true);
        Map<String, String> withId = new HashMap<>(args);
        withId.put(ApprovalGate.PARAM, id);
        AssetInvocation call = AssetInvocation.of("orders", "refund", withId);
        ApprovalGate replicaA = new ApprovalGate(() -> List.of(desk, orders), () -> MembershipPolicy.INVITE, HitlClient.Trust.openCore(),
                card -> deskSpace, clock);
        ApprovalGate replicaB = new ApprovalGate(() -> List.of(desk, orders), () -> MembershipPolicy.INVITE, HitlClient.Trust.openCore(),
                card -> deskSpace, clock);
        assertThat(replicaA.refusal(orders, call)).isEmpty();
        assertThat(replicaB.refusal(orders, call)).as("a second replica's memory never saw it; the ticket did")
                .hasValueSatisfying(r -> assertThat(r).startsWith("approval-used"));
    }
}
