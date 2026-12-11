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

import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.constraints.ApprovalVerifier.Outcome;
import ai.badmonkey.agentspaces.constraints.ApprovalVerifier.Result;
import ai.badmonkey.agentspaces.constraints.ConstraintGateTest.HumanApproval;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static ai.badmonkey.agentspaces.constraints.ConstraintGateTest.publish;
import static ai.badmonkey.agentspaces.constraints.ConstraintGateTest.space;
import static org.assertj.core.api.Assertions.assertThat;

/** srad/springai-callback-updates.md SCU-R-04, R-05, A-01, A-03: a unit that names a desk admits its B by a bound approval. */
class BoundApprovalTest {

    /** The model desk's refund: the approval rides in its own field and is not part of what is approved. */
    public record Refund(String claimId, String order, double amount, String approval) {
    }

    static Constraint refunds(String desk) {
        return new Constraint(1, "rb-claims", 1, "r1", Constraint.PRECEDENCE, "HumanApproval", List.of(), "Refund",
                List.of("amount>100"), 0, "", "field:claimId", List.of("gate", "approval"), Map.of(), desk);
    }

    /** A verifier the test scripts: it records each call and answers by the approval id. */
    static final class Scripted implements ApprovalVerifier {
        final Map<String, Result> answers = new LinkedHashMap<>();
        final List<String> calls = new ArrayList<>();
        final Map<String, String> approvedHash = new LinkedHashMap<>();

        @Override
        public Result verify(String desk, String approvalId, String argsHash, boolean consume) {
            calls.add(desk + "|" + approvalId + "|" + consume);
            String bound = approvedHash.get(approvalId);
            if (bound != null && !bound.equals(argsHash)) {
                return new Result(Outcome.MISMATCH, "for another entry");
            }
            return answers.getOrDefault(approvalId, new Result(Outcome.PENDING, "not decided"));
        }
    }

    @Test
    void theBindingIsCanonicalAndLeavesTheApprovalOut() {
        Refund draft = new Refund("c-1", "B-220", 180, "");
        Refund written = new Refund("c-1", "B-220", 180.0, "inv-1");
        assertThat(ApprovalBinding.hashOf(written, null)).as("the approval field is not approved")
                .isEqualTo(ApprovalBinding.hashOf(draft, null));
        assertThat(ApprovalBinding.argumentsOf(draft, null)).isEqualTo("{\"amount\":180,\"claimId\":\"c-1\",\"order\":\"B-220\"}");
        assertThat(ApprovalBinding.hashOf(new Refund("c-1", "B-220", 1800, "inv-1"), null))
                .isNotEqualTo(ApprovalBinding.hashOf(draft, null));
        // a map and a record with the same fields bind alike, numbers by value and keys sorted
        Map<String, Object> asMap = new LinkedHashMap<>(Map.of("order", "B-220", "claimId", "c-1", "amount", new BigDecimal("180.00")));
        assertThat(ApprovalBinding.hash("ai.example.Refund#v1", asMap)).isEqualTo(ApprovalBinding.hashOf(draft, null));
        assertThat(ApprovalBinding.action("ai.example.Refund#v1")).isEqualTo("entry:Refund");
        assertThat(ApprovalBinding.arguments(Map.of("note", "a \"quoted\"\nline", "items", List.of(1, 2.50), "nested", Map.of("b", true, "a", "x"))))
                .isEqualTo("{\"items\":[1,2.5],\"nested\":{\"a\":\"x\",\"b\":true},\"note\":\"a \\\"quoted\\\"\\nline\"}");
    }

    @Test
    void theDeskFieldIsOptionalOnTheWire() {
        CborCodec codec = CborCodec.defaultCodec();
        Constraint withDesk = refunds("#refund");
        assertThat(codec.fromBytes(codec.toBytes(withDesk), Constraint.class)).isEqualTo(withDesk);
        // a unit written before the field: decoded with no desk, so its gate behaves as before
        Map<String, Object> old = new LinkedHashMap<>();
        old.put("v", 1);
        old.put("book", "rb-claims");
        old.put("version", 1);
        old.put("unit", "r1");
        old.put("template", "precedence");
        old.put("a", "HumanApproval");
        old.put("aGuard", List.of());
        old.put("b", "Refund");
        old.put("bGuard", List.of("amount>100"));
        old.put("n", 0);
        old.put("within", "");
        old.put("key", "field:claimId");
        old.put("enforcement", List.of("gate", "approval"));
        old.put("jury", Map.of());
        Constraint decoded = codec.fromBytes(codec.toBytes(old), Constraint.class);
        assertThat(decoded.desk()).isEmpty();
        assertThat(decoded.bound()).isFalse();
        assertThat(decoded.approvable()).isTrue();
        assertThat(new Constraint(1, "b", 1, "u", "precedence", "A", List.of(), "B", List.of(), 0, "", "", List.of("gate"), Map.of()).desk())
                .as("the old constructor").isEmpty();
    }

    @Test
    void aUnitThatNamesADeskAdmitsItsBOnlyByABoundApproval() throws Exception {
        Space constraints = space("constraints");
        Space approvals = space("approvals");
        publish(constraints, refunds("#refund"));
        Scripted verifier = new Scripted();
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", InstantSource.system(), "g")) {
            gate.watch("approvals", approvals);
            // under the guard: no verifier yet, so refused
            ConstraintGate.Decision none = gate.beforeResult(new Refund("c-1", "B-220", 180, "inv-1"), null, Map.of());
            assertThat(none.kind()).isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
            assertThat(none.reason()).contains("no approval verifier");
            gate.approvals(verifier);

            // an A on the key does not admit a desk-bound B: that is the hole a bound approval closes
            approvals.write(new HumanApproval("c-1", "someone"), Lease.of(Duration.ofMinutes(5)));
            Thread.sleep(100);
            ConstraintGate.Decision noApproval = gate.beforeResult(new Refund("c-1", "B-220", 180, ""), null, Map.of());
            assertThat(noApproval.kind()).isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
            assertThat(noApproval.reason()).contains("#refund").contains("approval=");
            // outside the guard: no approval needed
            assertThat(gate.beforeResult(new Refund("c-2", "B-221", 80, ""), null, Map.of()).admitted()).isTrue();

            // pending, then approved for 180: a dry check does not consume, the write does
            assertThat(gate.check(new Refund("c-1", "B-220", 180, "inv-1"), null, Map.of(), Event.Kind.WRITTEN).kind())
                    .isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
            verifier.approvedHash.put("inv-1", ApprovalBinding.hashOf(new Refund("c-1", "B-220", 180, ""), null));
            verifier.answers.put("inv-1", Result.ok());
            assertThat(gate.check(new Refund("c-1", "B-220", 180, "inv-1"), null, Map.of(), Event.Kind.WRITTEN).admitted()).isTrue();
            assertThat(verifier.calls).last().isEqualTo("#refund|inv-1|false");

            // the fooled model's 1,800 under the 180 approval
            ConstraintGate.Decision talkedUp = gate.beforeResult(new Refund("c-1", "B-220", 1800, "inv-1"), null, Map.of());
            assertThat(talkedUp.admitted()).isFalse();
            assertThat(talkedUp.kind()).isEqualTo(ConstraintGate.Decision.APPROVAL_MISMATCH);

            // the approved 180, carried by tag instead of field, is admitted and the approval is consumed
            assertThat(gate.beforeResult(new Refund("c-1", "B-220", 180, ""), null, Map.of(ApprovalBinding.TAG, "inv-1")).admitted())
                    .isTrue();
            assertThat(verifier.calls).last().isEqualTo("#refund|inv-1|true");
            // once used, the verifier says so and the gate says why
            verifier.answers.put("inv-1", new Result(Outcome.USED, "ran already"));
            assertThat(gate.beforeResult(new Refund("c-1", "B-220", 180, "inv-1"), null, Map.of()).kind())
                    .isEqualTo(ConstraintGate.Decision.APPROVAL_USED);
            // a verifier that throws fails closed
            gate.approvals((desk, id, hash, consume) -> {
                throw new IllegalStateException("desk space gone");
            });
            ConstraintGate.Decision threw = gate.beforeResult(new Refund("c-1", "B-220", 180, "inv-1"), null, Map.of());
            assertThat(threw.kind()).isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
            assertThat(threw.reason()).contains("could not be checked");
            assertThat(gate.refusalCounts()).containsKeys("rb-claims/" + ConstraintGate.Decision.APPROVAL_MISMATCH,
                    "rb-claims/" + ConstraintGate.Decision.APPROVAL_USED);
            assertThat(constraints.readAll(Template.of(ConstraintViolated.class), 50)).isNotEmpty();
        }
    }

    /** Review findings 4 and 11 (2026-12-10): one use per approval, after every unit admits; desk units always judged. */
    @Test
    void anApprovalIsUsedOnceAfterEveryUnitAdmitsAndADeskUnitIsJudgedWithoutGate() {
        Space constraints = space("constraints");
        Vocabulary v = new Vocabulary(1, "rb-claims", 1, "h1", Map.of());
        constraints.write(v, Lease.of(java.time.Duration.ofDays(1)), v.tags());
        Constraint over100 = refunds("#refund");
        Constraint over1000 = new Constraint(1, "rb-claims", 1, "r2", Constraint.PRECEDENCE, "HumanApproval", List.of(), "Refund",
                List.of("amount>1000"), 0, "", "field:claimId", List.of("gate", "approval"), Map.of(), "#refund");
        // at most one refund per claim: a third unit that can refuse after the bound ones admit
        Constraint once = new Constraint(1, "rb-claims", 1, "r3", Constraint.CARDINALITY, "Refund", List.of(), "", List.of(), 1, "",
                "field:claimId", List.of("gate"), Map.of());
        for (Constraint c : List.of(over100, over1000, once)) {
            constraints.write(c, Lease.of(java.time.Duration.ofDays(1)), c.tags("h1"));
        }
        Scripted verifier = new Scripted();
        verifier.answers.put("inv-1", Result.ok());
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", InstantSource.system(), "g")) {
            gate.approvals(verifier);
            assertThat(gate.beforeResult(new Refund("c-1", "B-1", 5000, "inv-1"), null, Map.of()).admitted())
                    .as("two bound units naming one approval").isTrue();
            assertThat(verifier.calls.stream().filter(c -> c.endsWith("|true")).count()).as("used once").isEqualTo(1);
        }
        // a later unit refuses: the approval is checked but not used
        Space lane = space("refunds");
        lane.write(new Refund("c-2", "B-2", 500, ""), Lease.of(java.time.Duration.ofMinutes(5)));
        Scripted second = new Scripted();
        second.answers.put("inv-2", Result.ok());
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", InstantSource.system(), "g")) {
            gate.watch("refunds", lane);
            gate.approvals(second);
            ConstraintGate.Decision d = gate.beforeResult(new Refund("c-2", "B-2", 500, "inv-2"), null, Map.of());
            assertThat(d.admitted()).isFalse();
            assertThat(d.unit()).isEqualTo("r3");
            assertThat(second.calls).as("checked, never used").allSatisfy(c -> assertThat(c).endsWith("|false"));
        }
        // a unit that names a desk with enforcement [approval] alone is still judged
        Space only = space("constraints-only");
        Vocabulary v2 = new Vocabulary(1, "rb-only", 1, "h2", Map.of());
        only.write(v2, Lease.of(java.time.Duration.ofDays(1)), v2.tags());
        Constraint approvalOnly = new Constraint(1, "rb-only", 1, "r9", Constraint.PRECEDENCE, "HumanApproval", List.of(), "Refund",
                List.of("amount>100"), 0, "", "field:claimId", List.of("approval"), Map.of(), "#refund");
        only.write(approvalOnly, Lease.of(java.time.Duration.ofDays(1)), approvalOnly.tags("h2"));
        try (ConstraintGate gate = ConstraintGate.attach(only, null, "constraints", InstantSource.system(), "g")) {
            assertThat(gate.beforeResult(new Refund("c-3", "B-3", 500, ""), null, Map.of()).kind())
                    .isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
        }
    }

    /** D9 (owner 2026-12-10): the approval is judged where the entry is written; a claim of the entry is not refused. */
    @Test
    void aClaimOfABoundEntryIsNotJudgedForItsApproval() throws Exception {
        Space constraints = space("constraints");
        Space refundsLane = space("refunds");
        publish(constraints, refunds("#refund"));
        Scripted verifier = new Scripted(); // knows no approval at all
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", InstantSource.system(), "g")) {
            gate.watch("refunds", refundsLane);
            gate.approvals(verifier);
            assertThat(gate.beforeResult(new Refund("c-1", "B-220", 180, ""), null, Map.of()).kind())
                    .as("the write needs the approval").isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
            refundsLane.write(new Refund("c-1", "B-220", 180, "inv-1"), Lease.of(java.time.Duration.ofMinutes(5)));
            Thread.sleep(100);
            Space.Entry<Refund> written = refundsLane.readAllEntries(Template.of(Refund.class), 1).get(0);
            assertThat(gate.beforeClaim(written).admitted()).as("a downstream step may take the written refund").isTrue();
            assertThat(gate.check(written.value(), null, Map.of(), Event.Kind.CLAIMED).admitted()).isTrue();
            assertThat(verifier.calls).as("claims never ask the desk").allSatisfy(c -> assertThat(c).endsWith("|false"));
        }
    }

    @Test
    void aUnitWithApprovalButNoDeskKeepsThePrecedence() throws Exception {
        Space constraints = space("constraints");
        Space approvals = space("approvals");
        publish(constraints, refunds(""));
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", InstantSource.system(), "g")) {
            gate.watch("approvals", approvals);
            assertThat(gate.beforeResult(new Refund("c-1", "B-220", 180, ""), null, Map.of()).kind())
                    .isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
            approvals.write(new HumanApproval("c-1", "someone"), Lease.of(Duration.ofMinutes(5)));
            Thread.sleep(100);
            assertThat(gate.beforeResult(new Refund("c-1", "B-220", 180, ""), null, Map.of()).admitted())
                    .as("no desk named: the A on the key admits it, as before").isTrue();
        }
    }
}
