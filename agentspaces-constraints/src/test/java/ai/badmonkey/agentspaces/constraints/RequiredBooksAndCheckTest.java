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
import ai.badmonkey.agentspaces.constraints.ConstraintGateTest.HumanApproval;
import ai.badmonkey.agentspaces.constraints.ConstraintGateTest.PaymentOrder;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;

import static ai.badmonkey.agentspaces.constraints.ConstraintGateTest.publish;
import static ai.badmonkey.agentspaces.constraints.ConstraintGateTest.space;
import static org.assertj.core.api.Assertions.assertThat;

/** srad/springai-callback-updates.md SCU-R-01 to R-03, R-06: required books fail closed; the dry check records nothing. */
class RequiredBooksAndCheckTest {

    static Constraint approvable() {
        return new Constraint(1, "rb-claims", 1, "k1", Constraint.PRECEDENCE, "HumanApproval", List.of(), "PaymentOrder",
                List.of("amount>50000"), 0, "", "field:claimId", List.of("gate", "approval"), Map.of());
    }

    static Constraint gateOnly() {
        return new Constraint(1, "rb-claims", 1, "k1", Constraint.PRECEDENCE, "HumanApproval", List.of(), "PaymentOrder",
                List.of("amount>50000"), 0, "", "field:claimId", List.of("gate"), Map.of());
    }

    static int violations(Space constraints) {
        return constraints.readAll(Template.of(ConstraintViolated.class), 100).size();
    }

    @Test
    void aRequiredBookThatIsNotLoadedRefusesItsTypesAndOnlyThose() {
        Space constraints = space("constraints");
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", InstantSource.system(), "g")) {
            // fail-open stays the default
            assertThat(gate.beforeResult(new PaymentOrder("c-1", 60000), null, Map.of()).admitted()).isTrue();

            gate.require("rb-claims", List.of("PaymentOrder"));
            ConstraintGate.Decision d = gate.beforeResult(new PaymentOrder("c-1", 60000), null, Map.of());
            assertThat(d.admitted()).isFalse();
            assertThat(d.kind()).isEqualTo(ConstraintGate.Decision.BOOK_MISSING);
            assertThat(d.reason()).contains("rb-claims").contains("PaymentOrder");
            // the dry check gives the same answer
            assertThat(gate.check(new PaymentOrder("c-1", 100), null, Map.of(), Event.Kind.WRITTEN).kind())
                    .isEqualTo(ConstraintGate.Decision.BOOK_MISSING);
            // a type the book is not required for still fails open
            assertThat(gate.beforeResult(new HumanApproval("c-1", "alice"), null, Map.of()).admitted()).isTrue();
            // a missing book is not a unit's violation: nothing is written
            assertThat(violations(constraints)).isZero();
            assertThat(gate.refusalCounts()).containsEntry("rb-claims/" + ConstraintGate.Decision.BOOK_MISSING, 1L);

            // once the book loads, the rules judge: a small order passes, a big one needs its approval
            publish(constraints, gateOnly());
            assertThat(gate.loaded()).hasSize(1);
            assertThat(gate.beforeResult(new PaymentOrder("c-2", 100), null, Map.of()).admitted()).isTrue();
            ConstraintGate.Decision big = gate.beforeResult(new PaymentOrder("c-3", 60000), null, Map.of());
            assertThat(big.admitted()).isFalse();
            assertThat(big.kind()).isEqualTo(ConstraintGate.Decision.RULE);

            // an empty list stops requiring the book
            gate.require("rb-claims", List.of());
            assertThat(gate.required()).isEmpty();
        }
    }

    @Test
    void aLoadedVersionThatNamesNoneOfTheRequiredTypesCountsAsMissingForThem() {
        Space constraints = space("constraints");
        // the book's version arrived with a rule on another type only
        publish(constraints, new Constraint(1, "rb-claims", 1, "k9", Constraint.CARDINALITY, "Quote", List.of(), "", List.of(), 2, "",
                "field:claimId", List.of("gate"), Map.of()));
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", InstantSource.system(), "g")) {
            assertThat(gate.loaded()).hasSize(1);
            // a binder may hand a comma list over as one element
            gate.require("rb-claims", List.of("PaymentOrder,ai.badmonkey.Refund#v1"));
            assertThat(gate.required().get("rb-claims")).containsExactlyInAnyOrder("PaymentOrder", "Refund");
            assertThat(gate.beforeResult(new PaymentOrder("c-1", 1), null, Map.of()).kind())
                    .isEqualTo(ConstraintGate.Decision.BOOK_MISSING);
        }
    }

    @Test
    void theDryCheckJudgesLikeTheGateButRecordsNothing() throws Exception {
        Space constraints = space("constraints");
        Space payments = space("payments");
        publish(constraints, approvable());
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", InstantSource.system(), "g")) {
            gate.watch("payments", payments);
            ConstraintGate.Decision d = gate.check(new PaymentOrder("c-1", 60000), null, Map.of(), Event.Kind.WRITTEN);
            assertThat(d.admitted()).isFalse();
            assertThat(d.kind()).as("a refusal an approval lifts says so").isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
            assertThat(d.unit()).isEqualTo("k1");
            assertThat(d.key()).isEqualTo("c-1");
            // a draft under the guard is admitted
            assertThat(gate.check(new PaymentOrder("c-1", 100), null, Map.of(), Event.Kind.WRITTEN).admitted()).isTrue();
            // nothing recorded: no violation, no event, no refusal count; the dry checks are counted
            assertThat(violations(constraints)).isZero();
            assertThat(gate.events("c-1")).isEmpty();
            assertThat(gate.refusalCounts()).isEmpty();
            assertThat(gate.dryChecks()).isEqualTo(2);

            // the real judgement of the same entry writes the violation once and counts it under the book
            ConstraintGate.Decision real = gate.beforeResult(new PaymentOrder("c-1", 60000), null, Map.of());
            assertThat(real.kind()).isEqualTo(ConstraintGate.Decision.APPROVAL_REQUIRED);
            assertThat(violations(constraints)).isEqualTo(1);
            assertThat(gate.refusalCounts()).containsEntry("rb-claims/" + ConstraintGate.Decision.APPROVAL_REQUIRED, 1L);

            // the claim form asks about taking an entry
            payments.write(new PaymentOrder("c-5", 90000), Lease.of(Duration.ofMinutes(5)));
            Thread.sleep(100);
            assertThat(gate.check(new PaymentOrder("c-5", 90000), null, Map.of(), Event.Kind.CLAIMED).admitted()).isFalse();
            assertThat(gate.check(null, null, null, null)).isEqualTo(ConstraintGate.Decision.ADMIT);
        }
    }

    @Test
    void judgingThatThrowsFailsClosedOnlyForARequiredType() {
        Space constraints = space("constraints");
        // a guard clause the filter grammar cannot parse makes judging throw (a condition's text cannot: the engine
        // reads a malformed condition as false)
        publish(constraints, new Constraint(1, "rb-claims", 1, "k1", Constraint.PRECEDENCE, "HumanApproval", List.of(),
                "PaymentOrder", List.of("no operator here"), 0, "", "field:claimId", List.of("gate"), Map.of()));
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", InstantSource.system(), "g")) {
            assertThat(gate.loaded()).hasSize(1);
            assertThat(gate.beforeResult(new PaymentOrder("c-1", 60000), null, Map.of()).admitted())
                    .as("fail-open stays the default").isTrue();
            gate.require("rb-claims", List.of("PaymentOrder"));
            ConstraintGate.Decision d = gate.beforeResult(new PaymentOrder("c-1", 60000), null, Map.of());
            assertThat(d.admitted()).isFalse();
            assertThat(d.kind()).isEqualTo(ConstraintGate.Decision.RULE_ERROR);
        }
    }

    @Test
    void theDecisionKeepsItsOldShape() {
        ConstraintGate.Decision old = new ConstraintGate.Decision(false, "u", "k", "r");
        assertThat(old.kind()).isEqualTo(ConstraintGate.Decision.RULE);
        assertThat(new ConstraintGate.Decision(true, "u", "k", "r", "rule").kind()).isEmpty();
        assertThat(ConstraintGate.Decision.refuse("u", "k", "r").kind()).isEqualTo(ConstraintGate.Decision.RULE);
        assertThat(new ConstraintRefusedException("u", "k", "r").kind()).isEqualTo(ConstraintGate.Decision.RULE);
        assertThat(new ConstraintRefusedException("", "", "book missing", ConstraintGate.Decision.BOOK_MISSING).getMessage())
                .isEqualTo("the rule gate refuses the result: book missing");
    }
}
