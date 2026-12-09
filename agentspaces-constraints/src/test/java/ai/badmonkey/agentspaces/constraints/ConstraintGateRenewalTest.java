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

import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.space.local.LocalSpace;
import ai.badmonkey.agentspaces.test.TestClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A gate's subscriptions to its rule books and lanes are leased for an hour; the owner's loop renews them through
 * {@link ConstraintGate#renewDue(long)} (2026-12-08: nothing called {@code renew()}, so about an hour after start a gate
 * stopped hearing new rule books and lane events). A gate that missed its renewals, a machine asleep past the lease,
 * subscribes again rather than staying deaf.
 */
class ConstraintGateRenewalTest {

    private static final PeerIdentity ID = PeerIdentity.generate();

    private final TestClock clock = TestClock.startingAt(Instant.parse("2026-12-08T09:00:00Z"));

    private Space space(String name) {
        return LocalSpace.builder(name, ID.agent("t")).clock(clock).build();
    }

    private static Constraint constraint(String key) {
        return new Constraint(1, "rb-claims", 1, key, Constraint.PRECEDENCE, "HumanApproval", List.of(), "PaymentOrder",
                List.of("amount>50000"), 0, "", "field:claimId", List.of("gate", "monitor"), Map.of());
    }

    private static void vocabulary(Space constraints) {
        Vocabulary v = new Vocabulary(1, "rb-claims", 1, "h1", Map.of("big", "exists(PaymentOrder where amount > 50000)"));
        constraints.write(v, Lease.of(Duration.ofDays(1)), v.tags());
    }

    private static void publish(Space constraints, Constraint c) {
        constraints.write(c, Lease.of(Duration.ofDays(1)), c.tags("h1"));
    }

    /** Drives the gate's due work as the owner's loop would: at each due time, until {@code span} has passed. */
    private void drive(ConstraintGate gate, Duration span) {
        long end = clock.millis() + span.toMillis();
        long due = gate.renewDue(clock.millis());
        while (due <= end) {
            clock.advance(Duration.ofMillis(Math.max(1, due - clock.millis())));
            due = gate.renewDue(clock.millis());
        }
        clock.advance(Duration.ofMillis(Math.max(0, end - clock.millis())));
    }

    @Test
    void aGateRenewedByItsLoopStillHearsANewRuleBookPastTheHour() {
        Space constraints = space("constraints");
        vocabulary(constraints);
        publish(constraints, constraint("k1"));
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", clock, "g")) {
            assertThat(gate.loaded()).hasSize(1);
            drive(gate, Duration.ofMinutes(130));
            publish(constraints, constraint("k2"));
            assertThat(gate.loaded().iterator().next().constraints()).as("the second rule, published past two hours")
                    .extracting(Constraint::unit).containsExactlyInAnyOrder("k1", "k2");
        }
    }

    @Test
    void theNextRenewalIsDueWellInsideTheLease() {
        Space constraints = space("constraints");
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", clock, "g")) {
            long due = gate.renewDue(clock.millis());
            assertThat(due - clock.millis()).as("a third of the hour").isEqualTo(ConstraintGate.RENEW_EVERY.toMillis())
                    .isLessThan(Duration.ofMinutes(30).toMillis());
            assertThat(gate.renewDue(clock.millis())).as("asked early, nothing moves (DW-1)").isEqualTo(due);
        }
    }

    @Test
    void aGateThatMissedItsRenewalsSubscribesAgain() {
        Space constraints = space("constraints");
        vocabulary(constraints);
        publish(constraints, constraint("k1"));
        try (ConstraintGate gate = ConstraintGate.attach(constraints, null, "constraints", clock, "g")) {
            clock.advance(Duration.ofHours(2));   // asleep: no renewal ran, the leases lapsed
            vocabulary(constraints);   // a write lets the space drop its lapsed subscriptions
            gate.renewDue(clock.millis());   // the first run after the wake
            publish(constraints, constraint("k2"));
            assertThat(gate.loaded().iterator().next().constraints()).as("heard after the wake")
                    .extracting(Constraint::unit).containsExactlyInAnyOrder("k1", "k2");
        }
    }
}
