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

package ai.badmonkey.agentspaces.agent;

import ai.badmonkey.agentspaces.agent.annotation.AgentSpec;
import ai.badmonkey.agentspaces.agent.annotation.SpaceTake;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.constraints.Constraint;
import ai.badmonkey.agentspaces.constraints.ConstraintGate;
import ai.badmonkey.agentspaces.constraints.Vocabulary;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.space.local.LocalSpace;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * D10 (owner 2026-12-10, srad/springai-callback-updates.md §10.6): the gate's look admits one candidate and narrows the
 * take to its key; the take can get another entry under that key. The binder judges what it got and gives a refused one
 * back instead of acting on it.
 */
class AgentBinderTakeJudgedTest {

    public record PaymentOrder(String claimId, long amount) {
    }

    public record Paid(String claimId, long amount) {
    }

    @AgentSpec(name = "payer", description = "Pays orders")
    public static class Payer {
        final List<Long> paid = new CopyOnWriteArrayList<>();

        @SpaceTake(space = "orders", pollTimeout = "PT0.2S", lease = "PT2S")
        public Paid pay(PaymentOrder order) {
            paid.add(order.amount());
            return new Paid(order.claimId(), order.amount());
        }
    }

    private final PeerIdentity identity = PeerIdentity.generate();
    private final LocalSpace orders = LocalSpace.builder("orders", identity.agent("host")).build();
    private final LocalSpace rules = LocalSpace.builder("constraints", identity.agent("rules")).build();
    private final AgentBinder binder = new AgentBinder(identity, GroupId.of("zJudged"), null, InstantSource.system());

    @AfterEach
    void tearDown() {
        binder.close();
        orders.close();
        rules.close();
    }

    @Test
    @Timeout(30)
    void aTakeThatGetsARefusedEntryUnderAnAdmittedKeyGivesItBack() throws Exception {
        Vocabulary v = new Vocabulary(1, "payments", 1, "h1", Map.of());
        rules.write(v, Lease.of(Duration.ofDays(1)), v.tags());
        // a big order needs a HumanApproval for its claim first; none is ever written
        Constraint c = new Constraint(1, "payments", 1, "p1", Constraint.PRECEDENCE, "HumanApproval", List.of(), "PaymentOrder",
                List.of("amount>50000"), 0, "", "field:claimId", List.of("gate"), Map.of());
        rules.write(c, Lease.of(Duration.ofDays(1)), c.tags("h1"));
        try (ConstraintGate gate = ConstraintGate.attach(rules, null, "constraints", InstantSource.system(), "g")) {
            gate.watch("orders", orders);
            binder.space("orders", orders);
            binder.constraintGate(gate);
            // the refused one first, so a take narrowed to claim c-1 meets it first
            orders.write(new PaymentOrder("c-1", 60000), Lease.of(Duration.ofMinutes(5)));
            orders.write(new PaymentOrder("c-1", 100), Lease.of(Duration.ofMinutes(5)));
            Payer payer = new Payer();
            binder.bind(payer);
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (!payer.paid.contains(100L) && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
            assertThat(payer.paid).as("the admitted order is paid").contains(100L);
            Thread.sleep(500);
            assertThat(payer.paid).as("the refused order, taken under the same key, is never paid").doesNotContain(60000L);
            // given back: its 2 s take lapses and the entry is on offer again, never paid
            long back = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (orders.readAll(Template.of(PaymentOrder.class), 10).isEmpty() && System.nanoTime() < back) {
                Thread.sleep(50);
            }
            assertThat(orders.readAll(Template.of(PaymentOrder.class), 10)).extracting(PaymentOrder::amount)
                    .as("given back").containsOnly(60000L);
            assertThat(payer.paid).doesNotContain(60000L);
            assertThat(gate.refusalCounts()).containsKey("payments/" + ConstraintGate.Decision.RULE);
        }
    }
}
