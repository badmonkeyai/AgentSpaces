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
package ai.badmonkey.agentspaces.space.replicated;

import ai.badmonkey.agentspaces.api.space.ReplicaState;
import ai.badmonkey.agentspaces.api.space.ReplicaStatus;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.space.local.LocalSpace;
import ai.badmonkey.agentspaces.test.VirtualTime;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.HOUR;
import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.deep;
import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.write;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * T11 of srad/replica-caught-up.md §7, the API's own paths (SPEC §7.3, §3.1 of the design): a listener registered
 * while caught up runs inline on the caller's thread before the call returns; a removed listener never runs; a throwing
 * listener is logged and dropped without stopping the others; {@code awaitCaughtUp} answers false at its deadline on
 * a virtual clock and true when the state turns; the per-agent view forwards all five; a local space and the defaults
 * answer caught up. And T12's core form: a reader that answers "unavailable" until its replica is caught up never acts
 * on a partial set.
 */
@Timeout(300)
class CatchUpApiTest {

    @Test
    void listenersRunOnceInlineWhenCaughtUpAndAThrowingOneIsLoggedAndDropped() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpApi1")) {
                CatchUpFleet.Node r = fleet.node("r");
                ReplicatedSpace replica = fleet.space(r);
                AtomicInteger kept = new AtomicInteger();
                AtomicInteger removed = new AtomicInteger();
                AtomicInteger afterThrow = new AtomicInteger();
                List<ReplicaState> states = new CopyOnWriteArrayList<>();
                List<LogRecord> warnings = new CopyOnWriteArrayList<>();
                Logger logger = Logger.getLogger(ReplicatedSpace.class.getName());
                Handler handler = new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getLevel().intValue() >= java.util.logging.Level.WARNING.intValue()) {
                            warnings.add(record);
                        }
                    }

                    @Override
                    public void flush() {
                    }

                    @Override
                    public void close() {
                    }
                };
                logger.addHandler(handler);
                try {
                    replica.onCaughtUp(kept::incrementAndGet);
                    AutoCloseable gone = replica.onCaughtUp(removed::incrementAndGet);
                    replica.onCaughtUp(() -> {
                        throw new IllegalStateException("a listener that throws");
                    });
                    replica.onCaughtUp(afterThrow::incrementAndGet);
                    replica.onReplicaState(states::add);
                    gone.close();
                    assertThat(fleet.until(Duration.ofMinutes(1),
                            () -> replica.replicaState() == ReplicaState.CAUGHT_UP)).isNotNegative();
                    fleet.run(Duration.ofSeconds(5));
                    assertThat(kept).hasValue(1);
                    assertThat(removed).as("a removed listener never runs").hasValue(0);
                    assertThat(afterThrow).as("a throwing listener stops nobody").hasValue(1);
                    assertThat(states).containsExactly(ReplicaState.CAUGHT_UP);
                    assertThat(warnings).anySatisfy(w -> assertThat(w.getMessage()).contains("listener threw"));

                    AtomicReference<Thread> ranOn = new AtomicReference<>();
                    replica.onCaughtUp(() -> ranOn.set(Thread.currentThread()));
                    assertThat(ranOn.get()).as("inline, before onCaughtUp returns, on the caller's thread")
                            .isSameAs(Thread.currentThread());
                } finally {
                    logger.removeHandler(handler);
                }
            }
        });
    }

    @Test
    void awaitCaughtUpAnswersFalseAtItsDeadlineAndTrueWhenTheStateTurns() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpApi2")) {
                CatchUpFleet.Node r = fleet.node("r");
                ReplicatedSpace replica = fleet.space(r);
                // nothing ticks the node while the wait runs, so the state cannot turn: the deadline is the answer
                VirtualTime.Outcome<Boolean> timeout = fleet.clock.run(Duration.ofMillis(100), Duration.ofSeconds(30),
                        () -> replica.awaitCaughtUp(Duration.ofSeconds(5)));
                assertThat(timeout.value()).isFalse();
                assertThat(timeout.took()).isEqualTo(Duration.ofSeconds(5));

                CompletableFuture<VirtualTime.Outcome<Boolean>> waiting =
                        fleet.clock.start(() -> replica.awaitCaughtUp(Duration.ofMinutes(5)));
                assertThat(fleet.until(Duration.ofMinutes(1), waiting::isDone)).isNotNegative();
                assertThat(waiting.get().value()).isTrue();
                assertThat(replica.replicaStatus().reason()).isEqualTo(ReplicaStatus.Reason.ALONE);
                assertThat(replica.awaitCaughtUp(Duration.ZERO)).as("caught up: at once").isTrue();
            }
        });
    }

    @Test
    void theViewForwardsEveryMethodAndLocalSpacesAndTheDefaultsAnswerCaughtUp() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpApi3")) {
                CatchUpFleet.Node r = fleet.node("r");
                ReplicatedSpace replica = fleet.space(r);
                Space view = replica.as(r.identity().agentIdentity("other"));
                assertThat(view).isNotSameAs(replica);
                assertThat(view.replicaState()).isEqualTo(ReplicaState.CATCHING_UP);
                AtomicInteger viaView = new AtomicInteger();
                view.onCaughtUp(viaView::incrementAndGet);
                List<ReplicaState> states = new CopyOnWriteArrayList<>();
                view.onReplicaState(states::add);
                assertThat(fleet.until(Duration.ofMinutes(1), () -> viaView.get() == 1)).isNotNegative();
                assertThat(view.replicaStatus()).isEqualTo(replica.replicaStatus());
                assertThat(states).containsExactly(ReplicaState.CAUGHT_UP);
                assertThat(view.awaitCaughtUp(Duration.ZERO)).isTrue();

                ReplicatedSpace writerLocal = fleet.space(r, b -> b.local());
                assertThat(writerLocal.replicaStatus().reason()).isEqualTo(ReplicaStatus.Reason.LOCAL);
                assertThat(writerLocal.replicaState()).isEqualTo(ReplicaState.CAUGHT_UP);

                Space local = LocalSpace.builder("plain", r.identity().agentIdentity("solo").id()).build();
                assertThat(local.replicaState()).isEqualTo(ReplicaState.CAUGHT_UP);
                assertThat(local.replicaStatus()).isEqualTo(ReplicaStatus.LOCAL);
                AtomicInteger ran = new AtomicInteger();
                local.onCaughtUp(ran::incrementAndGet);
                assertThat(ran).hasValue(1);
                assertThat(local.awaitCaughtUp(Duration.ofSeconds(1))).isTrue();
            }
        });
    }

    /**
     * T12, core form: a reader that answers "unavailable" while its replica catches up, and reads only once caught up,
     * answers with the holder's last version, never with the default a partial set would give it. A product's form
     * (a product's own catch-up test on the signal) belongs to the consumers' step.
     */
    @Test
    void aReaderThatWaitsForTheSignalNeverAnswersFromAPartialSet() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpApi4")) {
                CatchUpFleet.Node p = fleet.node("p");
                ReplicatedSpace atP = fleet.space(p);
                write(atP, "version-", 3_000, HOUR);
                fleet.run(Duration.ofSeconds(35));
                fleet.network.delay("p", "r", 100); // a fill over many ticks
                CatchUpFleet.Node r = fleet.node("r", b -> b.auditBudget(4 * 1024), "p");
                ReplicatedSpace replica = fleet.space(r);
                List<String> answers = new CopyOnWriteArrayList<>();
                // the reader: the highest version it sees, or "unavailable" while its replica catches up
                Runnable ask = () -> {
                    if (replica.replicaState() != ReplicaState.CAUGHT_UP) {
                        answers.add("unavailable");
                        return;
                    }
                    int highest = CatchUpFleet.live(replica).stream()
                            .mapToInt(t -> Integer.parseInt(t.substring("version-".length()))).max().orElse(-1);
                    answers.add("version " + highest);
                };
                assertThat(fleet.until(Duration.ofMinutes(3), () -> {
                    ask.run();
                    return answers.get(answers.size() - 1).startsWith("version");
                })).isNotNegative();
                assertThat(answers).contains("unavailable");
                assertThat(answers.stream().filter(a -> a.startsWith("version")).toList())
                        .containsOnly("version 2999");
            }
        });
    }
}
