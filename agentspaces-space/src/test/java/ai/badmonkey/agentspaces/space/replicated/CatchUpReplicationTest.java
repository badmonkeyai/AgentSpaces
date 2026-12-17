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
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.peering.gossip.ReconcilableState;
import ai.badmonkey.agentspaces.test.LinkFilter;
import ai.badmonkey.agentspaces.test.LinkFrame;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Set;

import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.HOUR;
import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.deep;
import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.live;
import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.write;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * T2 to T9 of srad/replica-caught-up.md §7: the caught-up state of a replica in a fleet, on virtual time over the
 * in-memory fabric, every member ticked by hand. Each test names, in its comment, the code whose removal turns it red.
 */
@Timeout(600)
class CatchUpReplicationTest {

    /** A node without the standing hints of step 2 (srad/replica-caught-up.md §3.5), as before them. */
    static final java.util.function.UnaryOperator<ai.badmonkey.agentspaces.peering.node.PeerNode.Builder> STEP_ONE =
            b -> b.caughtUpStanding(false);

    /**
     * A holder that speaks the text form alone, as a port does (srad/replica-caught-up.md §5): its stream keeps no trie,
     * so a member that audits answers its opening's {@code want} with a budgeted text pull, and the answers carry
     * {@code remainder}. Every state it answers with is the honest one of a replica on a fabric of its own.
     */
    static final class TextHolder implements ReconcilableState {
        private final ReplicatedSpace source;

        TextHolder(ReplicatedSpace source) {
            this.source = source;
        }

        @Override
        public byte[] digest() {
            return source.digest();
        }

        @Override
        public byte[] digestHash() {
            return source.digestHash();
        }

        @Override
        public byte[] deltaFor(byte[] remoteDigest) {
            return source.deltaFor(remoteDigest);
        }

        @Override
        public Bounded deltaFor(byte[] remoteDigest, long budget, boolean first) {
            return source.deltaFor(remoteDigest, budget, first);
        }

        @Override
        public void applyDelta(byte[] delta) {
            // it holds what it holds: nothing a member offers changes it
        }
    }

    private static ReplicaStatus.Reason reasonOf(List<CatchUpFleet.Seen> seen) {
        return seen.get(seen.size() - 1).status().reason();
    }

    /**
     * T2: a replica restarted against a holder of 10,000 entries, the holder stretched to 32 base periods and every
     * answer cut to a 64 KiB budget: at the transition it holds every entry, and at every earlier tick it is catching up.
     * Red without the remainder check in GossipBus.pullEvidence: it turns on the first answer.
     */
    @Test
    void t2ARestartedReplicaTurnsOnlyOnTheLastBudgetedAnswer() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT2"); CatchUpFleet hidden = fleet.isolated()) {
                CatchUpFleet.Node origin = hidden.node("origin");
                ReplicatedSpace source = hidden.space(origin);
                write(source, "task-", 10_000, HOUR);
                CatchUpFleet.Node p = fleet.node("p");
                p.runtime().gossip().reconcile("space:" + CatchUpFleet.SPACE, new TextHolder(source));
                fleet.run(Duration.ofMinutes(3)); // alone and idle: its rounds stretch to 32 base periods
                assertThat(p.runtime().antiEntropyStretched()).isTrue();

                CatchUpFleet.Node r = fleet.node("r", b -> b.auditBudget(64 * 1024), "p");
                ReplicatedSpace replica = fleet.space(r);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                assertThat(replica.replicaState()).isEqualTo(ReplicaState.CATCHING_UP);
                long took = fleet.until(Duration.ofMinutes(2), () -> !seen.isEmpty());
                System.out.printf("[caught-up T2] turned after %d ms: %s, %d entries; continued pulls %d%n", took,
                        replica.replicaStatus(), seen.get(0).count(), r.runtime().gossip().auditSignals()
                                .pullContinued());
                assertThat(took).as("it turns").isNotNegative();
                assertThat(seen).hasSize(1);
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(0).status().detail()).contains("by pull");
                assertThat(seen.get(0).count()).as("every entry at the transition").isEqualTo(10_000);
                assertThat(r.runtime().gossip().auditSignals().pullContinued())
                        .as("the fill took many budgeted answers").isGreaterThan(10);
            }
        });
    }

    /**
     * T3: the same over the trie audit (wire.ae=2): a descent and its budgeted fetches. The cover is the settled
     * descent, and it comes only once every fetched entry arrived. Red without the settled flag in TrieAudit.
     */
    @Test
    void t3ARestartedReplicaTurnsOnlyWhenItsDescentSettled() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT3")) {
                CatchUpFleet.Node p = fleet.node("p");
                ReplicatedSpace holder = fleet.space(p);
                write(holder, "task-", 10_000, HOUR);
                fleet.run(Duration.ofMinutes(3));
                assertThat(holder.replicaState()).as("alone, it counts as the only replica")
                        .isEqualTo(ReplicaState.CAUGHT_UP);
                assertThat(holder.replicaStatus().reason()).isEqualTo(ReplicaStatus.Reason.ALONE);

                CatchUpFleet.Node r = fleet.node("r", b -> b.auditBudget(64 * 1024), "p");
                ReplicatedSpace replica = fleet.space(r);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                long took = fleet.until(Duration.ofMinutes(2), () -> !seen.isEmpty());
                System.out.printf("[caught-up T3] turned after %d ms: %s, %d entries%n", took,
                        replica.replicaStatus(), seen.isEmpty() ? -1 : seen.get(0).count());
                assertThat(took).isNotNegative();
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(0).status().detail()).contains("by audit");
                assertThat(seen.get(0).count()).as("every entry at the transition").isEqualTo(10_000);
            }
        });
    }

    /**
     * T4: an idle, stretched group of three; a member reopens its space from its own export while it stays in the
     * group, so nobody opens a round toward it. Its probes carry hashes while it catches up, and the first
     * acknowledgement that names the space with an equal hash covers it: within one probe cycle. Red without the probe
     * evidence read before the early return of PeerNode.onProbePiggyback. P opens first and turns ALONE, so the group is
     * properly caught up: a group whose members all opened together turns by the fallback, and a member that restarts
     * beside it waits for its own bound (T20 of CatchUpStandingTest, srad/replica-caught-up.md §23).
     */
    @Test
    void t4AReplicaEqualToAnIdleGroupTurnsByProbeWithinOneCycle() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT4")) {
                CatchUpFleet.Node p = fleet.node("p");
                ReplicatedSpace atP = fleet.space(p);
                write(atP, "task-", 1_000, HOUR);
                fleet.run(Duration.ofSeconds(31)); // alone: P turns ALONE, a proper turn
                assertThat(atP.replicaStatus().reason()).isEqualTo(ReplicaStatus.Reason.ALONE);
                CatchUpFleet.Node q = fleet.node("q", "p");
                CatchUpFleet.Node r = fleet.node("r", "p");
                ReplicatedSpace atQ = fleet.space(q);
                ReplicatedSpace atR = fleet.space(r);
                assertThat(fleet.until(Duration.ofMinutes(1), () -> live(atQ).size() == 1_000
                        && live(atR).size() == 1_000)).isNotNegative();
                fleet.run(Duration.ofMinutes(3)); // settled and idle: every member's rounds stretch
                assertThat(p.runtime().antiEntropyStretched() && q.runtime().antiEntropyStretched()).isTrue();

                long cycle = r.runtime().membership().quietProbeCycleMillis(); // the bound is one probe cycle
                byte[] saved = atR.exportState();
                atR.close();
                ReplicatedSpace reopened = fleet.space(r);
                reopened.importState(saved);
                List<CatchUpFleet.Seen> seen = fleet.watch(reopened);
                assertThat(reopened.replicaState()).isEqualTo(ReplicaState.CATCHING_UP);
                long took = fleet.until(Duration.ofSeconds(30), () -> !seen.isEmpty());
                System.out.printf("[caught-up T4] turned after %d ms (probe cycle %d ms): %s%n", took, cycle,
                        reopened.replicaStatus());
                assertThat(took).as("it turns").isNotNegative();
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(0).status().detail()).contains("by probe").contains("imported");
                assertThat(took).as("within one probe cycle, measured, and one tick")
                        .isLessThanOrEqualTo(cycle + CatchUpFleet.TICK.toMillis());
            }
        });
    }

    /** T5a: a lone member turns ALONE exactly 30 s after its space opened. */
    @Test
    void t5aALoneMemberTurnsAloneAtExactlyThirtySeconds() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT5a")) {
                CatchUpFleet.Node r = fleet.node("r");
                fleet.tick(4);
                long opened = fleet.clock.millis();
                ReplicatedSpace replica = fleet.space(r);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                assertThat(fleet.until(Duration.ofMinutes(1), () -> !seen.isEmpty())).isNotNegative();
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.ALONE);
                assertThat(seen.get(0).status().since().toEpochMilli() - opened).isEqualTo(30_000);
            }
        });
    }

    /**
     * T5b: a member in view that does not hold the space does not delay the lone bound: ALONE exactly 30 s after the
     * opening. Red without the holder test (the old heuristic's "a member in view").
     */
    @Test
    void t5bAMemberThatDoesNotHoldTheSpaceDoesNotDelayAlone() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT5b")) {
                CatchUpFleet.Node q = fleet.node("q");
                CatchUpFleet.Node r = fleet.node("r", "q");
                assertThat(fleet.until(Duration.ofSeconds(30), () -> r.sees(q) && q.sees(r))).isNotNegative();
                long opened = fleet.clock.millis();
                ReplicatedSpace replica = fleet.space(r);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                assertThat(fleet.until(Duration.ofMinutes(1), () -> !seen.isEmpty())).isNotNegative();
                assertThat(r.sees(q)).as("the other member stayed in view").isTrue();
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.ALONE);
                assertThat(seen.get(0).status().since().toEpochMilli() - opened).isEqualTo(30_000);
            }
        });
    }

    /**
     * T5c and T10's silent holder: a member that holds the space but never completes an answer to this replica (its
     * anti-entropy answers are dropped) is a holder from its probe hashes, so there is no ALONE; the ceiling ends the
     * catch-up at exactly 5 minutes, as a warning.
     */
    @Test
    void t5cAHolderThatNeverAnswersHoldsAloneBackAndTheCeilingEndsIt() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT5c")) {
                CatchUpFleet.Node p = fleet.node("p");
                ReplicatedSpace holder = fleet.space(p);
                write(holder, "task-", 200, HOUR);
                fleet.run(Duration.ofSeconds(40));
                fleet.network.filter("p", "r", frame -> Set.of("DIGEST", "PULL_RESP").contains(frame.kind())
                        ? LinkFilter.Verdict.drop() : LinkFilter.Verdict.pass());
                CatchUpFleet.Node r = fleet.node("r", "p");
                long opened = fleet.clock.millis();
                ReplicatedSpace replica = fleet.space(r);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                fleet.run(Duration.ofSeconds(31));
                assertThat(seen).as("no ALONE beside a holder").isEmpty();
                assertThat(replica.replicaStatus().holders()).contains(p.id());
                assertThat(fleet.until(Duration.ofMinutes(5), () -> !seen.isEmpty())).isNotNegative();
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.CEILING);
                assertThat(seen.get(0).status().since().toEpochMilli() - opened).isEqualTo(300_000);
            }
        });
    }

    /**
     * T6: a durable reload of 5,000 entries while the other member wrote 200 more: the import opens the space catching
     * up, and it turns only once the 200 arrived. Red without CATCHING_UP at open despite an import.
     */
    @Test
    void t6ADurableReloadTurnsOnlyAfterWhatWasWrittenMeanwhileArrives() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT6")) {
                CatchUpFleet.Node p = fleet.node("p");
                ai.badmonkey.agentspaces.identity.PeerIdentity rIdentity =
                        ai.badmonkey.agentspaces.identity.PeerIdentity.generate();
                CatchUpFleet.Node r = fleet.node("r", rIdentity, b -> b, "p");
                ReplicatedSpace atP = fleet.space(p);
                ReplicatedSpace atR = fleet.space(r);
                write(atP, "task-", 5_000, HOUR);
                assertThat(fleet.until(Duration.ofMinutes(1), () -> live(atR).size() == 5_000)).isNotNegative();
                byte[] saved = atR.exportState();
                fleet.stop("r");
                write(atP, "later-", 200, HOUR);
                fleet.run(Duration.ofSeconds(5));

                CatchUpFleet.Node again = fleet.node("r", rIdentity, b -> b, "p");
                ReplicatedSpace reloaded = fleet.space(again);
                reloaded.importState(saved);
                assertThat(live(reloaded)).hasSize(5_000);
                assertThat(reloaded.replicaState()).as("an import does not change the state")
                        .isEqualTo(ReplicaState.CATCHING_UP);
                List<CatchUpFleet.Seen> seen = fleet.watch(reloaded);
                long took = fleet.until(Duration.ofMinutes(2), () -> !seen.isEmpty());
                System.out.printf("[caught-up T6] turned after %d ms: %s, %d entries%n", took,
                        reloaded.replicaStatus(), seen.isEmpty() ? -1 : seen.get(0).count());
                assertThat(took).isNotNegative();
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(0).status().detail()).contains("imported");
                assertThat(seen.get(0).count()).as("the 200 arrived first").isEqualTo(5_200);
            }
        });
    }

    /**
     * T7: leases lapse during catch-up (300 of the holder's entries carry 2 s leases): no cover while the replica lacks
     * a live entry the holder has, and it turns once the sets agree. A guard: a lapse never fakes E1.
     */
    @Test
    void t7LeasesLapsingDuringCatchUpNeverFakeACover() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT7")) {
                CatchUpFleet.Node p = fleet.node("p");
                ReplicatedSpace atP = fleet.space(p);
                write(atP, "long-", 2_000, HOUR);
                fleet.run(Duration.ofSeconds(35));
                CatchUpFleet.Node r = fleet.node("r", b -> b.auditBudget(16 * 1024), "p");
                write(atP, "short-", 300, ai.badmonkey.agentspaces.api.space.Lease.of(Duration.ofSeconds(2)));
                ReplicatedSpace replica = fleet.space(r);
                java.util.concurrent.atomic.AtomicReference<Set<String>> holderAtTurn =
                        new java.util.concurrent.atomic.AtomicReference<>();
                replica.onCaughtUp(() -> holderAtTurn.set(live(atP)));
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                long took = fleet.until(Duration.ofMinutes(2), () -> !seen.isEmpty());
                System.out.printf("[caught-up T7] turned after %d ms: %s, %d entries, holder %d%n", took,
                        replica.replicaStatus(), seen.isEmpty() ? -1 : seen.get(0).count(),
                        holderAtTurn.get() == null ? -1 : holderAtTurn.get().size());
                assertThat(took).isNotNegative();
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(0).live()).as("every entry live at the holder when it turned")
                        .containsAll(holderAtTurn.get());
            }
        });
    }

    /**
     * T8: a partition. The replica restarts in a minority with Q and turns on Q; after the heal it does not re-arm;
     * after an empty view of 3 minutes a returning member re-arms it, and it turns again once it holds what was written
     * meanwhile. Red without the re-arm branch of CatchUpRule.admit.
     */
    @Test
    void t8APartitionTurnsOnTheMinorityAndAnEmptyViewReArms() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT8")) {
                CatchUpFleet.Node p = fleet.node("p");
                CatchUpFleet.Node q = fleet.node("q", "p");
                ReplicatedSpace atP = fleet.space(p);
                ReplicatedSpace atQ = fleet.space(q);
                write(atP, "task-", 500, HOUR);
                assertThat(fleet.until(Duration.ofMinutes(1), () -> live(atQ).size() == 500)).isNotNegative();

                fleet.network.partition("r", "p");
                CatchUpFleet.Node r = fleet.node("r", "q");
                ReplicatedSpace replica = fleet.space(r);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                assertThat(fleet.until(Duration.ofMinutes(1), () -> !seen.isEmpty())).isNotNegative();
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(0).status().covers()).containsExactly(q.id());
                assertThat(seen.get(0).count()).isEqualTo(500);

                fleet.network.heal();
                assertThat(fleet.until(Duration.ofMinutes(2), () -> r.sees(p))).isNotNegative();
                fleet.run(Duration.ofSeconds(30));
                assertThat(seen).as("no re-arm after a heal: the view never emptied").hasSize(1);

                fleet.network.partition("r", "p");
                fleet.network.partition("r", "q");
                long empty = fleet.until(Duration.ofMinutes(3), () -> r.viewSize() == 0);
                assertThat(empty).as("the view empties").isNotNegative();
                write(atP, "meanwhile-", 50, HOUR);
                fleet.run(Duration.ofMinutes(3));
                fleet.network.heal();
                assertThat(fleet.until(Duration.ofMinutes(2), () -> seen.size() >= 3)).isNotNegative();
                System.out.printf("[caught-up T8] transitions: %s%n", seen.stream()
                        .map(x -> x.state() + "/" + x.status().reason() + "@" + x.count()).toList());
                assertThat(seen.get(1).state()).isEqualTo(ReplicaState.CATCHING_UP);
                assertThat(seen.get(1).status().detail()).contains("re-armed");
                assertThat(seen.get(2).state()).isEqualTo(ReplicaState.CAUGHT_UP);
                assertThat(seen.get(2).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(2).count()).as("what was written meanwhile arrived first").isEqualTo(550);
            }
        });
    }

    /**
     * T9a: every member restarts with a non-durable space: they match each other empty, and each turns COVERED. Step 1
     * nodes (the standing hints off): with the hints, each card says catching up and the group falls back after the lone
     * bound instead (T14 in CatchUpStandingTest).
     */
    @Test
    void t9aEveryMemberRestartedEmptyTurnsCoveredOnEmpty() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT9a")) {
                CatchUpFleet.Node a = fleet.node("a", STEP_ONE);
                CatchUpFleet.Node b = fleet.node("b", STEP_ONE, "a");
                CatchUpFleet.Node c = fleet.node("c", STEP_ONE, "a");
                List<ReplicatedSpace> spaces = List.of(fleet.space(a), fleet.space(b), fleet.space(c));
                assertThat(fleet.until(Duration.ofSeconds(25), () -> spaces.stream()
                        .allMatch(s -> s.replicaState() == ReplicaState.CAUGHT_UP))).isNotNegative();
                for (ReplicatedSpace s : spaces) {
                    assertThat(s.replicaStatus().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                }
            }
        });
    }

    /**
     * T9b: a keeper holding 10,000 entries is in view first; an empty member restarted with the replica arrives after.
     * The replica turns only on the keeper's cover, never on the empty member's. Red without the keeper preference.
     * Step 1 nodes (the standing hints off), so the keeper preference alone holds the empty member's cover back; with
     * the hints, its card saying catching up would too (T13 in CatchUpStandingTest).
     */
    @Test
    void t9bWithAKeeperInViewOnlyTheKeepersCoverTurnsTheReplica() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT9b")) {
                CatchUpFleet.Node k = fleet.node("k", STEP_ONE);
                k.node().resourceHint(ai.badmonkey.agentspaces.peering.node.PeerNode.KEEPER_HINT, "1");
                ReplicatedSpace atK = fleet.space(k);
                write(atK, "task-", 10_000, HOUR);
                fleet.run(Duration.ofSeconds(35));
                // the keeper's fetch answers come 3 s late: the replica knows it holds the space at once, from its
                // roots and probe hashes, but stays empty for a while, as equal to an empty member as it can be
                fleet.network.filter("k", "r", frame -> "PULL_RESP".equals(frame.kind())
                        ? LinkFilter.Verdict.delay(3_000) : LinkFilter.Verdict.pass());

                CatchUpFleet.Node r = fleet.node("r", STEP_ONE, "k");
                ReplicatedSpace replica = fleet.space(r);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                assertThat(fleet.until(Duration.ofSeconds(20),
                        () -> replica.replicaStatus().holders().contains(k.id()))).isNotNegative();
                assertThat(r.runtime().isKeeper(k.id())).isTrue();
                assertThat(live(replica)).as("still empty when the empty member arrives").isEmpty();
                fleet.network.partition("q", "k"); // the empty member stays empty: it reaches the replica alone
                CatchUpFleet.Node q = fleet.node("q", STEP_ONE, "r");
                ReplicatedSpace atQ = fleet.space(q);
                assertThat(fleet.until(Duration.ofSeconds(20), () -> r.sees(q))).isNotNegative();
                long took = fleet.until(Duration.ofMinutes(4), () -> !seen.isEmpty());
                System.out.printf("[caught-up T9b] turned after %d ms: %s, %d entries; Q %s%n", took,
                        replica.replicaStatus(), seen.isEmpty() ? -1 : seen.get(0).count(), atQ.replicaStatus());
                assertThat(took).isNotNegative();
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(0).status().covers()).as("the empty member covered it too, before the keeper")
                        .containsExactlyInAnyOrder(q.id(), k.id());
                assertThat(seen.get(0).count()).as("the keeper's whole set at the transition").isEqualTo(10_000);
            }
        });
    }
}
