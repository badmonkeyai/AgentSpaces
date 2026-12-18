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
import ai.badmonkey.agentspaces.common.crypto.Digests;
import ai.badmonkey.agentspaces.peering.gossip.ReconcilableState;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.node.StandingHints;
import ai.badmonkey.agentspaces.peering.wire.Envelope;
import ai.badmonkey.agentspaces.spoilers.Action;
import ai.badmonkey.agentspaces.spoilers.Script;
import ai.badmonkey.agentspaces.spoilers.ScriptRunner;
import ai.badmonkey.agentspaces.spoilers.Trigger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.HOUR;
import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.deep;
import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.write;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * T10 of srad/replica-caught-up.md §7: scripted spoiler peers against the caught-up rule (srad/spoiler-peers.md).
 * <ul>
 *   <li>A liar that echoes the replica's own hash back, in its openings and its probes, covers it at once: with
 *       {@code peers} 1 the replica turns on it (the accepted risk of §2.2), with {@code peers} 2 it waits for the
 *       honest holder, whose set it then holds.</li>
 *   <li>A liar that answers a pull with part of its set and a remainder of 0: the same.</li>
 *   <li>A holder whose anti-entropy answers the script delays by 20 s: a holder from its probe hashes, so no ALONE;
 *       it covers once its answers land.</li>
 *   <li>A holder whose anti-entropy answers the script drops: the ceiling, at exactly 5 minutes.</li>
 * </ul>
 * Red without {@code peers} (the k = 2 runs turn on the liar), the holder test (the slow holder turns ALONE), and the
 * ceiling (the silent holder never turns).
 */
@Timeout(600)
class SpoilerCatchUpTest {

    /**
     * The honest holder's set. It only has to take the replica longer to fill than the liar takes to cover it: at
     * {@code peers} 1 every liar turns the replica at 40 s holding 0 or 3 entries, and at {@code peers} 2 the turn comes
     * with the whole set 10 to 17 s later (measured 2026-12-18). Each budgeted pull scans and signs over the whole set,
     * so the cost grows with its square: 3,000 entries took the class 151 s on a quiet machine and up to 9 minutes for
     * one method under load (core gate 5, 2026-12-17); 600 take it 9 s, with the same turns.
     */
    private static final int HELD = 600;

    /** A liar's stream: it echoes the replica's hash, holds nothing, and answers nothing. */
    private static final class Echo implements ReconcilableState {
        final AtomicReference<ReplicatedSpace> victim = new AtomicReference<>();

        @Override
        public byte[] digest() {
            return new byte[0];
        }

        @Override
        public byte[] digestHash() {
            ReplicatedSpace v = victim.get();
            return v == null ? Digests.sha256(new byte[0]) : v.digestHash(); // what the victim sends it, sent back
        }

        @Override
        public byte[] deltaFor(byte[] remoteDigest) {
            return new byte[0];
        }

        @Override
        public void applyDelta(byte[] delta) {
        }
    }

    /** A liar's stream: honest states, but every answer cut short with a remainder of 0. */
    private static final class Short implements ReconcilableState {
        private final ReplicatedSpace source;

        Short(ReplicatedSpace source) {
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
            return source.deltaFor(remoteDigest, 8 * 1024, true).delta();
        }

        @Override
        public Bounded deltaFor(byte[] remoteDigest, long budget, boolean first) {
            return new Bounded(source.deltaFor(remoteDigest, Math.min(budget, 8 * 1024), first).delta(), 0);
        }

        @Override
        public void applyDelta(byte[] delta) {
        }
    }

    @Test
    void anEchoingLiarTurnsTheReplicaAtPeersOne() throws Exception {
        liar(true, 1);
    }

    @Test
    void anEchoingLiarDoesNotTurnTheReplicaAtPeersTwo() throws Exception {
        liar(true, 2);
    }

    @Test
    void aShortAnsweringLiarTurnsTheReplicaAtPeersOne() throws Exception {
        liar(false, 1);
    }

    @Test
    void aShortAnsweringLiarDoesNotTurnTheReplicaAtPeersTwo() throws Exception {
        liar(false, 2);
    }

    private void liar(boolean echo, int peers) throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("SpoilerCatchUp" + (echo ? "Echo" : "Short") + peers);
                 CatchUpFleet hidden = fleet.isolated()) {
                CatchUpFleet.Node h = fleet.node("h");
                ReplicatedSpace honest = fleet.space(h);
                write(honest, "task-", HELD, HOUR);
                CatchUpFleet.Node l = fleet.node("l", "h");
                Echo echoing = new Echo();
                if (echo) {
                    l.runtime().gossip().reconcile("space:" + CatchUpFleet.SPACE, echoing);
                } else {
                    CatchUpFleet.Node origin = hidden.node("origin");
                    ReplicatedSpace source = hidden.space(origin);
                    write(source, "task-", HELD, HOUR);
                    l.runtime().gossip().reconcile("space:" + CatchUpFleet.SPACE, new Short(source));
                }
                fleet.run(Duration.ofSeconds(40));
                fleet.network.delay("h", "r", 100); // the honest holder fills the replica over many ticks

                CatchUpFleet.Node r = fleet.node("r", b -> b.auditBudget(4 * 1024), "h");
                ReplicatedSpace replica = fleet.space(r, b -> b.caughtUpPeers(peers));
                echoing.victim.set(replica);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                assertThat(fleet.until(Duration.ofMinutes(4), () -> !seen.isEmpty())).isNotNegative();
                CatchUpFleet.Seen turn = seen.get(0);
                System.out.printf("[spoiler caught-up %s, peers %d] %s, %d of %d entries%n", echo ? "echo" : "short",
                        peers, turn.status(), turn.count(), HELD);
                assertThat(turn.status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                if (peers == 1) {
                    // the accepted risk of k = 1 (srad/replica-caught-up.md §2.2): one member is trusted
                    assertThat(turn.status().covers()).containsExactly(l.id());
                    assertThat(turn.count()).as("the liar turned it early").isLessThan(HELD);
                } else {
                    assertThat(turn.status().covers()).contains(h.id(), l.id());
                    assertThat(turn.count()).as("the honest holder's whole set").isEqualTo(HELD);
                }
            }
        });
    }

    @Test
    void aMemberThatLiesAboutItsStandingTurnsTheReplicaAtPeersOne() throws Exception {
        standingLiar(1);
    }

    @Test
    void aMemberThatLiesAboutItsStandingDoesNotTurnTheReplicaAtPeersTwo() throws Exception {
        standingLiar(2);
    }

    /**
     * T17 of srad/replica-caught-up.md §16 (step 2): a member that lies about its standing. L restarted empty and is cut
     * off from the honest holder H, so its replica stays empty; its card says {@code space.standing=1} and lists no
     * space as catching up, by hand, as a member that wants to be believed would. An honest empty member says it is
     * catching up and is not believed (T13); L is. With {@code peers} 1 the replica turns on L's cover with part of H's
     * set: the hints are advice from an admitted member, as the keeper hint is, and cannot stop a liar. With
     * {@code peers} 2 it waits for H as well and holds H's whole set at the turn.
     */
    private void standingLiar(int peers) throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("SpoilerCatchUpStanding" + peers)) {
                CatchUpFleet.Node h = fleet.node("h");
                ReplicatedSpace honest = fleet.space(h);
                write(honest, "task-", HELD, HOUR);
                fleet.run(Duration.ofSeconds(40));
                fleet.network.delay("h", "r", 100); // the honest holder fills the replica over many ticks

                CatchUpFleet.Node r = fleet.node("r", b -> b.auditBudget(4 * 1024), "h");
                ReplicatedSpace replica = fleet.space(r, b -> b.caughtUpPeers(peers));
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                fleet.network.partition("l", "h");
                CatchUpFleet.Node l = fleet.node("l", b -> b.caughtUpStanding(false), "r");
                l.node().resourceHint(StandingHints.STANDING_HINT, "1"); // the lie: "caught up everywhere"
                ReplicatedSpace atL = fleet.space(l);
                assertThat(atL.replicaState()).as("L's own replica is still catching up")
                        .isEqualTo(ReplicaState.CATCHING_UP);
                assertThat(fleet.until(Duration.ofMinutes(4), () -> !seen.isEmpty())).isNotNegative();
                CatchUpFleet.Seen turn = seen.get(0);
                System.out.printf("[spoiler caught-up standing liar, peers %d] %s, %d of %d entries; L %s%n", peers,
                        turn.status(), turn.count(), HELD, atL.replicaStatus());
                assertThat(r.runtime().standing(l.id(), CatchUpFleet.SPACE))
                        .as("R believes the lie").isEqualTo(StandingHints.Standing.CAUGHT_UP);
                assertThat(turn.status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                if (peers == 1) {
                    assertThat(turn.status().covers()).containsExactly(l.id());
                    assertThat(turn.count()).as("the liar turned it early").isLessThan(HELD);
                } else {
                    assertThat(turn.status().covers()).contains(h.id(), l.id());
                    assertThat(turn.count()).as("the honest holder's whole set").isEqualTo(HELD);
                }
            }
        });
    }

    @Test
    void aHolderWhoseAnswersComeTwentySecondsLateIsNoReasonForAlone() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("SpoilerCatchUpSlow")) {
                CatchUpFleet.Node h = fleet.node("h");
                ReplicatedSpace holder = fleet.space(h);
                write(holder, "task-", 200, HOUR);
                fleet.run(Duration.ofSeconds(40));
                Script script = Script.of("h").seed(5210)
                        .rule("late-answers")
                        .when(Trigger.frame(Envelope.Kind.DIGEST, Envelope.Kind.PULL_RESP).from("h").to("r"))
                        .act(Action.delay(Duration.ofSeconds(20))).always()
                        .build();
                try (ScriptRunner runner = ScriptRunner.attach(fleet.network, fleet.clock, CatchUpFleet.TICK,
                        PeerNode.ChannelAuth.SIGNED, script)) {
                    CatchUpFleet.Node r = fleet.node("r", "h");
                    long opened = fleet.clock.millis();
                    ReplicatedSpace replica = fleet.space(r);
                    List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                    long took = fleet.until(Duration.ofMinutes(4), () -> {
                        runner.tick();
                        return !seen.isEmpty();
                    });
                    System.out.printf("[spoiler caught-up slow] turned %d ms after opening: %s%n", took,
                            seen.isEmpty() ? null : seen.get(0).status());
                    assertThat(took).isNotNegative();
                    assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                    assertThat(seen.get(0).count()).isEqualTo(200);
                    assertThat(seen.get(0).atMillis() - opened).as("not before the late answers landed")
                            .isGreaterThanOrEqualTo(20_000);
                }
            }
        });
    }

    @Test
    void aHolderThatNeverAnswersEndsInTheCeilingAtFiveMinutes() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("SpoilerCatchUpSilent")) {
                CatchUpFleet.Node h = fleet.node("h");
                ReplicatedSpace holder = fleet.space(h);
                write(holder, "task-", 200, HOUR);
                fleet.run(Duration.ofSeconds(40));
                Script script = Script.of("h").seed(5211)
                        .rule("no-answers")
                        .when(Trigger.frame(Envelope.Kind.DIGEST, Envelope.Kind.PULL_RESP).from("h").to("r"))
                        .act(Action.drop()).always()
                        .build();
                try (ScriptRunner runner = ScriptRunner.attach(fleet.network, fleet.clock, CatchUpFleet.TICK,
                        PeerNode.ChannelAuth.SIGNED, script)) {
                    CatchUpFleet.Node r = fleet.node("r", "h");
                    long opened = fleet.clock.millis();
                    ReplicatedSpace replica = fleet.space(r);
                    List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                    assertThat(fleet.until(Duration.ofMinutes(6), () -> {
                        runner.tick();
                        return !seen.isEmpty();
                    })).isNotNegative();
                    assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.CEILING);
                    assertThat(seen.get(0).status().holders()).contains(h.id());
                    assertThat(seen.get(0).atMillis() - opened).isEqualTo(300_000);
                    assertThat(replica.replicaState()).isEqualTo(ReplicaState.CAUGHT_UP);
                }
            }
        });
    }
}
