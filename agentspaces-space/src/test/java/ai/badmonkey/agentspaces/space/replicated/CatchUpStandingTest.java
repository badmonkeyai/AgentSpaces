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
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.node.StandingHints;
import ai.badmonkey.agentspaces.test.LinkFilter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.HOUR;
import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.SPACE;
import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.deep;
import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.live;
import static ai.badmonkey.agentspaces.space.replicated.CatchUpFleet.write;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * T13 to T16 of srad/replica-caught-up.md §16 (step 2, the standing hints of §3.5): a member's {@code space.standing}
 * and {@code space.catching} hints decide whose covers count. On virtual time over the in-memory fabric, every member
 * ticked by hand. Each test names, in its comment, the code whose removal turns it red.
 */
@Timeout(600)
class CatchUpStandingTest {

    private static LinkFilter lateAnswers(long millis) {
        return frame -> "PULL_RESP".equals(frame.kind()) ? LinkFilter.Verdict.delay(millis) : LinkFilter.Verdict.pass();
    }

    /**
     * T13a, the step 1 risk: a holder H that is caught up holds 10,000 entries, and its answers to the restarted replica R
     * come 3 s late. An empty member Q, restarted too and cut off from H, enters R's view and matches R's empty set at
     * once. Q's card says it is still catching the space up, so its cover does not count: R turns only on H's cover,
     * with H's whole set. Red without the standing test in CatchUpRule (R turns on Q's cover, empty).
     */
    @Test
    void t13aAnEmptyPeerThatSaysItIsCatchingUpCannotCoverButACaughtUpHolderCan() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT13a")) {
                CatchUpFleet.Node h = fleet.node("h");
                ReplicatedSpace atH = fleet.space(h);
                write(atH, "task-", 10_000, HOUR);
                fleet.run(Duration.ofSeconds(35)); // alone: H turns ALONE and its card stops naming the space
                assertThat(atH.replicaState()).isEqualTo(ReplicaState.CAUGHT_UP);
                Map<String, String> hHints = h.node().advertisedHints(h.runtime().id());
                assertThat(hHints).containsEntry(StandingHints.STANDING_HINT, "1")
                        .doesNotContainKey(StandingHints.CATCHING_HINT);
                fleet.network.filter("h", "r", lateAnswers(3_000));

                CatchUpFleet.Node r = fleet.node("r", "h");
                ReplicatedSpace replica = fleet.space(r);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                assertThat(fleet.until(Duration.ofSeconds(20),
                        () -> replica.replicaStatus().holders().contains(h.id()))).isNotNegative();
                fleet.network.partition("q", "h"); // Q stays empty: it reaches R alone
                CatchUpFleet.Node q = fleet.node("q", "r");
                ReplicatedSpace atQ = fleet.space(q);
                assertThat(fleet.until(Duration.ofSeconds(20), () -> r.sees(q)
                        && r.runtime().standing(q.id(), SPACE) == StandingHints.Standing.CATCHING)).isNotNegative();
                assertThat(live(replica)).as("still empty when the empty member arrives").isEmpty();
                long took = fleet.until(Duration.ofMinutes(2), () -> !seen.isEmpty());
                System.out.printf("[caught-up T13a] turned after %d ms: %s, %d entries; Q %s%n", took,
                        replica.replicaStatus(), seen.isEmpty() ? -1 : seen.get(0).count(), atQ.replicaStatus());
                assertThat(took).isNotNegative();
                assertThat(r.runtime().standing(h.id(), SPACE)).isEqualTo(StandingHints.Standing.CAUGHT_UP);
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(0).status().covers()).as("only the caught-up holder's cover counts")
                        .containsExactly(h.id());
                assertThat(seen.get(0).status().holders()).contains(q.id());
                assertThat(seen.get(0).status().detail()).doesNotContain("group restart");
                assertThat(seen.get(0).count()).as("H's whole set at the transition").isEqualTo(10_000);
            }
        });
    }

    /**
     * T13b, the residue of §2.3 itself: R and an empty Q restart together while the keeper is out of reach. Q's cover
     * does not turn R. The keeper K, which holds 10,000 entries and is caught up, comes into view a few seconds later
     * (its seed redial reaches R once a partition heals), and R turns on K's cover, with K's whole set, before the
     * fallback's bound. Red without the standing test in CatchUpRule (R turns on Q's cover within a second, empty).
     */
    @Test
    void t13bAKeeperThatArrivesAfterAnEmptyPeerIsTheOneThatTurnsTheReplica() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT13b")) {
                fleet.network.partition("k", "r");
                fleet.network.partition("k", "q");
                CatchUpFleet.Node r = fleet.node("r");
                CatchUpFleet.Node q = fleet.node("q", "r");
                long opened = fleet.clock.millis();
                ReplicatedSpace replica = fleet.space(r);
                fleet.space(q);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);

                // The keeper, alone behind the partition: its space turns ALONE after a short bound of its own, so it is
                // caught up when it comes into view (a keeper that has been up a while).
                CatchUpFleet.Node k = fleet.node("k", "r");
                k.node().resourceHint(PeerNode.KEEPER_HINT, "1");
                ReplicatedSpace atK = fleet.space(k, b -> b.caughtUpAlone(Duration.ofSeconds(1)));
                write(atK, "task-", 10_000, HOUR);
                fleet.run(Duration.ofSeconds(5));
                assertThat(atK.replicaState()).isEqualTo(ReplicaState.CAUGHT_UP);
                assertThat(replica.replicaStatus().holders()).as("Q names the space").contains(q.id());
                assertThat(r.runtime().standing(q.id(), SPACE)).isEqualTo(StandingHints.Standing.CATCHING);
                assertThat(seen).as("Q's cover does not turn R").isEmpty();

                fleet.network.heal();
                long met = fleet.until(Duration.ofSeconds(20), () -> r.sees(k));
                assertThat(met).as("K's seed redial reaches R").isNotNegative();
                long took = fleet.until(Duration.ofMinutes(2), () -> !seen.isEmpty());
                System.out.printf("[caught-up T13b] R met K %d ms after opening; turned %d ms later: %s, %d entries%n",
                        fleet.clock.millis() - opened - took, took, replica.replicaStatus(),
                        seen.isEmpty() ? -1 : seen.get(0).count());
                assertThat(took).isNotNegative();
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(0).status().covers()).containsExactly(k.id());
                assertThat(seen.get(0).status().detail()).doesNotContain("group restart");
                assertThat(seen.get(0).count()).as("the keeper's whole set").isEqualTo(10_000);
                assertThat(seen.get(0).atMillis() - opened).as("before the fallback's bound").isLessThan(30_000);
            }
        });
    }

    /**
     * T14: the whole group restarts: the keeper K reloads 10,000 entries from its file, and R and Q come back empty.
     * Every card says catching up, so no cover counts at first, though R and Q fill from K within seconds. At the lone
     * bound K falls back and turns on the empty members' covers (nothing they hold is missing from K); R and Q turn on
     * the keeper's cover, with its whole set. Nobody turns before 30 s. Red without the fallback (nobody turns before
     * the 5-minute ceiling).
     */
    @Test
    void t14TheWholeGroupRestartsAndTurnsAfterTheFallbackKeeperFirst() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT14"); CatchUpFleet hidden = fleet.isolated()) {
                CatchUpFleet.Node origin = hidden.node("origin");
                ReplicatedSpace before = hidden.space(origin);
                write(before, "task-", 10_000, HOUR);
                byte[] file = before.exportState();

                CatchUpFleet.Node k = fleet.node("k");
                k.node().resourceHint(PeerNode.KEEPER_HINT, "1");
                CatchUpFleet.Node r = fleet.node("r", "k");
                CatchUpFleet.Node q = fleet.node("q", "k");
                long opened = fleet.clock.millis();
                ReplicatedSpace atK = fleet.space(k);
                atK.importState(file);
                ReplicatedSpace atR = fleet.space(r);
                ReplicatedSpace atQ = fleet.space(q);
                List<CatchUpFleet.Seen> seenK = fleet.watch(atK);
                List<CatchUpFleet.Seen> seenR = fleet.watch(atR);
                List<CatchUpFleet.Seen> seenQ = fleet.watch(atQ);
                long took = fleet.until(Duration.ofMinutes(2),
                        () -> !seenK.isEmpty() && !seenR.isEmpty() && !seenQ.isEmpty());
                for (var e : Map.of("K", seenK, "R", seenR, "Q", seenQ).entrySet()) {
                    System.out.printf("[caught-up T14] %s turned at %d ms: %s, %d entries%n", e.getKey(),
                            e.getValue().isEmpty() ? -1 : e.getValue().get(0).atMillis() - opened,
                            e.getValue().isEmpty() ? null : e.getValue().get(0).status(),
                            e.getValue().isEmpty() ? -1 : e.getValue().get(0).count());
                }
                assertThat(took).as("all turn").isNotNegative();
                CatchUpFleet.Seen keeper = seenK.get(0);
                assertThat(keeper.status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(keeper.status().detail()).contains("group restart");
                assertThat(keeper.atMillis() - opened).as("not before the bound").isGreaterThanOrEqualTo(30_000);
                for (CatchUpFleet.Seen other : List.of(seenR.get(0), seenQ.get(0))) {
                    assertThat(other.status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                    assertThat(other.status().detail()).as("covered by the keeper")
                            .startsWith("covered by " + k.id().display());
                    assertThat(other.atMillis()).as("the keeper first").isGreaterThanOrEqualTo(keeper.atMillis());
                    assertThat(other.count()).as("the keeper's whole set").isEqualTo(10_000);
                }
            }
        });
    }

    /**
     * T15: mixed old and new nodes. H runs with the hints off, as a node from before step 2 does, and holds 2,000
     * entries; an empty new member Q that says it is catching up is in view too. The new replica R counts H's cover as
     * step 1 did and turns within seconds, never waiting for the fallback. Red when a member without the hints counts as
     * catching up (R waits for the fallback's 30 s).
     */
    @Test
    void t15AnOldNodeWithoutTheHintsStillCovers() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT15")) {
                CatchUpFleet.Node h = fleet.node("h", b -> b.caughtUpStanding(false));
                ReplicatedSpace atH = fleet.space(h);
                write(atH, "task-", 2_000, HOUR);
                fleet.run(Duration.ofSeconds(35));
                assertThat(h.node().advertisedHints(h.runtime().id()))
                        .doesNotContainKeys(StandingHints.STANDING_HINT, StandingHints.CATCHING_HINT);

                fleet.network.partition("q", "h");
                CatchUpFleet.Node r = fleet.node("r", "h");
                CatchUpFleet.Node q = fleet.node("q", "r");
                long opened = fleet.clock.millis();
                fleet.space(q);
                ReplicatedSpace replica = fleet.space(r);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                long took = fleet.until(Duration.ofMinutes(2), () -> !seen.isEmpty());
                System.out.printf("[caught-up T15] turned after %d ms: %s, %d entries%n", took,
                        replica.replicaStatus(), seen.isEmpty() ? -1 : seen.get(0).count());
                assertThat(took).isNotNegative();
                assertThat(r.runtime().standing(h.id(), SPACE)).isEqualTo(StandingHints.Standing.UNKNOWN);
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(0).status().covers()).contains(h.id());
                assertThat(seen.get(0).status().detail()).doesNotContain("group restart");
                assertThat(seen.get(0).count()).isEqualTo(2_000);
                assertThat(seen.get(0).atMillis() - opened).as("no wait for the fallback").isLessThan(10_000);
            }
        });
    }

    /**
     * T16: re-advertising is bounded. R opens 40 spaces, one every tick, against a caught-up holder of all of them, so
     * they open and turn one after another over about 10 s. Each turn moves the set R's card names, but the card's
     * {@code space.catching} changes at most once a second, plus once at the start: the count is measured and bounded by
     * the span. At the end the card names none. Red without the interval in PeerNode.updateStanding (a change per move).
     */
    @Test
    void t16ManySpacesTurningMakeABoundedNumberOfAdChanges() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT16")) {
                int spaces = 40;
                CatchUpFleet.Node h = fleet.node("h");
                for (int i = 0; i < spaces; i++) {
                    write(fleet.space(h, name(i), b -> b), "task-", 20, HOUR);
                }
                fleet.run(Duration.ofSeconds(35));

                CatchUpFleet.Node r = fleet.node("r", "h");
                assertThat(fleet.until(Duration.ofSeconds(20), () -> r.sees(h))).isNotNegative();
                long changesBefore = r.node().standingChanges();
                long floodsBefore = r.node().keepaliveStats().floods();
                long start = fleet.clock.millis();
                List<ReplicatedSpace> opened = new ArrayList<>();
                for (int i = 0; i < spaces; i++) {
                    opened.add(fleet.space(r, name(i), b -> b));
                    fleet.tick();
                }
                assertThat(fleet.until(Duration.ofMinutes(1), () -> opened.stream()
                        .allMatch(s -> s.replicaState() == ReplicaState.CAUGHT_UP))).isNotNegative();
                long lastTurn = fleet.clock.millis();
                fleet.run(Duration.ofSeconds(3)); // the last held change goes out
                long changes = r.node().standingChanges() - changesBefore;
                long floods = r.node().keepaliveStats().floods() - floodsBefore;
                long span = lastTurn - start;
                long bound = 2 + span / 1_000 + 1;
                System.out.printf("[caught-up T16] %d spaces over %d ms: %d catching-hint changes (bound %d), %d self-ad"
                        + " floods%n", spaces, span, changes, bound, floods);
                assertThat(changes).as("at most one change a second, plus the first").isLessThanOrEqualTo(bound);
                assertThat(changes).as("fewer changes than spaces").isLessThan(spaces);
                assertThat(floods).as("each change floods the card once at most").isLessThanOrEqualTo(changes + 1);
                assertThat(r.node().advertisedHints(r.runtime().id()))
                        .containsEntry(StandingHints.STANDING_HINT, "1")
                        .doesNotContainKey(StandingHints.CATCHING_HINT);
                assertThat(h.node().standing(h.runtime().id(), r.id(), name(0)))
                        .as("the holder reads R's final card").isEqualTo(StandingHints.Standing.CAUGHT_UP);
            }
        });
    }

    /**
     * T18, run 111 of the live mixed case (srad/replica-caught-up.md §21.4, finding 4): R and J restart empty together,
     * and J's first opening matches R's empty set, a cover J gave while catching up. J then fills (2,000 entries, written
     * on J, standing in for a fill from its keeper), but none of it reaches R before 45 s: every answer and rumor from J
     * to R is lost until then. At R's lone bound the fallback begins; the early cover does not count, so R waits for a
     * cover from J after the bound, which comes once R has filled. Red without the start in
     * CatchUpRule.fresh (R turns at the bound on the early cover, holding nothing).
     */
    @Test
    void t18ACoverGivenBeforeTheFallbackBeganDoesNotCountAtTheBound() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT18")) {
                CatchUpFleet.Node j = fleet.node("j");
                CatchUpFleet.Node r = fleet.node("r", "j");
                long opened = fleet.clock.millis();
                ReplicatedSpace atJ = fleet.space(j);
                ReplicatedSpace replica = fleet.space(r);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                List<CatchUpFleet.Seen> seenJ = fleet.watch(atJ);
                long release = opened + 45_000;
                fleet.network.filter("j", "r", frame -> fleet.clock.millis() < release
                        && ("PULL_RESP".equals(frame.kind()) || "RUMOR".equals(frame.kind()))
                        ? LinkFilter.Verdict.drop() : LinkFilter.Verdict.pass());
                assertThat(fleet.until(Duration.ofSeconds(10), () -> replica.replicaStatus().holders().contains(j.id())))
                        .as("J names the space to R while both are empty").isNotNegative();
                fleet.run(Duration.ofSeconds(2)); // J's openings match R's empty set: covers J gives while catching up
                write(atJ, "task-", 2_000, HOUR);

                long took = fleet.until(Duration.ofMinutes(2), () -> !seen.isEmpty());
                System.out.printf("[caught-up T18] J turned at %d ms (%s); R turned at %d ms: %s, %d entries%n",
                        seenJ.isEmpty() ? -1 : seenJ.get(0).atMillis() - opened,
                        seenJ.isEmpty() ? null : seenJ.get(0).status(),
                        seen.isEmpty() ? -1 : seen.get(0).atMillis() - opened, replica.replicaStatus(),
                        seen.isEmpty() ? -1 : seen.get(0).count());
                assertThat(took).isNotNegative();
                CatchUpFleet.Seen turn = seen.get(0);
                assertThat(turn.status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(turn.status().detail()).as("by the fallback").contains("group restart");
                assertThat(turn.atMillis()).as("not on the cover from before the bound").isGreaterThanOrEqualTo(release);
                assertThat(turn.count()).as("J's whole set at the transition").isEqualTo(2_000);
            }
        });
    }

    /**
     * T19, the limit of §16.2 that T13a's first cut showed: as T13a, but the caught-up holder H answers 10 s late. The
     * empty Q, cut off from H, sees only R, so it turns by its own fallback at its lone bound. Q's card then lists the
     * space in {@code space.catching} and names it in {@code space.fallback}: caught up only by the fallback. R has H, a
     * properly caught-up holder, in view, so it does not count Q's covers and turns on H's, with H's whole set. Red
     * without the listing in PeerNode.updateStanding (R turned at 31 s on Q's cover, holding 9,101 of 10,000).
     */
    @Test
    void t19AHolderCaughtUpOnlyByTheFallbackDoesNotCoverBesideASlowCaughtUpHolder() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT19")) {
                CatchUpFleet.Node h = fleet.node("h");
                ReplicatedSpace atH = fleet.space(h);
                write(atH, "task-", 10_000, HOUR);
                fleet.run(Duration.ofSeconds(35));
                assertThat(atH.replicaState()).isEqualTo(ReplicaState.CAUGHT_UP);
                fleet.network.filter("h", "r", lateAnswers(10_000));

                CatchUpFleet.Node r = fleet.node("r", "h");
                long opened = fleet.clock.millis();
                ReplicatedSpace replica = fleet.space(r);
                List<CatchUpFleet.Seen> seen = fleet.watch(replica);
                assertThat(fleet.until(Duration.ofSeconds(20),
                        () -> replica.replicaStatus().holders().contains(h.id()))).isNotNegative();
                fleet.network.partition("q", "h");
                CatchUpFleet.Node q = fleet.node("q", "r");
                ReplicatedSpace atQ = fleet.space(q);
                List<CatchUpFleet.Seen> seenQ = fleet.watch(atQ);
                assertThat(fleet.until(Duration.ofMinutes(1), () -> !seenQ.isEmpty())).as("Q falls back").isNotNegative();
                assertThat(seenQ.get(0).status().detail()).contains("group restart");
                assertThat(fleet.until(Duration.ofSeconds(5),
                        () -> r.runtime().standing(q.id(), SPACE) == StandingHints.Standing.FALLBACK))
                        .as("R reads Q's card: caught up only by the fallback").isNotNegative();
                Map<String, String> qHints = q.node().advertisedHints(q.runtime().id());
                assertThat(StandingHints.lists(qHints.get(StandingHints.CATCHING_HINT), SPACE)).isTrue();
                assertThat(StandingHints.lists(qHints.get(StandingHints.FALLBACK_HINT), SPACE)).isTrue();

                long took = fleet.until(Duration.ofMinutes(3), () -> !seen.isEmpty());
                System.out.printf("[caught-up T19] Q turned at %d ms by the fallback; R turned after %d ms more: %s, %d"
                        + " entries%n", seenQ.get(0).atMillis() - opened, took, replica.replicaStatus(),
                        seen.isEmpty() ? -1 : seen.get(0).count());
                assertThat(took).isNotNegative();
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(0).status().covers()).as("only the caught-up holder's cover counts")
                        .containsExactly(h.id());
                assertThat(seen.get(0).status().detail()).doesNotContain("group restart");
                assertThat(seen.get(0).count()).as("H's whole set at the transition").isEqualTo(10_000);
            }
        });
    }

    /**
     * T20, the cost of §22.1, pinned: P, Q and R open together and fill from P, so each sees only catching holders and
     * all three turn by the fallback; their cards then list the space as caught up only by the fallback, and keep doing
     * so. R later reopens its space from its own export, equal to the group. Nobody in view is properly caught up, so R
     * trusts no cover before its own lone bound: it turns by the fallback after 30 s, where T4's properly caught-up group
     * covers it within a probe cycle. Red without the listing in PeerNode.updateStanding (R turns within seconds).
     */
    @Test
    void t20AMemberRestartingBesideAGroupThatTurnedByTheFallbackWaitsForItsOwnBound() throws Exception {
        deep(() -> {
            try (CatchUpFleet fleet = new CatchUpFleet("CatchUpT20")) {
                CatchUpFleet.Node p = fleet.node("p");
                CatchUpFleet.Node q = fleet.node("q", "p");
                CatchUpFleet.Node r = fleet.node("r", "p");
                ReplicatedSpace atP = fleet.space(p);
                ReplicatedSpace atQ = fleet.space(q);
                ReplicatedSpace atR = fleet.space(r);
                write(atP, "task-", 1_000, HOUR);
                assertThat(fleet.until(Duration.ofMinutes(1), () -> atP.replicaState() == ReplicaState.CAUGHT_UP
                        && atQ.replicaState() == ReplicaState.CAUGHT_UP && atR.replicaState() == ReplicaState.CAUGHT_UP))
                        .isNotNegative();
                for (ReplicatedSpace s : List.of(atP, atQ, atR)) {
                    assertThat(s.replicaStatus().detail()).as("all three by the fallback").contains("group restart");
                }
                fleet.run(Duration.ofSeconds(5)); // the cards' last change goes out
                assertThat(r.runtime().standing(p.id(), SPACE)).isEqualTo(StandingHints.Standing.FALLBACK);
                assertThat(r.runtime().standing(q.id(), SPACE)).isEqualTo(StandingHints.Standing.FALLBACK);

                byte[] saved = atR.exportState();
                atR.close();
                long opened = fleet.clock.millis();
                ReplicatedSpace reopened = fleet.space(r);
                reopened.importState(saved);
                List<CatchUpFleet.Seen> seen = fleet.watch(reopened);
                long took = fleet.until(Duration.ofMinutes(1), () -> !seen.isEmpty());
                System.out.printf("[caught-up T20] R reopened beside a group caught up by the fallback; turned after %d"
                        + " ms: %s%n", took, reopened.replicaStatus());
                assertThat(took).isNotNegative();
                assertThat(seen.get(0).atMillis() - opened).as("not before its own bound").isGreaterThanOrEqualTo(30_000);
                assertThat(seen.get(0).status().reason()).isEqualTo(ReplicaStatus.Reason.COVERED);
                assertThat(seen.get(0).status().detail()).contains("group restart");
                assertThat(seen.get(0).count()).isEqualTo(1_000);
            }
        });
    }

    private static String name(int i) {
        return String.format("s%02d", i);
    }
}
