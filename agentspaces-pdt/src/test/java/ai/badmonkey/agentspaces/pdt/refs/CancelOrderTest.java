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
package ai.badmonkey.agentspaces.pdt.refs;

import ai.badmonkey.agentspaces.pdt.values.PMap;
import ai.badmonkey.agentspaces.test.LinkFilter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The order of cancels across owners (PD-R-03, PD-R-06): a superseded version never becomes a head again because its
 * successor, owned by another writer, was cancelled first. Each owner cancels its own superseded versions a cancel
 * grace after it saw them superseded, so two owners who saw the supersession at different times cancel a parent and its
 * child in either order. When the child goes first, the parent is superseded through no live entry: it is a head again
 * on every peer, and its own owner, which now holds it as a head, never cancels it.
 *
 * <p>The scenario fixes that order on the fleet clock: {@code a} writes P, {@code b} writes C over P and then D over C,
 * and the ref stream into {@code a} runs {@link #LATE} behind, so {@code a} sees P superseded that much after {@code b}
 * sees C superseded, and {@code b}'s grace on C ends first. On a loaded host the same inversion comes from the order of
 * the nodes' runs within one instant (SpoilerConcurrentHeadsTest, hypothesis 2).
 */
class CancelOrderTest {

    private static final String NAME = "ledger";
    private static final String REF_STREAM = "space:" + RefFleet.REF_SPACE;
    /** How far the ref stream into {@code a} runs behind: four ticks, so the order holds by whole ticks. */
    private static final long LATE = 4 * RefFleet.PERIOD_MILLIS;

    private final RefFleet fleet = new RefFleet();

    @AfterEach
    void tearDown() {
        fleet.close();
    }

    @Test
    void aSuccessorCancelledBeforeItsSupersededParentLeavesNoParentAsAHead() throws Exception {
        RefFleet.Peer a = fleet.newPeer("a", 7101);
        RefFleet.Peer b = fleet.newPeer("b", 7102, "a");
        RefFleet.Peer r = fleet.newPeer("r", 7103, "a");
        fleet.settle(12);
        Ref<PMap<String, String>> onA = a.pdt().mapRef(NAME, RefFleet.STR, RefFleet.STR);
        Ref<PMap<String, String>> onB = b.pdt().mapRef(NAME, RefFleet.STR, RefFleet.STR);
        Ref<PMap<String, String>> onR = r.pdt().mapRef(NAME, RefFleet.STR, RefFleet.STR);
        long quiet = Refs.CANCEL_GRACE_MILLIS
                + fleet.peers.stream().mapToLong(p -> p.runtime().gossip().repairWindowMillis()).max().orElseThrow();
        Duration bound = Duration.ofMillis(quiet + Refs.UNLOADABLE_BACKOFF * RefFleet.DEADLINE.toMillis() * 3 / 2);

        String p = onA.swap(m -> m.assoc("base", "p")).root();
        assertThat(fleet.runFor(bound, () -> onB.heads().roots().equals(List.of(p)) && onR.heads().roots().equals(List.of(p))
                && b.store().complete(p) && r.store().complete(p))).as("every member holds P").isTrue();

        // from here the ref stream into a runs behind, on the fleet clock
        AutoCloseable late = fleet.network.filter(null, "a", frame -> frame.header().map(h -> h.carriesStream(REF_STREAM)).orElse(false)
                ? LinkFilter.Verdict.delay(LATE) : LinkFilter.Verdict.pass());
        String c = onB.swap(m -> m.assoc("kc", "c")).root();
        fleet.tickAll();
        String d = onB.swap(m -> m.assoc("kd", "d")).root();
        fleet.tickAll();
        late.close(); // later frames pass; the delayed ones arrive at their time
        assertThat(c).isNotEqualTo(d);

        // past both graces and a repair window, every member reads D alone, and neither P nor C is a live entry
        fleet.runFor(Duration.ofMillis(LATE + 2 * quiet), () -> false); // the whole span, on the fleet clock
        List<String> liveOnR = RefFleet.headEntries(r, NAME).stream().map(e -> e.value().root()).toList();
        System.out.printf("CancelOrderTest: P %s, C %s, D %s; heads on a %s, b %s, r %s; live on r %s%n", tail(p), tail(c), tail(d),
                tails(onA.heads().roots()), tails(onB.heads().roots()), tails(onR.heads().roots()), tails(liveOnR));
        assertThat(onR.heads().roots()).as("the reader's heads: D alone, no superseded version a head again").containsExactly(d);
        assertThat(onA.heads().roots()).as("P's owner's heads").containsExactly(d);
        assertThat(liveOnR).as("the live versions on the reader: P and C are cancelled").containsExactly(d);
        assertThat(onR.deref().toMap()).containsEntry("base", "p").containsEntry("kc", "c").containsEntry("kd", "d");
    }

    private static String tail(String root) {
        return root.substring(root.length() - 5);
    }

    private static List<String> tails(List<String> roots) {
        return roots.stream().map(CancelOrderTest::tail).toList();
    }
}
