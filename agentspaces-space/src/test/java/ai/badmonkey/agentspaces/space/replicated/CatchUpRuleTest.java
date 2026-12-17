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
import ai.badmonkey.agentspaces.peering.node.StandingHints;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * T1 of srad/replica-caught-up.md §7: the caught-up rule of SPEC §7.3, branch by branch, as traces of events with the
 * transitions written by hand; and the conformance vectors {@code tools/conformance/caughtup/caughtup.json} the ports
 * mirror, which are these traces. The vectors are checked three ways: each trace's hand-written transitions are what
 * {@link CatchUpRule} makes, the file holds exactly these traces (write it again with {@code -Dcaughtup.write=true}),
 * and the file replayed through the rule, as a port's runner replays it, gives the file's transitions.
 */
class CatchUpRuleTest {

    static final String FILE = "tools/conformance/caughtup/caughtup.json";
    private static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    record Settings(int peers, long aloneMs, long ceilingMs, long rearmMs, boolean preferKeeper) {
        static final Settings DEFAULTS = new Settings(1, 30_000, 300_000, 120_000, true);
    }

    /**
     * One event: open, admit, leave, keeper, held, covered, tick, deadline (the next deadline the rule names), or
     * standing (a member's {@code space.standing=1} hint, its {@code space.catching} value, step 2, and its
     * {@code space.fallback} value, §22.1).
     */
    record Ev(long at, String op, String peer, Boolean keeper, String how, Long expect, Boolean standing,
              String catching, String fallback) {
        Ev(long at, String op, String peer, Boolean keeper, String how, Long expect) {
            this(at, op, peer, keeper, how, expect, null, null, null);
        }
    }

    /** One transition the trace expects; {@code fallback} for a COVERED turn by the group-restart fallback. */
    record Exp(long at, String state, String reason, long took, List<String> covers, List<String> holders, String by,
               String how, long empty, boolean fallback) {
        Exp(long at, String state, String reason, long took, List<String> covers, List<String> holders, String by,
            String how, long empty) {
            this(at, state, reason, took, covers, holders, by, how, empty, false);
        }
    }

    /** A trace; {@code space} names the replica's space for the standing events of step 2, null in step 1's. */
    record Trace(String name, String about, Settings settings, boolean local, String space, List<Ev> events,
                 List<Exp> expect) {
    }

    /** The space the step 2 traces' replica holds, which a {@code space.catching} value may name. */
    static final String SPACE = "tasks";

    /** A small builder for a trace. */
    private static final class T {
        final String name;
        final String about;
        Settings settings = Settings.DEFAULTS;
        boolean local;
        String space;
        final List<Ev> events = new ArrayList<>();
        final List<Exp> expect = new ArrayList<>();

        T(String name, String about) {
            this.name = name;
            this.about = about;
        }

        T settings(Settings s) {
            settings = s;
            return this;
        }

        T local() {
            local = true;
            return this;
        }

        /** A member's standing hints: whether its card says {@code space.standing=1}, and its catching value. */
        T standing(long at, String peer, boolean standing, String catching) {
            return standing(at, peer, standing, catching, null);
        }

        /** As above, with the card's {@code space.fallback} value (§22.1). */
        T standing(long at, String peer, boolean standing, String catching, String fallback) {
            space = SPACE;
            events.add(new Ev(at, "standing", peer, null, null, null, standing, catching, fallback));
            return this;
        }

        T open(long at, String... view) {
            events.add(new Ev(at, "open", null, null, null, null));
            for (String member : view) {
                boolean keeper = member.startsWith("K");
                events.add(new Ev(at, "admit", member, keeper, null, null));
            }
            return this;
        }

        T admit(long at, String peer) {
            events.add(new Ev(at, "admit", peer, peer.startsWith("K"), null, null));
            return this;
        }

        T leave(long at, String peer) {
            events.add(new Ev(at, "leave", peer, null, null, null));
            return this;
        }

        T keeper(long at, String peer, boolean keeper) {
            events.add(new Ev(at, "keeper", peer, keeper, null, null));
            return this;
        }

        T held(long at, String peer) {
            events.add(new Ev(at, "held", peer, null, null, null));
            return this;
        }

        T covered(long at, String peer, String how) {
            events.add(new Ev(at, "covered", peer, null, how, null));
            return this;
        }

        T tick(long at) {
            events.add(new Ev(at, "tick", null, null, null, null));
            return this;
        }

        T deadline(long at, Long expect) {
            events.add(new Ev(at, "deadline", null, null, null, expect));
            return this;
        }

        T turns(long at, String reason, long took, List<String> covers, List<String> holders, String by, String how) {
            expect.add(new Exp(at, "CAUGHT_UP", reason, took, covers, holders, by, how, 0));
            return this;
        }

        T rearms(long at, long empty) {
            expect.add(new Exp(at, "CATCHING_UP", "PENDING", 0, List.of(), List.of(), null, null, empty));
            return this;
        }

        /** A COVERED turn by the group-restart fallback (step 2). */
        T fallsBack(long at, long took, List<String> covers, List<String> holders, String by, String how) {
            expect.add(new Exp(at, "CAUGHT_UP", "COVERED", took, covers, holders, by, how, 0, true));
            return this;
        }

        Trace build() {
            return new Trace(name, about, settings, local, space, List.copyOf(events), List.copyOf(expect));
        }
    }

    /** The traces: every branch of the rule, each with its transitions written by hand. */
    static List<Trace> traces() {
        List<Trace> all = new ArrayList<>();
        all.add(new T("local", "a local space is caught up from the start and ignores every event").local()
                .open(0, "P").covered(10, "P", "PULLED").tick(400_000).leave(500_000, "P").admit(900_000, "P")
                .deadline(900_000, null).build());
        all.add(new T("covered-by-pull", "E3: a pull answered with nothing left covers the replica")
                .open(0, "P").deadline(0, 30_000L).held(100, "P").deadline(100, 300_000L)
                .covered(2_400, "P", "PULLED")
                .turns(2_400, "COVERED", 2_400, List.of("P"), List.of("P"), "P", "PULLED")
                .deadline(2_400, null).build());
        all.add(new T("remainder-is-no-cover", "a holder whose answers keep a remainder never covers; the ceiling ends it")
                .open(0, "P").held(100, "P").held(5_000, "P").tick(29_999).tick(30_000).tick(299_999).tick(300_000)
                .turns(300_000, "CEILING", 300_000, List.of(), List.of("P"), null, null).build());
        all.add(new T("alone", "no member in view: alone exactly at the bound")
                .open(0).deadline(0, 30_000L).tick(29_999).tick(30_000)
                .turns(30_000, "ALONE", 30_000, List.of(), List.of(), null, null).build());
        all.add(new T("alone-beside-a-non-holder", "a member in view that never names the space does not delay alone")
                .open(0, "Q").tick(29_999).tick(30_000)
                .turns(30_000, "ALONE", 30_000, List.of(), List.of(), null, null).build());
        all.add(new T("alone-from-the-last-admission", "the lone bound counts from the later of opening and the last admission")
                .open(0).admit(10_000, "Q").deadline(10_000, 40_000L).tick(30_000).tick(39_999).tick(40_000)
                .turns(40_000, "ALONE", 40_000, List.of(), List.of(), null, null).build());
        all.add(new T("a-holder-delays-alone", "a holder in view stops the lone bound; when it leaves, the bound applies again")
                .open(0, "P").held(1_000, "P").deadline(1_000, 300_000L).tick(30_000).tick(49_999)
                .leave(50_000, "P").turns(50_000, "ALONE", 50_000, List.of(), List.of(), null, null).build());
        all.add(new T("cover-from-outside-the-view", "evidence from a member not in view does not cover")
                .open(0).covered(100, "P", "MATCHED").admit(200, "P").tick(30_199).tick(30_200)
                .turns(30_200, "ALONE", 30_200, List.of(), List.of(), null, null).build());
        all.add(new T("held-without-view", "a member that named the space before it entered the view is a holder once in view")
                .open(0).held(100, "P").admit(200, "P").deadline(200, 300_000L).covered(900, "P", "PROBED")
                .turns(900, "COVERED", 900, List.of("P"), List.of("P"), "P", "PROBED").build());
        all.add(new T("peers-2", "two distinct holders must cover")
                .settings(new Settings(2, 30_000, 300_000, 120_000, true))
                .open(0, "P", "Q").covered(100, "P", "MATCHED").covered(500, "Q", "AUDITED")
                .turns(500, "COVERED", 500, List.of("P", "Q"), List.of("P", "Q"), "Q", "AUDITED").build());
        all.add(new T("one-cover-per-member", "a member covers once, whatever kinds of evidence it sends")
                .settings(new Settings(2, 30_000, 300_000, 120_000, true))
                .open(0, "P", "Q").covered(100, "P", "PULLED").covered(200, "P", "PROBED").held(300, "Q")
                .tick(299_999).tick(300_000)
                .turns(300_000, "CEILING", 300_000, List.of("P"), List.of("P", "Q"), null, null).build());
        all.add(new T("peers-more-than-holders", "with fewer holders than peers, only the ceiling ends it")
                .settings(new Settings(2, 30_000, 300_000, 120_000, true))
                .open(0, "P").covered(700, "P", "PULLED").deadline(700, 300_000L).tick(299_999).tick(300_000)
                .turns(300_000, "CEILING", 300_000, List.of("P"), List.of("P"), null, null).build());
        all.add(new T("keeper-cover-required", "while a keeper holding the space is in view, one cover must be the keeper's")
                .open(0, "K", "Q").held(100, "K").covered(200, "Q", "MATCHED").tick(30_000)
                .covered(900, "K", "PULLED")
                .turns(900, "COVERED", 900, List.of("Q", "K"), List.of("K", "Q"), "K", "PULLED").build());
        all.add(new T("keeper-that-holds-nothing", "a keeper that never names the space does not hold the turn back")
                .open(0, "K", "Q").covered(200, "Q", "MATCHED")
                .turns(200, "COVERED", 200, List.of("Q"), List.of("Q"), "Q", "MATCHED").build());
        all.add(new T("keeper-leaves", "a keeper holder leaving the view lets the other covers count")
                .open(0, "K", "Q").held(100, "K").covered(200, "Q", "PROBED").leave(5_000, "K")
                .turns(5_000, "COVERED", 5_000, List.of("Q"), List.of("Q"), "Q", "PROBED").build());
        all.add(new T("keeper-flag-arrives", "a member's card turning keeper while it holds the space holds the turn back")
                .open(0, "P", "Q").held(100, "P").keeper(150, "P", true).covered(200, "Q", "MATCHED")
                .covered(300, "P", "AUDITED")
                .turns(300, "COVERED", 300, List.of("Q", "P"), List.of("P", "Q"), "P", "AUDITED").build());
        all.add(new T("prefer-keeper-off", "with prefer-keeper off any holder covers")
                .settings(new Settings(1, 30_000, 300_000, 120_000, false))
                .open(0, "K", "Q").held(100, "K").covered(200, "Q", "MATCHED")
                .turns(200, "COVERED", 200, List.of("Q"), List.of("K", "Q"), "Q", "MATCHED").build());
        all.add(new T("ceiling", "a holder that never completes: the ceiling, exactly")
                .open(0, "P").held(10, "P").deadline(10, 300_000L).tick(299_999).tick(300_000)
                .turns(300_000, "CEILING", 300_000, List.of(), List.of("P"), null, null).build());
        all.add(new T("no-ceiling", "ceiling 0: a holder that never completes keeps the replica catching up")
                .settings(new Settings(1, 30_000, 0, 120_000, true))
                .open(0, "P").held(10, "P").deadline(10, null).tick(3_600_000).build());
        all.add(new T("everyone-restarted-empty", "empty replicas match each other: covered on empty")
                .open(0, "Q").held(50, "Q").covered(50, "Q", "MATCHED")
                .turns(50, "COVERED", 50, List.of("Q"), List.of("Q"), "Q", "MATCHED").build());
        all.add(new T("sticky", "once caught up, evidence and short empty views change nothing")
                .open(0, "P").covered(1_000, "P", "PULLED")
                .turns(1_000, "COVERED", 1_000, List.of("P"), List.of("P"), "P", "PULLED")
                .leave(10_000, "P").admit(70_000, "P").held(70_100, "P").tick(500_000).build());
        all.add(new T("rearm", "an empty view of at least rearm-after, then a member: catching up again, earned in one round")
                .open(0, "P").covered(1_000, "P", "PULLED")
                .turns(1_000, "COVERED", 1_000, List.of("P"), List.of("P"), "P", "PULLED")
                .leave(10_000, "P").admit(130_000, "P").rearms(130_000, 120_000).deadline(130_000, 160_000L)
                .covered(131_000, "P", "PULLED")
                .turns(131_000, "COVERED", 1_000, List.of("P"), List.of("P"), "P", "PULLED").build());
        all.add(new T("rearm-never", "rearm-after 0 never re-arms")
                .settings(new Settings(1, 30_000, 300_000, 0, true))
                .open(0, "P").covered(1_000, "P", "PULLED")
                .turns(1_000, "COVERED", 1_000, List.of("P"), List.of("P"), "P", "PULLED")
                .leave(10_000, "P").admit(4_000_000, "P").build());
        all.add(new T("rearm-after-alone", "a lone replica whose view stayed empty re-arms when the first member arrives")
                .open(0).tick(30_000).turns(30_000, "ALONE", 30_000, List.of(), List.of(), null, null)
                .admit(150_000, "P").rearms(150_000, 150_000).held(150_100, "P").covered(151_000, "P", "PULLED")
                .turns(151_000, "COVERED", 1_000, List.of("P"), List.of("P"), "P", "PULLED").build());
        all.add(new T("rearm-then-alone", "a re-armed replica whose member never names the space turns alone again")
                .open(0, "P").covered(1_000, "P", "PULLED")
                .turns(1_000, "COVERED", 1_000, List.of("P"), List.of("P"), "P", "PULLED")
                .leave(2_000, "P").admit(200_000, "Q").rearms(200_000, 198_000).tick(229_999).tick(230_000)
                .turns(230_000, "ALONE", 30_000, List.of(), List.of(), null, null).build());
        all.addAll(standingTraces());
        return all;
    }

    /**
     * Step 2 (srad/replica-caught-up.md §3.5): the traces with standing hints. The replica's space is {@link #SPACE};
     * a member's {@code space.catching} value lists it, lists others, or is {@code *}.
     */
    static List<Trace> standingTraces() {
        List<Trace> all = new ArrayList<>();
        all.add(new T("standing-caught-up-holder-covers", "a holder that reports standing and does not list the space covers; a list names only whole names")
                .open(0, "P").standing(0, "P", true, "notes,task,tasks2").held(100, "P")
                .covered(900, "P", "PULLED")
                .turns(900, "COVERED", 900, List.of("P"), List.of("P"), "P", "PULLED").build());
        all.add(new T("standing-catching-holder-does-not-cover", "a holder that lists the space as catching up covers nothing; a caught-up holder then does")
                .open(0, "P", "H").standing(0, "P", true, "notes,tasks").standing(0, "H", true, null)
                .held(100, "H").covered(200, "P", "MATCHED").deadline(200, 300_000L)
                .covered(900, "H", "AUDITED")
                .turns(900, "COVERED", 900, List.of("H"), List.of("H", "P"), "H", "AUDITED").build());
        all.add(new T("standing-cover-given-while-catching-stays-void", "a cover given while catching up does not count once the holder is caught up; its next cover does")
                .open(0, "P").standing(0, "P", true, "*").held(100, "P").covered(200, "P", "MATCHED")
                .standing(5_000, "P", true, null).tick(6_000).covered(7_000, "P", "PROBED")
                .turns(7_000, "COVERED", 7_000, List.of("P"), List.of("P"), "P", "PROBED").build());
        all.add(new T("standing-catching-again-voids-the-cover", "a holder that says it is catching up again loses its cover until it covers once more")
                .settings(new Settings(2, 30_000, 300_000, 120_000, true))
                .open(0, "P", "Q").standing(0, "P", true, null).standing(0, "Q", true, null)
                .covered(100, "P", "PULLED").standing(200, "P", true, "tasks").covered(300, "Q", "PULLED")
                .standing(400, "P", true, null).tick(450).covered(500, "P", "PROBED")
                .turns(500, "COVERED", 500, List.of("Q", "P"), List.of("P", "Q"), "P", "PROBED").build());
        all.add(new T("standing-old-holder-counts", "a holder whose card reports no standing (an older node) counts as in step 1")
                .open(0, "O", "P").standing(0, "P", true, "*").held(100, "P").covered(150, "P", "MATCHED")
                .covered(500, "O", "PULLED")
                .turns(500, "COVERED", 500, List.of("O"), List.of("P", "O"), "O", "PULLED").build());
        all.add(new T("standing-catching-without-standing-is-unknown", "a catching list without space.standing=1 is not read: the member counts as an older node")
                .open(0, "P").standing(0, "P", false, "tasks").covered(400, "P", "MATCHED")
                .turns(400, "COVERED", 400, List.of("P"), List.of("P"), "P", "MATCHED").build());
        all.add(new T("standing-catching-keeper-does-not-block", "a keeper holder that is itself catching up gives no cover that counts, so it does not hold the turn back")
                .open(0, "K", "H").standing(0, "K", true, "*").standing(0, "H", true, null)
                .held(100, "K").held(100, "H").covered(200, "K", "AUDITED").covered(500, "H", "PULLED")
                .turns(500, "COVERED", 500, List.of("H"), List.of("K", "H"), "H", "PULLED").build());
        all.add(new T("group-restart-falls-back-keeper-first", "every holder catches up: at the lone bound covers count again, the keeper's named")
                .open(0, "K", "Q").standing(0, "K", true, "*").standing(0, "Q", true, "*")
                .held(100, "K").held(100, "Q").covered(200, "Q", "MATCHED").covered(300, "K", "AUDITED")
                .deadline(300, 30_000L).tick(29_999)
                .covered(30_000, "Q", "MATCHED").covered(30_000, "K", "AUDITED")
                .fallsBack(30_000, 30_000, List.of("Q", "K"), List.of("K", "Q"), "K", "AUDITED")
                .tick(30_000).deadline(30_000, null).build());
        all.add(new T("group-restart-waits-for-the-keeper", "in the fallback a keeper holder must still cover; it turns on the keeper's cover")
                .open(0, "K", "Q").standing(0, "K", true, "*").standing(0, "Q", true, "tasks")
                .held(100, "K").covered(200, "Q", "MATCHED").tick(30_000).deadline(30_000, 300_000L)
                .covered(30_500, "Q", "MATCHED").covered(31_000, "K", "PULLED")
                .fallsBack(31_000, 31_000, List.of("Q", "K"), List.of("K", "Q"), "K", "PULLED").build());
        all.add(new T("fallback-from-the-last-admission", "the fallback's bound counts from the later of the start and the last admission")
                .open(0, "Q").standing(0, "Q", true, "*").held(100, "Q").covered(100, "Q", "MATCHED")
                .standing(20_000, "R", true, "*").admit(20_000, "R").held(20_100, "R").deadline(20_100, 50_000L)
                .covered(35_000, "Q", "PROBED").tick(49_999).covered(50_000, "Q", "MATCHED")
                .fallsBack(50_000, 50_000, List.of("Q"), List.of("Q", "R"), "Q", "MATCHED").tick(50_000).build());
        all.add(new T("caught-up-holder-ends-the-fallback", "a holder free of catching up that arrives before the bound is the one that must cover")
                .open(0, "Q").standing(0, "Q", true, "*").held(100, "Q").covered(200, "Q", "MATCHED")
                .standing(10_000, "H", true, null).admit(10_000, "H").held(10_500, "H")
                .deadline(10_500, 300_000L).tick(40_000).covered(41_000, "H", "PULLED")
                .turns(41_000, "COVERED", 41_000, List.of("H"), List.of("Q", "H"), "H", "PULLED").build());
        all.add(new T("catching-holders-hold-alone-back", "a catching holder that never covers holds ALONE back; the ceiling ends it")
                .open(0, "Q").standing(0, "Q", true, "*").held(100, "Q").deadline(100, 30_000L).tick(30_000)
                .deadline(30_000, 300_000L).tick(300_000)
                .turns(300_000, "CEILING", 300_000, List.of(), List.of("Q"), null, null).build());
        all.addAll(fallbackTraces());
        return all;
    }

    /**
     * Fallback hardening (srad/replica-caught-up.md §22.1): a member caught up only by the fallback is not trusted
     * outside a fallback of the replica's own, and the fallback counts only covers from its start on.
     */
    static List<Trace> fallbackTraces() {
        List<Trace> all = new ArrayList<>();
        all.add(new T("fallback-counts-only-covers-after-it-began", "a cover given before the fallback began (both empty, the holder catching) does not count at the bound; the holder's next cover does")
                .open(0, "J").standing(0, "J", true, "*").held(100, "J").covered(1_000, "J", "MATCHED")
                .deadline(1_000, 30_000L).tick(29_999).tick(30_000).deadline(30_000, 300_000L)
                .covered(30_700, "J", "AUDITED")
                .fallsBack(30_700, 30_700, List.of("J"), List.of("J"), "J", "AUDITED")
                .deadline(30_700, null).build());
        all.add(new T("fallback-standing-is-not-trusted-before-the-bound", "a holder caught up only by the fallback (listed in space.catching and space.fallback) covers nothing before the bound; in the fallback its new cover counts")
                .open(0, "Q").standing(0, "Q", true, "tasks", "tasks").held(100, "Q").covered(200, "Q", "PULLED")
                .deadline(200, 30_000L).tick(30_000).covered(31_000, "Q", "PULLED")
                .fallsBack(31_000, 31_000, List.of("Q"), List.of("Q"), "Q", "PULLED").build());
        all.add(new T("fallback-standing-does-not-cover-beside-a-caught-up-holder", "while a properly caught-up holder is in view, a holder caught up only by the fallback never covers, past the bound too; the caught-up holder's cover turns the replica")
                .open(0, "H", "Q").standing(0, "H", true, null).standing(0, "Q", true, "notes,tasks", "*")
                .held(100, "H").held(100, "Q").covered(31_000, "Q", "PULLED").tick(40_000)
                .deadline(40_000, 300_000L).covered(41_000, "H", "AUDITED")
                .turns(41_000, "COVERED", 41_000, List.of("H"), List.of("H", "Q"), "H", "AUDITED").build());
        all.add(new T("fallback-hint-alone-is-not-read", "space.fallback names only spaces space.catching lists: a name in it alone leaves the member caught up")
                .open(0, "P").standing(0, "P", true, null, "tasks").held(100, "P").covered(500, "P", "PULLED")
                .turns(500, "COVERED", 500, List.of("P"), List.of("P"), "P", "PULLED").build());
        all.add(new T("fallback-names-the-keeper-when-the-caught-up-holder-leaves", "the fallback begins when the last caught-up holder leaves; the covers since the bound count and the keeper's is named")
                .open(0, "K", "Q", "H").standing(0, "K", true, "*", "*").standing(0, "Q", true, "*")
                .standing(0, "H", true, null).held(100, "K").held(100, "Q").held(100, "H")
                .covered(30_500, "Q", "MATCHED").covered(30_600, "K", "AUDITED").leave(31_000, "H")
                .fallsBack(31_000, 31_000, List.of("Q", "K"), List.of("K", "Q"), "K", "AUDITED").build());
        return all;
    }

    // ---- the rule run over a trace, as a port's runner runs it

    static List<Exp> replay(Settings s, boolean local, String space, List<Ev> events, List<String> failures) {
        CatchUpRule<String> rule = null;
        List<Exp> out = new ArrayList<>();
        for (Ev e : events) {
            CatchUpRule.Transition<String> t = null;
            switch (e.op()) {
                case "open" -> rule = local ? CatchUpRule.local()
                        : CatchUpRule.replicated(s.peers(), s.aloneMs(), s.ceilingMs(), s.rearmMs(), s.preferKeeper(),
                        e.at());
                case "admit" -> t = rule.admit(e.peer(), Boolean.TRUE.equals(e.keeper()), e.at());
                case "leave" -> t = rule.leave(e.peer(), e.at());
                case "keeper" -> t = rule.keeper(e.peer(), Boolean.TRUE.equals(e.keeper()), e.at());
                case "held" -> t = rule.held(e.peer(), e.at());
                case "covered" -> t = rule.covered(e.peer(), e.how(), e.at());
                case "standing" -> {
                    // the hints as a card carries them, read by the shared function every port mirrors
                    StandingHints.Standing standing = StandingHints.standing(
                            Boolean.TRUE.equals(e.standing()) ? "1" : null, e.catching(), e.fallback(), space);
                    t = rule.standing(e.peer(), standing.reports(), !standing.trusted(), e.at());
                }
                case "tick" -> t = rule.tick(e.at());
                case "deadline" -> {
                    long next = rule.nextDeadline();
                    Long got = next == CatchUpRule.NEVER ? null : next;
                    if (!java.util.Objects.equals(got, e.expect())) {
                        failures.add("deadline at " + e.at() + ": expected " + e.expect() + ", got " + got);
                    }
                }
                default -> throw new IllegalArgumentException("unknown op " + e.op());
            }
            if (t != null) {
                out.add(new Exp(t.atMillis(), t.state().name(), t.reason().name(), t.tookMillis(),
                        List.copyOf(t.covers()), List.copyOf(t.holders()), t.by(), t.how(), t.emptyMillis(),
                        t.fallback()));
            }
        }
        return out;
    }

    @Test
    void everyTraceMakesTheTransitionsWrittenForIt() {
        for (Trace trace : traces()) {
            List<String> failures = new ArrayList<>();
            List<Exp> got = replay(trace.settings(), trace.local(), trace.space(), trace.events(), failures);
            assertThat(failures).as(trace.name()).isEmpty();
            assertThat(got).as(trace.name()).isEqualTo(trace.expect());
        }
    }

    @Test
    void aLocalRuleIsCaughtUpForGood() {
        CatchUpRule<String> rule = CatchUpRule.local();
        assertThat(rule.state()).isEqualTo(ReplicaState.CAUGHT_UP);
        assertThat(rule.admit("P", false, 1)).isNull();
        assertThat(rule.tick(Long.MAX_VALUE / 2)).isNull();
        assertThat(rule.nextDeadline()).isEqualTo(CatchUpRule.NEVER);
    }

    @Test
    void theVectorsFileHoldsExactlyTheseTraces() throws IOException {
        Path file = workspaceFile();
        String generated = render();
        if (Boolean.getBoolean("caughtup.write")) {
            Files.createDirectories(file.getParent());
            Files.writeString(file, generated, StandardCharsets.UTF_8);
        }
        assumeTrue(Files.exists(file), "no workspace vectors next to this checkout: " + file);
        assertThat(Files.readString(file, StandardCharsets.UTF_8))
                .as("regenerate with -Dcaughtup.write=true").isEqualTo(generated);
    }

    @Test
    void theVectorsFileReplaysThroughTheRule() throws IOException {
        Path file = workspaceFile();
        assumeTrue(Files.exists(file), "no workspace vectors next to this checkout: " + file);
        JsonNode root = JSON.readTree(file.toFile());
        assertThat(root.path("traces").size()).isEqualTo(traces().size());
        for (JsonNode trace : root.path("traces")) {
            JsonNode s = trace.path("settings");
            Settings settings = new Settings(s.path("peers").asInt(), s.path("aloneMs").asLong(),
                    s.path("ceilingMs").asLong(), s.path("rearmMs").asLong(), s.path("preferKeeper").asBoolean());
            List<Ev> events = new ArrayList<>();
            for (JsonNode e : trace.path("events")) {
                events.add(new Ev(e.path("at").asLong(), e.path("op").asText(), text(e, "peer"),
                        e.has("keeper") ? e.path("keeper").asBoolean() : null, text(e, "how"),
                        e.has("expect") && !e.path("expect").isNull() ? e.path("expect").asLong() : null,
                        e.has("standing") ? e.path("standing").asBoolean() : null, text(e, "catching"),
                        text(e, "fallback")));
            }
            List<String> failures = new ArrayList<>();
            List<Exp> got = replay(settings, trace.path("local").asBoolean(), text(trace, "space"), events, failures);
            String name = trace.path("name").asText();
            assertThat(failures).as(name).isEmpty();
            List<Exp> want = new ArrayList<>();
            for (JsonNode x : trace.path("expect")) {
                want.add(new Exp(x.path("at").asLong(), x.path("state").asText(), x.path("reason").asText(),
                        x.path("took").asLong(), strings(x.path("covers")), strings(x.path("holders")), text(x, "by"),
                        text(x, "how"), x.path("empty").asLong(), x.path("fallback").asBoolean()));
            }
            assertThat(got).as(name).isEqualTo(want);
        }
    }

    private static String text(JsonNode node, String field) {
        return node.hasNonNull(field) ? node.path(field).asText() : null;
    }

    private static List<String> strings(JsonNode array) {
        List<String> out = new ArrayList<>();
        array.forEach(n -> out.add(n.asText()));
        return out;
    }

    /** The vectors as JSON, keys in a fixed order, absent fields left out. */
    static String render() throws IOException {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("version", 1);
        root.put("rule", "SPEC §7.3, The caught-up state; srad/replica-caught-up.md §2.5");
        root.put("generator", "agentspaces-space CatchUpRuleTest (-Dcaughtup.write=true)");
        List<Object> traces = new ArrayList<>();
        for (Trace t : traces()) {
            Map<String, Object> trace = new LinkedHashMap<>();
            trace.put("name", t.name());
            trace.put("about", t.about());
            trace.put("local", t.local());
            if (t.space() != null) {
                trace.put("space", t.space());
            }
            Map<String, Object> s = new LinkedHashMap<>();
            s.put("peers", t.settings().peers());
            s.put("aloneMs", t.settings().aloneMs());
            s.put("ceilingMs", t.settings().ceilingMs());
            s.put("rearmMs", t.settings().rearmMs());
            s.put("preferKeeper", t.settings().preferKeeper());
            trace.put("settings", s);
            List<Object> events = new ArrayList<>();
            for (Ev e : t.events()) {
                Map<String, Object> ev = new LinkedHashMap<>();
                ev.put("at", e.at());
                ev.put("op", e.op());
                if (e.peer() != null) {
                    ev.put("peer", e.peer());
                }
                if (e.keeper() != null) {
                    ev.put("keeper", e.keeper());
                }
                if (e.how() != null) {
                    ev.put("how", e.how());
                }
                if (e.standing() != null) {
                    ev.put("standing", e.standing());
                }
                if (e.catching() != null) {
                    ev.put("catching", e.catching());
                }
                if (e.fallback() != null) {
                    ev.put("fallback", e.fallback());
                }
                if (e.op().equals("deadline")) {
                    ev.put("expect", e.expect());
                }
                events.add(ev);
            }
            trace.put("events", events);
            List<Object> expect = new ArrayList<>();
            for (Exp x : t.expect()) {
                Map<String, Object> ex = new LinkedHashMap<>();
                ex.put("at", x.at());
                ex.put("state", x.state());
                ex.put("reason", x.reason());
                ex.put("took", x.took());
                ex.put("covers", x.covers());
                ex.put("holders", x.holders());
                if (x.by() != null) {
                    ex.put("by", x.by());
                    ex.put("how", x.how());
                }
                if (x.empty() != 0) {
                    ex.put("empty", x.empty());
                }
                if (x.fallback()) {
                    ex.put("fallback", true);
                }
                expect.add(ex);
            }
            trace.put("expect", expect);
            traces.add(trace);
        }
        root.put("traces", traces);
        return JSON.writeValueAsString(root) + "\n";
    }

    /** The vectors file of the workspace this checkout sits in, found by walking up from the working directory. */
    static Path workspaceFile() {
        Path dir = Path.of("").toAbsolutePath();
        for (Path p = dir; p != null; p = p.getParent()) {
            if (Files.isDirectory(p.resolve("tools/conformance"))) {
                return p.resolve(FILE);
            }
        }
        return dir.resolve(FILE);
    }
}
