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

package ai.badmonkey.agentspaces.space.warrants;

import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.warrants.Permission;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.measure.Direction;
import ai.badmonkey.agentspaces.measure.Kind;
import ai.badmonkey.agentspaces.measure.Measure;
import ai.badmonkey.agentspaces.measure.Params;
import ai.badmonkey.agentspaces.measure.Rec;
import ai.badmonkey.agentspaces.measure.Unit;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.warrants.GrantSource;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.TestClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.NOW;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.T0;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.WEEK;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.agent;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.subject;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The measured qualities of srad/authorization.md phase 1: AZ-Q-PERF-01 (a judgement is a lookup: goal 1 µs, typical
 * 0.5 to 3 µs, out of bounds above 20 µs) and AZ-Q-PERF-02 (the hint adds at most 2 KiB per self-advertisement; idle
 * traffic of a warranted group within 5 % of a legacy group's). Each number goes to the measurements store; the
 * asserts are the out-of-bounds limits only.
 */
class WarrantsQualitiesTest {

    private final WarrantsFixtures f = new WarrantsFixtures();

    @Test
    void aJudgementIsALookupInTheCompiledView() {
        WarrantsIndex index = f.index();
        index.offer(f.firstBook(), NOW);
        index.offer(f.grant(f.founder, subject(f.officer), List.of("officer"), 1, T0, WEEK), NOW);
        index.offer(f.grant(f.founder, subject(f.worker), List.of("worker", "door"), 1, T0, WEEK), NOW);
        for (int i = 0; i < 200; i++) { // a realistic group: 200 more subjects with grants
            PeerIdentity id = WarrantsFixtures.id("perf-" + i);
            index.offer(f.grant(f.founder, subject(id), List.of(i % 2 == 0 ? "worker" : "reporter"), 1, T0, WEEK), NOW);
        }
        AgentId worker = agent(f.worker);
        AgentId member = agent(f.member);
        Map<String, String> tags = Map.of("thread", "main");
        long compiles = index.compiles();
        int warm = 300_000;
        int n = 1_000_000;
        long sink = 0;
        for (int i = 0; i < warm; i++) {
            sink += judge(index, i % 2 == 0 ? worker : member, i, tags) ? 1 : 0;
        }
        long start = System.nanoTime();
        for (int i = 0; i < n; i++) {
            sink += judge(index, i % 2 == 0 ? worker : member, warm + i, tags) ? 1 : 0;
        }
        double nsPer = (System.nanoTime() - start) / (double) n;
        assertThat(sink).isPositive();
        assertThat(index.compiles()).as("standing is recomputed on a change, not per delta").isEqualTo(compiles);
        Measure.record("core.warrants.judge", Unit.NS, Direction.LOWER, nsPer,
                Rec.with().params(Params.of("subjects", "203", "mix", "take-any+write-stamp")).kind(Kind.PERF));
        System.out.printf("AZ-Q-PERF-01: %.0f ns per judgement over %d judgements%n", nsPer, n);
        assertThat(nsPer).as("out of bounds above 20 µs").isLessThan(20_000);
    }

    private static boolean judge(WarrantsIndex index, AgentId agent, int i, Map<String, String> tags) {
        return (i & 1) == 0
                ? index.judge(agent, "take", "jobs", "com.example.Job#v1", false, Map.of(), NOW + (i & 1023)).permitted()
                : index.judge(agent, "write", "chat", "com.example.ChatMessage#v1", true, tags, NOW + (i & 1023)).permitted();
    }

    @Test
    void fourGrantsFitTheHint() {
        List<RoleGrant> grants = new ArrayList<>();
        grants.add(f.grant(f.founder, subject(f.worker), List.of("worker", "door"), 1, T0, WEEK));
        grants.add(f.grant(f.founder, WarrantRules.agentSubject(agent(f.worker)), List.of("reporter"), 1, T0, WEEK));
        grants.add(f.grant(f.founder, WarrantRules.delegationSubject(new byte[32]), List.of("orders"), 1, T0, WEEK));
        grants.add(f.grant(f.officer, subject(f.worker), List.of("serve"), 2, T0, WEEK));
        String hint = WarrantRules.hint(grants);
        int decoded = Base64.getUrlDecoder().decode(hint).length;
        Measure.record("core.warrants.hint-bytes", Unit.BYTES, Direction.LOWER, decoded,
                Rec.with().params(Params.of("grants", "4")).kind(Kind.RESOURCE));
        Measure.record("core.warrants.hint-text-bytes", Unit.BYTES, Direction.LOWER, hint.length(),
                Rec.with().params(Params.of("grants", "4")).kind(Kind.RESOURCE));
        System.out.printf("AZ-Q-PERF-02: four grants are %d bytes decoded, %d as hint text%n", decoded, hint.length());
        assertThat(decoded).isLessThanOrEqualTo(WarrantRules.MAX_HINT_BYTES);
        assertThat(GroupWarrants.fitHint(grants)).hasSize(4);
    }

    @Test
    void theIdleTrafficSplit() throws Exception {
        long legacy = idleBytes(Idle.LEGACY);
        long four = idleBytes(Idle.LEGACY_FOUR_SPACES);
        long noHint = idleBytes(Idle.WARRANTED_NO_HINT);
        long hint = idleBytes(Idle.WARRANTED);
        System.out.printf("IDLE-SPLIT legacy=%d legacy+1space=%d warranted-no-hint=%d warranted=%d%n", legacy, four,
                noHint, hint);
        List<String> nine = List.of("s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9");
        long legacy9 = idleBytes(Idle.LEGACY, nine);
        long warranted9 = idleBytes(Idle.WARRANTED, nine);
        System.out.printf("IDLE-SPLIT nine spaces: legacy=%d warranted=%d (%+.1f %%)%n", legacy9, warranted9,
                100.0 * (warranted9 / (double) legacy9 - 1.0));
        Measure.record("core.warrants.idle-traffic-ratio", Unit.PERCENT, Direction.LOWER,
                100.0 * (warranted9 / (double) legacy9 - 1.0),
                Rec.with().params(Params.of("harness", "sim", "members", "3", "spaces", "9")).kind(Kind.RESOURCE));
        Measure.record("core.warrants.idle-extra-stream", Unit.PERCENT, Direction.LOWER,
                100.0 * (noHint / (double) legacy - 1.0),
                Rec.with().params(Params.of("harness", "sim", "members", "3", "spaces", "3")).kind(Kind.RESOURCE));
    }

    @Test
    void idleTrafficOfAWarrantedGroupStaysCloseToALegacyGroups() throws Exception {
        long legacy = idleBytes(false);
        long warranted = idleBytes(true);
        double ratio = warranted / (double) legacy;
        Measure.record("core.warrants.idle-traffic-ratio", Unit.PERCENT, Direction.LOWER, 100.0 * (ratio - 1.0),
                Rec.with().params(Params.of("harness", "sim", "members", "3", "spaces", "3")).kind(Kind.RESOURCE));
        System.out.printf("AZ-Q-PERF-02: idle bytes over 120 s, legacy %d, warranted %d (%+.1f %%); refusals over 180 s"
                        + " %d%n", legacy, warranted, 100.0 * (ratio - 1.0), refusals.get());
        // AZ-Q-REL-02: an observer's entries every late replica refuses cost bounded re-offers, not one per round
        Measure.record("core.warrants.idle-refusals", Unit.COUNT, Direction.LOWER, refusals.get(),
                Rec.with().params(Params.of("harness", "sim", "seconds", "180", "spaces", "3")).kind(Kind.COUNT));
        assertThat(refusals.get()).as("bounded re-offers: at most a few per refused entry, not one per round")
                .isLessThan(30);
        assertThat(ratio).as("out of bounds above 1.5x a legacy group's idle traffic").isLessThan(1.5);
    }

    /** Three members, three application spaces, one entry each; the bytes of 120 idle seconds after a warm-up. */
    private final AtomicLong refusals = new AtomicLong();

    /** A member's write that waits until its replica may write: at once without warrants, else once its book counts. */
    private record Pending(GroupWarrants waitFor, Runnable write) {
        boolean writeIfAllowed() {
            if (waitFor != null && waitFor.book().isEmpty()) {
                return false;
            }
            try {
                write.run();
            } catch (ai.badmonkey.agentspaces.space.SpaceAdmissionException notYet) {
                return false; // its grant has not counted yet: the next warm-up tick tries again
            }
            return true;
        }
    }

    /**
     * The idle runs: legacy with three spaces, legacy with a fourth plain space, warranted without and with a hint; and
     * for D29 (read secrecy) three runs in which the third member writes no ledger entry: legacy, warranted with a
     * {@code keeper} role (read and write the ledger) granted to the second member and the ledger {@code open}, and the
     * same with the ledger {@code closed}, so the third member is served none of it.
     */
    enum Idle { LEGACY, LEGACY_FOUR_SPACES, WARRANTED_NO_HINT, WARRANTED, LEGACY_D29, WARRANTED_KEEPER_OPEN,
        WARRANTED_KEEPER_CLOSED }

    @Test
    void idleTrafficWithAClosedSpaceIsNoWorseThanWithAnOpenOne() throws Exception {
        long legacy = idleBytes(Idle.LEGACY_D29);
        long open = idleBytes(Idle.WARRANTED_KEEPER_OPEN);
        long closed = idleBytes(Idle.WARRANTED_KEEPER_CLOSED);
        double openRatio = 100.0 * (open / (double) legacy - 1.0);
        double closedRatio = 100.0 * (closed / (double) legacy - 1.0);
        System.out.printf("D29 IDLE legacy=%d warranted-open-ledger=%d (%+.1f %%) warranted-closed-ledger=%d (%+.1f %%)%n",
                legacy, open, openRatio, closed, closedRatio);
        Measure.record("core.warrants.idle-traffic-ratio-closed", Unit.PERCENT, Direction.LOWER, closedRatio,
                Rec.with().params(Params.of("harness", "sim", "members", "3", "spaces", "3", "closed", "1"))
                        .kind(Kind.RESOURCE));
        assertThat(closed).as("D29: a closed space served to fewer members costs no more idle traffic than an open one")
                .isLessThanOrEqualTo(open);
        assertThat(closed / (double) legacy).as("out of bounds above 1.5x a legacy group's idle traffic").isLessThan(1.5);
    }

    private long idleBytes(boolean warrants) throws Exception {
        return idleBytes(warrants ? Idle.WARRANTED : Idle.LEGACY);
    }

    private long idleBytes(Idle mode) throws Exception {
        return idleBytes(mode, List.of("jobs", "ledger", "chat"));
    }

    private long idleBytes(Idle mode, List<String> spaceNames) throws Exception {
        boolean warrants = mode == Idle.WARRANTED || mode == Idle.WARRANTED_NO_HINT
                || mode == Idle.WARRANTED_KEEPER_OPEN || mode == Idle.WARRANTED_KEEPER_CLOSED;
        boolean d29 = mode == Idle.LEGACY_D29 || mode == Idle.WARRANTED_KEEPER_OPEN
                || mode == Idle.WARRANTED_KEEPER_CLOSED;
        TestClock clock = TestClock.create();
        SimNetwork network = new SimNetwork();
        List<PeerNode> nodes = new ArrayList<>();
        PeerIdentity founder = WarrantsFixtures.id("idle-founder");
        GroupId group = GroupId.of("zIdleGroup");
        GroupAdvertisement ad = new GroupAdvertisement("aspace://" + group.value(), founder.peerId(), group,
                Instant.EPOCH, Duration.ofDays(30), "idle", GroupAdvertisement.MembershipPolicy.OPEN,
                ConflictStrategyType.LEASE_RACE, GroupAdvertisement.GossipParameters.defaults());
        List<String> names = List.of("a", "b", "c");
        AtomicLong bytes = new AtomicLong();
        AtomicLong counting = new AtomicLong();
        for (String from : names) {
            for (String to : names) {
                if (!from.equals(to)) {
                    network.tap(from, to, frame -> {
                        if (counting.get() == 1) {
                            bytes.addAndGet(frame.length);
                        }
                    });
                }
            }
        }
        List<GroupWarrants> bound = new ArrayList<>();
        // D27: a member's replica writes nothing before its book counts. So that every mode writes at the same point,
        // each member's entries are written in the warm-up once its replica may write: a legacy member's at once, a
        // warranted member's when its book counts. The founder writes at build, as before.
        List<Pending> pending = new ArrayList<>();
        try {
            for (int i = 0; i < names.size(); i++) {
                PeerIdentity id = i == 0 ? founder : WarrantsFixtures.id("idle-" + i);
                PeerNode node = PeerNode.builder(id).clock(clock).randomSeed(i + 1).build();
                node.listen(network.register(names.get(i)), names.get(i));
                nodes.add(node);
                List<RoleGrant> sourced = warrants ? GroupWarrants.prepare(node, group, List.of(GrantSource.none())) : List.of();
                GroupRuntime runtime = node.joinGroup(ad, new GroupMembership.Config(Duration.ofMinutes(5),
                        Duration.ofMinutes(1), 2), i == 0 ? List.of() : List.of(new PeerAdvertisement.Endpoint("mem", "a", 0)));
                GroupWarrants gw = null;
                if (warrants) {
                    gw = GroupWarrants.create(node, runtime, id, clock, sourced);
                    gw.attach(ReplicatedSpace.builder(runtime, WarrantRules.SPACE, id, "app").clock(clock)
                            .admission(gw.admission(WarrantRules.SPACE)).build());
                    bound.add(gw);
                } else if (mode == Idle.LEGACY_FOUR_SPACES) {
                    ReplicatedSpace fourth = ReplicatedSpace.builder(runtime, WarrantRules.SPACE, id, "app").clock(clock)
                            .build();
                    TaskEntry entry = new TaskEntry("book-" + i, i);
                    if (i > 0) {
                        pending.add(new Pending(null, () -> fourth.write(entry, Lease.of(Duration.ofHours(2)))));
                    } else {
                        fourth.write(entry, Lease.of(Duration.ofHours(2)));
                    }
                }
                // the observer's replica bypasses its own check (D27: an honest one could write neither before its
                // book nor, as an observer, after it), so every other replica refuses its entries, as REL-02 means
                boolean bypass = mode == Idle.WARRANTED && i == 1;
                for (String space : spaceNames) {
                    ReplicatedSpace.Builder b = ReplicatedSpace.builder(runtime, space, id, "app").clock(clock);
                    if (gw != null && !bypass) {
                        b.admission(gw.admission(space));
                    }
                    ReplicatedSpace s = b.build();
                    if (d29 && i == 2 && "ledger".equals(space)) {
                        continue; // the D29 runs: the third member writes no ledger entry (it may not, when closed)
                    }
                    TaskEntry entry = new TaskEntry(space + "-" + i, i);
                    if (i > 0) {
                        pending.add(new Pending(bypass ? null : gw, () -> s.write(entry, Lease.of(Duration.ofHours(2)))));
                    } else {
                        s.write(entry, Lease.of(Duration.ofHours(2)));
                    }
                }
            }
            if (warrants) {
                GroupWarrants fw = bound.getFirst();
                if (d29) {
                    Map<String, RoleBook.CustomRole> roles = Map.of("keeper", new RoleBook.CustomRole(
                            "Reads and writes the ledger", List.of(Permission.parse("read ledger"),
                            Permission.parse("write ledger own"))));
                    String posture = mode == Idle.WARRANTED_KEEPER_CLOSED ? "closed" : "open";
                    fw.writeBook("open", List.of(), roles, Map.of("ledger", new RoleBook.SpaceRule(posture, null)));
                    fw.grant(subject(WarrantsFixtures.id("idle-1")), List.of("keeper"),
                            WarrantRules.DEFAULT_GRANT_LIFETIME);
                } else {
                    fw.writeBook("open", List.of(), Map.of(), Map.of());
                }
                if (mode == Idle.WARRANTED) {
                    fw.grant(subject(WarrantsFixtures.id("idle-1")), List.of("observer"),
                            WarrantRules.DEFAULT_GRANT_LIFETIME);
                }
            }
            for (int t = 0; t < 60; t++) { // warm-up: membership, the first rounds, the book
                pending.removeIf(Pending::writeIfAllowed);
                nodes.forEach(PeerNode::tick);
                clock.advance(Duration.ofSeconds(1));
            }
            assertThat(pending).as("every member's book arrived within the warm-up").isEmpty();
            counting.set(1);
            for (int t = 0; t < 120; t++) {
                nodes.forEach(PeerNode::tick);
                clock.advance(Duration.ofSeconds(1));
            }
            counting.set(0);
            for (GroupWarrants gw : bound) {
                refusals.addAndGet(gw.index().refusals().total());
            }
            return bytes.get();
        } finally {
            nodes.forEach(PeerNode::close);
        }
    }
}
