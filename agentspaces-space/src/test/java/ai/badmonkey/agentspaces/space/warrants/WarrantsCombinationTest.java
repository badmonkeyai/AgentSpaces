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
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.warrants.Permission;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules.Standing;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.gossip.ReconcilableState;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.warrants.GrantSource;
import ai.badmonkey.agentspaces.space.SpaceAdmissionException;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.space.replicated.SpaceAdmission;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.TestClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.subject;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The combination flows of the authorization audit (srad/authorization.md §8 phase 6; audit record
 * reviews/AUTHORIZATION-AUDIT-2026-12-10.md). Each judge is tested alone elsewhere; these drive several at once over
 * {@link SimNetwork}, with scripted spoiler peers whose own replicas admit everything they write:
 * <ol>
 * <li>a door's stamped line and an asker's {@code confirm} question written on one side of a partition, beside a
 * spoiler's forged ones, then the partition heals;</li>
 * <li>an officer revoked by the founder in the middle of a deploy it carries out (a book with the deployment's role
 * and a grant to the deployment), while the deployment and the revoked officer keep writing;</li>
 * <li>a reader's {@code read} revoked while a drop box keeps writing into the closed space.</li>
 * </ol>
 * Each outcome is PREVENTED (refused at every honest replica, counted, never struck) or REPAIRED (converged after the
 * heal or the revocation).
 */
class WarrantsCombinationTest {

    private static final Lease HOUR = Lease.of(Duration.ofHours(1));
    private static final List<String> SPACES = List.of("chat", "ledger");

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final PeerIdentity founderId = WarrantsFixtures.id("combo-founder");
    private final GroupId groupId = GroupId.of("zWarrantsCombination");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zWarrantsCombination", founderId.peerId(),
            groupId, Instant.EPOCH, Duration.ofDays(30), "combination", GroupAdvertisement.MembershipPolicy.OPEN,
            ConflictStrategyType.LEASE_RACE, GroupAdvertisement.GossipParameters.defaults());

    private record Node(String name, PeerIdentity id, PeerNode node, GroupRuntime runtime, GroupWarrants warrants,
                        Map<String, ReplicatedSpace> spaces) {
        ReplicatedSpace space(String name) {
            return spaces.get(name);
        }
    }

    @AfterEach
    void tearDown() {
        nodes.forEach(PeerNode::close);
    }

    /** A member; a bypassing one's replicas admit everything it writes (a spoiler that skips its own checks). */
    private Node node(String name, long seed, PeerIdentity id, boolean bypass, String... seeds) throws IOException {
        PeerNode node = PeerNode.builder(id).clock(clock).randomSeed(seed).build();
        node.listen(network.register(name), name);
        nodes.add(node);
        List<RoleGrant> sourced = GroupWarrants.prepare(node, groupId, List.of(GrantSource.none()));
        List<PeerAdvertisement.Endpoint> endpoints = new ArrayList<>();
        for (String s : seeds) {
            endpoints.add(new PeerAdvertisement.Endpoint("mem", s, 0));
        }
        GroupRuntime runtime = node.joinGroup(groupAd,
                new GroupMembership.Config(Duration.ofMinutes(5), Duration.ofMinutes(1), 2), endpoints);
        GroupWarrants warrants = GroupWarrants.create(node, runtime, id, clock, sourced);
        Map<String, ReplicatedSpace> spaces = new LinkedHashMap<>();
        ReplicatedSpace warrantsSpace = ReplicatedSpace.builder(runtime, WarrantRules.SPACE, id, "app").clock(clock)
                .settleWindow(Duration.ZERO)
                .admission(bypass ? SpaceAdmission.group() : warrants.admission(WarrantRules.SPACE)).build();
        warrants.attach(warrantsSpace);
        spaces.put(WarrantRules.SPACE, warrantsSpace);
        for (String space : SPACES) {
            spaces.put(space, ReplicatedSpace.builder(runtime, space, id, "app").clock(clock).settleWindow(Duration.ZERO)
                    .admission(bypass ? SpaceAdmission.group() : warrants.admission(space)).build());
        }
        return new Node(name, id, node, runtime, warrants, spaces);
    }

    private void tick() {
        nodes.forEach(PeerNode::tick);
        clock.advance(Duration.ofSeconds(1));
    }

    private int tickUntil(int max, BooleanSupplier done) {
        for (int i = 0; i < max; i++) {
            if (done.getAsBoolean()) {
                return i;
            }
            tick();
        }
        return done.getAsBoolean() ? max : -1;
    }

    private long now() {
        return clock.instant().toEpochMilli();
    }

    /** chat guarded, attesting subject and confirm; ledger closed; the door, the asker and the readers and writers. */
    private static Map<String, RoleBook.SpaceRule> spaces() {
        Map<String, RoleBook.SpaceRule> spaces = new LinkedHashMap<>();
        spaces.put("chat", new RoleBook.SpaceRule("guarded", List.of("confirm", "subject")));
        spaces.put("ledger", new RoleBook.SpaceRule("closed", null));
        return spaces;
    }

    private static Map<String, RoleBook.CustomRole> roles() {
        Map<String, RoleBook.CustomRole> roles = new LinkedHashMap<>();
        roles.put("door", new RoleBook.CustomRole("Writes lines for signed-in people",
                List.of(Permission.parse("write chat own stamp subject"))));
        roles.put("asker", new RoleBook.CustomRole("Asks people to confirm",
                List.of(Permission.parse("write chat own stamp confirm"))));
        roles.put("reporter", new RoleBook.CustomRole("Reads the private ledger", List.of(Permission.parse("read ledger"))));
        roles.put("orders", new RoleBook.CustomRole("Drops orders into the ledger",
                List.of(Permission.parse("write ledger/Order#v1 own"))));
        return roles;
    }

    /** Until every honest replica counts the book and every node knows every other, and the condition holds. */
    private void allKnow(List<Node> all, List<Node> honest, BooleanSupplier also, String what) {
        assertThat(tickUntil(90, () -> also.getAsBoolean() && honest.stream().allMatch(x -> x.warrants().book().isPresent())
                && all.stream().allMatch(x -> all.stream().allMatch(y -> y == x
                        || x.runtime().membership().member(y.id().peerId()).isPresent()))))
                .as(what).isNotNegative();
    }

    private static int strikes(PeerNode node, ai.badmonkey.agentspaces.common.id.PeerId peer) throws Exception {
        var strikes = PeerNode.class.getDeclaredMethod("strikes", ai.badmonkey.agentspaces.common.id.PeerId.class);
        strikes.setAccessible(true);
        return (int) strikes.invoke(node, peer);
    }

    private static boolean contains(byte[] haystack, byte[] needle) {
        return ReadSecrecyTest.contains(haystack, needle);
    }

    /**
     * A door line, a confirm question and the person's yes, written while the door and the asker are cut off from the
     * founder and a member; a spoiler on their side writes a forged person line and a forged question beside them. On
     * the cut-off side the honest replicas drop the forgeries at once; after the heal the founder and the member get the
     * three honest lines and none of the forged ones. PREVENTED for the forgeries, REPAIRED for the honest lines.
     */
    @Test
    void aDoorLineAndAConfirmAcrossAPartitionThatHealsLandAndTheForgedOnesNeverDo() throws Exception {
        Node f = node("f", 1, founderId, false);
        f.warrants().writeBook("guarded", List.of(), roles(), spaces());
        Node d = node("d", 2, WarrantsFixtures.id("combo-door"), false, "f");
        Node a = node("a", 3, WarrantsFixtures.id("combo-asker"), false, "f");
        Node m = node("m", 4, WarrantsFixtures.id("combo-member"), false, "f");
        Node x = node("x", 5, WarrantsFixtures.id("combo-spoiler"), true, "f");
        f.warrants().grant(subject(d.id()), List.of("door"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        f.warrants().grant(subject(a.id()), List.of("asker"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        List<Node> all = List.of(f, d, a, m, x);
        List<Node> honest = List.of(f, d, a, m);
        allKnow(all, honest, () -> honest.stream().allMatch(n -> n.warrants().index().grant(subject(d.id()), now()).isPresent()
                && n.warrants().index().grant(subject(a.id()), now()).isPresent()), "the book and both grants reach everyone");

        for (Node cut : List.of(d, a, x)) {
            for (Node other : List.of(f, m)) {
                network.partition(cut.name(), other.name());
            }
        }
        d.space("chat").write(new TaskEntry("person-line", 1), HOUR, Map.of("subject", "person:ana"));
        a.space("chat").write(new TaskEntry("delete r-7?", 2), HOUR, Map.of("confirm", "confirm-7"));
        d.space("chat").write(new TaskEntry("person-yes", 3), HOUR, Map.of("subject", "person:ana"));
        x.space("chat").write(new TaskEntry("forged-line", 4), HOUR, Map.of("subject", "person:ana"));
        x.space("chat").write(new TaskEntry("forged-question", 5), HOUR, Map.of("confirm", "confirm-7"));
        assertThatThrownBy(() -> m.space("chat").write(new TaskEntry("honest-but-unstamped", 6), HOUR,
                Map.of("confirm", "confirm-7"))).as("the member's own check names the stamp").isInstanceOf(SpaceAdmissionException.class);
        assertThat(tickUntil(30, () -> d.space("chat").knownEntries() == 3 && a.space("chat").knownEntries() == 3))
                .as("the cut-off side shares the honest lines").isNotNegative();
        tickUntil(10, () -> false);
        for (Node n : List.of(d, a)) {
            assertThat(n.space("chat").knownEntries()).as(n.name() + " dropped both forgeries on its own side").isEqualTo(3);
        }
        assertThat(f.space("chat").knownEntries()).as("nothing crosses the partition").isZero();

        long healedAt = now();
        network.heal();
        int rounds = tickUntil(90, () -> f.space("chat").knownEntries() == 3 && m.space("chat").knownEntries() == 3);
        assertThat(rounds).as("REPAIRED: the honest lines reach the other side after the heal").isNotNegative();
        long repairMillis = now() - healedAt;
        tickUntil(30, () -> false);
        for (Node n : honest) {
            List<TaskEntry> lines = n.space("chat").readAll(Template.of(TaskEntry.class), 10);
            assertThat(lines).extracting(TaskEntry::topic).as(n.name() + " holds the honest lines only")
                    .containsExactlyInAnyOrder("person-line", "delete r-7?", "person-yes");
            assertThat(n.warrants().index().refusals().countReason("stamp")).as(n.name() + " counted the forgeries").isPositive();
            assertThat(strikes(n.node(), x.id().peerId())).as("refused, never struck").isZero();
        }
        assertThat(x.space("chat").knownEntries()).as("the spoiler fools only itself").isEqualTo(5);
        System.out.printf("MEASURE core.warrants.combination.heal = %d ms (%d rounds after the heal)%n", repairMillis, rounds);
    }

    /**
     * An officer deploys: it writes a book with the deployment's role and grants the deployment that role, and the
     * deployment's first orders land in the closed ledger. The founder then revokes the officer. The officer, still
     * running (a stolen key, or a deploy half done), grants a second deployment, and both deployments keep writing,
     * bypassing their own checks. Every honest replica drops the officer's standing, its book and both its grants: the
     * first orders stay (the freeze rule), every later one is refused as {@code standing} or {@code no-grant}.
     */
    @Test
    void anOfficerRevokedInTheMiddleOfADeployTakesItsBookAndGrantsWithIt() throws Exception {
        Node f = node("f", 11, founderId, false);
        Node o = node("o", 12, WarrantsFixtures.id("combo-officer"), false, "f");
        Node dep = node("dep", 13, WarrantsFixtures.id("combo-deployment"), true, "f");
        Node dep2 = node("dep2", 14, WarrantsFixtures.id("combo-deployment-2"), true, "f");
        Node m = node("m", 15, WarrantsFixtures.id("combo-reader"), false, "f");
        Map<String, RoleBook.CustomRole> base = new LinkedHashMap<>(roles());
        base.remove("orders");
        f.warrants().writeBook("guarded", List.of(subject(o.id())), base, spaces());
        f.warrants().grant(subject(o.id()), List.of("officer"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        f.warrants().grant(subject(m.id()), List.of("reporter"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        List<Node> honest = List.of(f, o, m);
        List<Node> all = List.of(f, o, dep, dep2, m);
        allKnow(all, honest, () -> honest.stream().allMatch(n -> n.warrants().index().standing(o.id().peerId(), now()) == Standing.OFFICER),
                "the officer has standing everywhere");

        // the deploy: the officer's book adds the deployment's role, and its grant names the deployment
        Map<String, RoleBook.CustomRole> deployed = new LinkedHashMap<>(base);
        deployed.put("d.orders", new RoleBook.CustomRole("Approved at review", List.of(Permission.parse("write ledger/Order#v1 own"))));
        RoleBook officersBook = o.warrants().writeBook("guarded", List.of(subject(o.id())), deployed, spaces());
        o.warrants().grant(subject(dep.id()), List.of("d.orders"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(60, () -> honest.stream().allMatch(n -> n.warrants().index().grant(subject(dep.id()), now()).isPresent()
                && n.warrants().book().map(b -> b.version() == officersBook.version()).orElse(false))))
                .as("the officer's book and grant count everywhere").isNotNegative();
        dep.space("ledger").write(new WarrantedSpaceTest.Order("before-1"), HOUR);
        dep.space("ledger").write(new WarrantedSpaceTest.Order("before-2"), HOUR);
        assertThat(tickUntil(30, () -> f.space("ledger").knownEntries() == 2 && m.space("ledger").knownEntries() == 2))
                .as("the deployment's first orders land").isNotNegative();

        // mid-deploy, the founder revokes the officer and drops it from the officers
        long revokedAt = now();
        f.warrants().revoke(subject(o.id()));
        f.warrants().writeBook("guarded", List.of(), base, spaces());
        // the officer carries on (a stolen key, or a deploy half done): its own replica already refuses to write a grant,
        // so it signs one out of band for a second deployment, which carries it in its hint to every replica
        assertThatThrownBy(() -> o.warrants().grant(subject(dep2.id()), List.of("d.orders"), WarrantRules.DEFAULT_GRANT_LIFETIME))
                .as("the revoked officer's own replica refuses its grant").isInstanceOf(SpaceAdmissionException.class);
        RoleGrant outOfBand = o.warrants().signGrant(subject(dep2.id()), List.of("d.orders"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        for (Node n : List.of(f, o, m)) {
            n.warrants().index().offerHint(List.of(outOfBand), now());
        }
        int rounds = tickUntil(60, () -> List.of(f, o, m).stream().allMatch(n ->
                n.warrants().index().standing(o.id().peerId(), now()) == Standing.NONE));
        assertThat(rounds).as("the revocation takes the officer's standing on every honest replica").isNotNegative();
        long repairMillis = now() - revokedAt;
        for (int i = 0; i < 3; i++) {
            dep.space("ledger").write(new WarrantedSpaceTest.Order("after-" + i), HOUR);
            dep2.space("ledger").write(new WarrantedSpaceTest.Order("second-" + i), HOUR);
        }
        tickUntil(40, () -> false);
        for (Node n : List.of(f, m)) {
            WarrantsIndex index = n.warrants().index();
            assertThat(index.book(now()).orElseThrow().issuer()).as(n.name() + ": the founder's book counts again")
                    .isEqualTo(f.id().peerId());
            assertThat(index.officers(now())).as(n.name() + ": only the founder is officer").containsExactly(subject(f.id()));
            assertThat(index.grant(subject(dep2.id()), now())).as(n.name() + ": the revoked officer's later grant counts nowhere").isEmpty();
            assertThat(n.space("ledger").readAll(Template.of(WarrantedSpaceTest.Order.class), 20))
                    .extracting(WarrantedSpaceTest.Order::id).as(n.name() + ": the first orders stay, nothing later lands")
                    .containsExactlyInAnyOrder("before-1", "before-2");
            assertThat(index.refusals().countReason("standing") + index.refusals().countReason("no-grant"))
                    .as(n.name() + " counted the later orders").isPositive();
        }
        assertThatThrownBy(() -> o.space("ledger").write(new WarrantedSpaceTest.Order("officer-after"), HOUR))
                .as("the revoked officer's own check refuses it too").isInstanceOf(SpaceAdmissionException.class);
        System.out.printf("MEASURE core.warrants.combination.officer-revoke = %d ms (%d rounds)%n", repairMillis, rounds);
    }

    /**
     * A reader of the closed ledger and a drop box that writes orders into it. While the drop box keeps writing, the
     * founder revokes the reader's {@code read}. Once the revocation counts at the holders, nothing the drop box writes
     * reaches the reader by any path, the reader keeps what it held (T15) and its agent reads none of it (D29h); the
     * founder gets every order.
     */
    @Test
    void aReadGrantRevokedWhileADropBoxWritesStopsTheFlowToTheReader() throws Exception {
        Node f = node("f", 21, founderId, false);
        f.warrants().writeBook("guarded", List.of(), roles(), spaces());
        Node r = node("r", 22, WarrantsFixtures.id("combo-ledger-reader"), false, "f");
        Node w = node("w", 23, WarrantsFixtures.id("combo-drop-box"), false, "f");
        f.warrants().grant(subject(r.id()), List.of("reporter"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        f.warrants().grant(subject(w.id()), List.of("orders"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        List<Node> all = List.of(f, r, w);
        allKnow(all, all, () -> all.stream().allMatch(n -> n.warrants().index().grant(subject(r.id()), now()).isPresent()
                && n.warrants().index().grant(subject(w.id()), now()).isPresent()), "the book and both grants reach everyone");
        assertThat(w.space("ledger").dropBox()).isTrue();

        for (int i = 0; i < 3; i++) {
            w.space("ledger").write(new WarrantedSpaceTest.Order("early-" + i), HOUR);
        }
        assertThat(tickUntil(40, () -> r.space("ledger").knownEntries() == 3)).as("the reader gets the drop box's orders").isNotNegative();

        // the revocation is written while the holders it must reach are cut off, so the drop box writes on in the window
        network.partition("f", "w");
        network.partition("f", "r");
        f.warrants().revoke(subject(r.id()));
        int writes = 0;
        for (int i = 0; i < 5; i++) {
            w.space("ledger").write(new WarrantedSpaceTest.Order("during-" + writes++), HOUR);
            tick();
        }
        int inWindow = r.space("ledger").knownEntries() - 3;
        network.heal();
        int rounds = 0;
        while (!all.stream().allMatch(n -> !n.warrants().index().peerReads(r.id().peerId(), "ledger", now()))) {
            w.space("ledger").write(new WarrantedSpaceTest.Order("during-" + writes++), HOUR); // it keeps writing meanwhile
            tick();
            assertThat(++rounds).as("the revocation counts everywhere").isLessThan(60);
        }
        AtomicLong lateIntoR = new AtomicLong();
        byte[] marker = "late-".getBytes(StandardCharsets.UTF_8);
        for (Node sender : List.of(f, w)) {
            network.tap(sender.name(), r.name(), frame -> {
                if (contains(frame, marker)) {
                    lateIntoR.incrementAndGet();
                }
            });
        }
        tickUntil(5, () -> false); // frames already on the wire when the last holder judged land first
        int heldAtRevocation = r.space("ledger").knownEntries();
        for (int i = 0; i < 5; i++) {
            w.space("ledger").write(new WarrantedSpaceTest.Order("late-" + i), HOUR);
            tick();
        }
        int total = 3 + writes + 5;
        assertThat(tickUntil(40, () -> f.space("ledger").knownEntries() == total)).as("the founder gets every order").isNotNegative();
        tickUntil(20, () -> false);
        assertThat(lateIntoR.get()).as("PREVENTED: no frame into the revoked reader carries a later order").isZero();
        assertThat(r.space("ledger").knownEntries()).as("T15: it keeps what it held, and gets nothing more")
                .isEqualTo(heldAtRevocation).isGreaterThanOrEqualTo(3);
        assertThatThrownBy(() -> r.space("ledger").readAll(Template.of(WarrantedSpaceTest.Order.class), 100))
                .as("D29h: its agent reads none of it now").isInstanceOf(SpaceAdmissionException.class);
        assertThat(w.space("ledger").servingTo(r.id().peerId())).isEqualTo(ReconcilableState.Serving.NONE);
        assertThat(w.space("ledger").knownEntries()).as("the drop box holds only its own orders").isEqualTo(total);
        System.out.printf("MEASURE core.warrants.combination.read-revoke = %d rounds after the heal; %d orders written"
                + " meanwhile, %d reached the reader in the cut-off window (T13: bounded by the partition)%n", rounds, writes, inWindow);
    }

    /**
     * D46 as a spoiler (authorization audit 2026-12-10, AZ6-01): a steward whose replica skips its own checks writes a
     * grant for the officer's subject at version 2^40, naming {@code member} only, and another for the subject of a
     * deployment the founder granted. Before D46 the officer lost {@code officer}, its standing and its book on every
     * replica, and the deployment its role. PREVENTED: every honest replica refuses both as {@code outranked}, without a
     * strike, and the officer, its book and the deployment's role keep counting.
     */
    @Test
    void aStewardThatTriesToDemoteTheOfficerIsPrevented() throws Exception {
        Node f = node("f", 31, founderId, false);
        Node o = node("o", 32, WarrantsFixtures.id("combo-d46-officer"), false, "f");
        Node s = node("s", 33, WarrantsFixtures.id("combo-d46-steward"), true, "f");
        Node m = node("m", 34, WarrantsFixtures.id("combo-d46-member"), false, "f");
        f.warrants().writeBook("guarded", List.of(subject(o.id())), roles(), spaces());
        f.warrants().grant(subject(o.id()), List.of("officer"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        f.warrants().grant(subject(s.id()), List.of("steward"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        f.warrants().grant(subject(m.id()), List.of("orders"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        List<Node> honest = List.of(f, o, m);
        allKnow(List.of(f, o, s, m), honest, () -> honest.stream().allMatch(n ->
                n.warrants().index().standing(o.id().peerId(), now()) == Standing.OFFICER
                        && n.warrants().index().standing(s.id().peerId(), now()) == Standing.STEWARD
                        && n.warrants().index().grant(subject(m.id()), now()).isPresent()), "the officer, the steward and the grant count");
        RoleBook officersBook = o.warrants().writeBook("guarded", List.of(subject(o.id())), roles(), spaces());
        assertThat(tickUntil(30, () -> honest.stream().allMatch(n -> n.warrants().index().bookVersion(now()) == officersBook.version())))
                .isNotNegative();

        long t = now();
        for (String target : List.of(subject(o.id()), subject(m.id()))) {
            Instant at = Instant.ofEpochMilli(t);
            RoleGrant unsigned = new RoleGrant(1, groupId, target, target.equals(subject(o.id())) ? List.of("member") : List.of(), 1,
                    1L << 40, new ai.badmonkey.agentspaces.common.hlc.HlcTimestamp(t, 0, s.id().peerId().value()), at,
                    at.plus(WarrantRules.DEFAULT_GRANT_LIFETIME), s.id().peerId(), s.id().rawPublicKey(), null);
            s.space(WarrantRules.SPACE).write(unsigned.withSig(s.id().sign(unsigned.signingBytes())), HOUR);
        }
        tickUntil(40, () -> false);
        for (Node n : honest) {
            WarrantsIndex index = n.warrants().index();
            assertThat(index.officers(now())).as(n.name() + ": PREVENTED, the officer keeps officer").contains(subject(o.id()));
            assertThat(index.bookVersion(now())).as(n.name() + ": and its book keeps counting").isEqualTo(officersBook.version());
            assertThat(index.grant(subject(m.id()), now()).orElseThrow().roles()).as(n.name() + ": the founder's grant counts")
                    .containsExactly("orders");
            assertThat(index.refusals().countReason("outranked")).as(n.name() + " counted both").isPositive();
            assertThat(strikes(n.node(), s.id().peerId())).as("they verify: never struck").isZero();
        }
        m.space("ledger").write(new WarrantedSpaceTest.Order("still-granted"), HOUR);
        assertThat(tickUntil(30, () -> f.space("ledger").knownEntries() == 1)).as("the deployment still writes").isNotNegative();
    }
}
