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
import ai.badmonkey.agentspaces.api.entry.EntryId;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Matchers;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.warrants.Permission;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.measure.Direction;
import ai.badmonkey.agentspaces.measure.Kind;
import ai.badmonkey.agentspaces.measure.Measure;
import ai.badmonkey.agentspaces.measure.Params;
import ai.badmonkey.agentspaces.measure.Rec;
import ai.badmonkey.agentspaces.measure.Unit;
import ai.badmonkey.agentspaces.peering.blocks.BlockExchange;
import ai.badmonkey.agentspaces.peering.gossip.ReconcilableState;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.warrants.GrantSource;
import ai.badmonkey.agentspaces.space.SpaceAdmissionException;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import ai.badmonkey.agentspaces.test.LinkFilter;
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
 * Read secrecy for {@code closed} spaces on a {@link SimNetwork} (SPEC §7.5a <em>Read secrecy</em>; srad/authorization.md
 * D29, AZ-E-04, T15): a holder serves a closed space only to a peer that reads it. {@code f} founds the group, {@code r}
 * holds {@code reporter} ({@code read ledger}), {@code n} is a plain member, and {@code w} holds {@code orders}
 * ({@code write ledger/Order#v1 own}, no read), a drop box. {@code ledger} and {@code vault} are closed, {@code jobs}
 * guarded and {@code lobby} open.
 */
class ReadSecrecyTest {

    private static final Lease HOUR = Lease.of(Duration.ofHours(1));
    private static final List<String> SPACES = List.of("ledger", "jobs", "lobby");
    private static final byte[] LEDGER_STREAM = "space:ledger".getBytes(StandardCharsets.UTF_8);

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final PeerIdentity founderId = WarrantsFixtures.id("secrecy-founder");
    private final GroupId groupId = GroupId.of("zReadSecrecy");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zReadSecrecy", founderId.peerId(),
            groupId, Instant.EPOCH, Duration.ofDays(30), "secrecy", GroupAdvertisement.MembershipPolicy.OPEN,
            ConflictStrategyType.LEASE_RACE, GroupAdvertisement.GossipParameters.defaults());

    private record Node(String name, PeerIdentity id, PeerNode node, GroupRuntime runtime, GroupWarrants warrants,
                        Map<String, ReplicatedSpace> spaces, BlockExchange blocks) {
        ReplicatedSpace space(String name) {
            return spaces.get(name);
        }
    }

    @AfterEach
    void tearDown() {
        nodes.forEach(PeerNode::close);
    }

    private Node node(String name, long seed, PeerIdentity id, String... seeds) throws IOException {
        PeerNode node = PeerNode.builder(id).clock(clock).randomSeed(seed).build();
        node.listen(network.register(name), name);
        nodes.add(node);
        List<ai.badmonkey.agentspaces.api.warrants.RoleGrant> sourced =
                GroupWarrants.prepare(node, groupId, List.of(GrantSource.none()));
        List<PeerAdvertisement.Endpoint> endpoints = new ArrayList<>();
        for (String s : seeds) {
            endpoints.add(new PeerAdvertisement.Endpoint("mem", s, 0));
        }
        GroupRuntime runtime = node.joinGroup(groupAd,
                new GroupMembership.Config(Duration.ofMinutes(5), Duration.ofMinutes(1), 2), endpoints);
        GroupWarrants warrants = GroupWarrants.create(node, runtime, id, clock, sourced);
        BlockExchange blocks = new BlockExchange(runtime, CborCodec.defaultCodec());
        Map<String, ReplicatedSpace> spaces = new LinkedHashMap<>();
        ReplicatedSpace warrantsSpace = ReplicatedSpace.builder(runtime, WarrantRules.SPACE, id, "app").clock(clock)
                .settleWindow(Duration.ZERO).admission(warrants.admission(WarrantRules.SPACE)).build();
        warrants.attach(warrantsSpace);
        spaces.put(WarrantRules.SPACE, warrantsSpace);
        for (String space : SPACES) {
            spaces.put(space, ReplicatedSpace.builder(runtime, space, id, "app").clock(clock).settleWindow(Duration.ZERO)
                    .blocks(blocks).admission(warrants.admission(space)).build());
        }
        return new Node(name, id, node, runtime, warrants, spaces, blocks);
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

    /** The book: the standard roles and spaces, and {@code vault} closed. */
    private RoleBook writeBook(Node founder) {
        Map<String, RoleBook.SpaceRule> spaces = new LinkedHashMap<>(WarrantsFixtures.spaces());
        spaces.put("vault", new RoleBook.SpaceRule("closed", null));
        Map<String, RoleBook.CustomRole> roles = new LinkedHashMap<>(WarrantsFixtures.roles());
        roles.put("vault-writer", new RoleBook.CustomRole("Drops into the vault",
                List.of(Permission.parse("write vault own"))));
        roles.put("taker", new RoleBook.CustomRole("Takes from the ledger",
                List.of(Permission.parse("take ledger any"))));
        return founder.warrants().writeBook("guarded", List.of(), roles, spaces);
    }

    /** The founder, a reader, a plain member and a drop box, with the book and the grants everywhere. */
    private List<Node> fleet() throws IOException {
        Node f = node("f", 1, founderId);
        writeBook(f);
        Node r = node("r", 2, WarrantsFixtures.id("secrecy-reader"), "f");
        Node n = node("n", 3, WarrantsFixtures.id("secrecy-member"), "f");
        Node w = node("w", 4, WarrantsFixtures.id("secrecy-writer"), "f");
        f.warrants().grant(subject(r.id()), List.of("reporter"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        f.warrants().grant(subject(w.id()), List.of("orders"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        List<Node> all = List.of(f, r, n, w);
        assertThat(tickUntil(60, () -> all.stream().allMatch(x -> x.warrants().book().isPresent()
                && x.warrants().index().grant(subject(r.id()), now()).isPresent()
                && x.warrants().index().grant(subject(w.id()), now()).isPresent()
                && all.stream().allMatch(y -> y == x || x.runtime().membership().member(y.id().peerId()).isPresent()))))
                .as("the book and both grants reach every member").isNotNegative();
        return all;
    }

    /** Counts the frames into a member that name a stream, on every link from the others. */
    private AtomicLong framesNaming(Node into, byte[] stream, List<Node> from) {
        AtomicLong count = new AtomicLong();
        for (Node sender : from) {
            if (sender != into) {
                network.tap(sender.name(), into.name(), frame -> {
                    if (contains(frame, stream)) {
                        count.incrementAndGet();
                    }
                });
            }
        }
        return count;
    }

    static boolean contains(byte[] haystack, byte[] needle) {
        outer:
        for (int i = 0; i + needle.length <= haystack.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }

    /** The entries a member's replica holds, whether or not its agent may read them (D29h judges reads per agent). */
    private static int count(Node n, String space) {
        return n.space(space).knownEntries();
    }

    @Test
    void aReaderGetsAClosedSpaceAndANonReaderGetsNothingByAnyPath() throws Exception {
        List<Node> all = fleet();
        Node f = all.get(0);
        Node r = all.get(1);
        Node n = all.get(2);
        AtomicLong intoN = framesNaming(n, LEDGER_STREAM, all);
        AtomicLong intoR = framesNaming(r, LEDGER_STREAM, all);
        for (int i = 0; i < 5; i++) {
            f.space("ledger").write(new TaskEntry("secret-" + i, i), HOUR);
        }
        f.space("jobs").write(new TaskEntry("job", 1), HOUR);
        f.space("lobby").write(new TaskEntry("hello", 1), HOUR);
        assertThat(tickUntil(30, () -> count(r, "ledger") == 5)).as("the reader gets every entry").isNotNegative();
        assertThat(tickUntil(30, () -> count(n, "jobs") == 1 && count(n, "lobby") == 1))
                .as("guarded and open spaces reach the plain member as before").isNotNegative();
        tickUntil(40, () -> false); // forty rounds of anti-entropy, probes and announcements
        assertThat(count(n, "ledger")).as("PREVENTED: the plain member holds none of the closed space").isZero();
        assertThat(intoR.get()).as("the tap sees the stream on the reader's links").isPositive();
        assertThat(intoN.get()).as("no frame into the plain member names the closed stream, by any path").isZero();
        assertThat(f.space("ledger").servingTo(n.id().peerId())).isEqualTo(ReconcilableState.Serving.NONE);
        assertThat(n.space("ledger").servingTo(f.id().peerId())).as("left out both ways")
                .isEqualTo(ReconcilableState.Serving.NONE);
        assertThat(f.space("ledger").servingTo(r.id().peerId())).isEqualTo(ReconcilableState.Serving.FULL);
        assertThat(f.runtime().gossip().pushesSkipped()).as("the holders left the member out of every push").isPositive();
        assertThat(f.runtime().gossip().withheld().values().stream().mapToLong(Long::longValue).sum())
                .as("an honest member never asks for what it may not read").isZero();
    }

    @Test
    void aReaderThatLosesReadStopsReceivingAtOnceAndKeepsWhatItHeld() throws Exception {
        List<Node> all = fleet();
        Node f = all.get(0);
        Node r = all.get(1);
        for (int i = 0; i < 3; i++) {
            f.space("ledger").write(new TaskEntry("before-" + i, i), HOUR);
        }
        assertThat(tickUntil(30, () -> count(r, "ledger") == 3)).isNotNegative();
        f.warrants().revoke(subject(r.id()));
        assertThat(tickUntil(30, () -> !f.warrants().index().peerReads(r.id().peerId(), "ledger", now())))
                .as("the revocation counts at the holder").isNotNegative();
        long revokedAt = now();
        for (int i = 0; i < 3; i++) {
            f.space("ledger").write(new TaskEntry("after-" + i, i), HOUR);
        }
        tickUntil(40, () -> false);
        assertThat(count(r, "ledger")).as("T15: what it read stays; nothing written after the revocation arrives")
                .isEqualTo(3);
        assertThatThrownBy(() -> r.space("ledger").readAll(Template.of(TaskEntry.class), 100))
                .as("D29h: its agent, without read now, reads none of it").isInstanceOf(SpaceAdmissionException.class);
        assertThat(f.space("ledger").servingTo(r.id().peerId())).isEqualTo(ReconcilableState.Serving.NONE);
        assertThat(now() - revokedAt).isPositive();
    }

    @Test
    void aGrantThatArrivesStartsTheFlowWithinOneRound() throws Exception {
        List<Node> all = fleet();
        Node f = all.get(0);
        Node n = all.get(2);
        for (int i = 0; i < 4; i++) {
            f.space("ledger").write(new TaskEntry("held-" + i, i), HOUR);
        }
        tickUntil(10, () -> false);
        assertThat(count(n, "ledger")).isZero();
        f.warrants().grant(subject(n.id()), List.of("reporter"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(30, () -> n.warrants().index().peerReads(n.id().peerId(), "ledger", now())
                && f.warrants().index().peerReads(n.id().peerId(), "ledger", now()))).isNotNegative();
        long countedAt = now();
        int rounds = tickUntil(10, () -> count(n, "ledger") == 4);
        assertThat(rounds).as("the grant starts the flow within one anti-entropy round").isBetween(0, 1);
        Measure.record("core.warrants.read-grant-flow", Unit.MS, Direction.LOWER, now() - countedAt,
                Rec.with().params(Params.of("harness", "sim")).kind(Kind.PERF));
    }

    @Test
    void aDropBoxWritersEntriesLandAtReadersAndItGetsNothingBack() throws Exception {
        List<Node> all = fleet();
        Node f = all.get(0);
        Node r = all.get(1);
        Node w = all.get(3);
        f.space("ledger").write(new TaskEntry("secret", 1), HOUR);
        assertThat(tickUntil(30, () -> count(r, "ledger") == 1)).isNotNegative();
        AtomicLong secretsIntoW = new AtomicLong();
        byte[] secret = "secret".getBytes(StandardCharsets.UTF_8);
        for (Node sender : List.of(f, r)) {
            network.tap(sender.name(), w.name(), frame -> {
                if (contains(frame, secret)) {
                    secretsIntoW.incrementAndGet();
                }
            });
        }
        assertThat(w.space("ledger").dropBox()).isTrue();
        assertThat(f.space("ledger").servingTo(w.id().peerId())).isEqualTo(ReconcilableState.Serving.COLLECT);
        assertThat(w.space("ledger").servingTo(f.id().peerId())).isEqualTo(ReconcilableState.Serving.DELIVER);

        // the first order rides the eager push; the second's push is lost, so only the readers' pulls bring it
        w.space("ledger").write(new WarrantedSpaceTest.Order("o-1"), HOUR);
        AutoCloseable lost = network.filter(w.name(), null, frame -> LinkFilter.Verdict.drop());
        w.space("ledger").write(new WarrantedSpaceTest.Order("o-2"), HOUR);
        lost.close();
        int rounds = tickUntil(60, () -> List.of(f, r).stream().allMatch(x ->
                x.space("ledger").readAll(Template.of(WarrantedSpaceTest.Order.class), 10).size() == 2));
        assertThat(rounds).as("both orders land at both readers").isNotNegative();
        assertThat(w.space("ledger").dropBoxAnswers()).as("the lost order came by a reader's pull").isPositive();
        tickUntil(30, () -> false);
        assertThat(count(w, "ledger")).as("PREVENTED: the drop box holds its own two orders and no reader's entry")
                .isEqualTo(2);
        assertThat(secretsIntoW.get()).as("no frame into the drop box carries another's entry").isZero();

        // acknowledged, the drop box offers nothing more: a quiet minute moves no delta either way
        long answers = w.space("ledger").dropBoxAnswers();
        tickUntil(60, () -> false);
        assertThat(w.space("ledger").dropBoxAnswers()).as("nobody re-offers the stream every round").isEqualTo(answers);
    }

    @Test
    void aPeerWithoutReadOrWriteCannotAttachAClosedSpaceAndAWriterAttachesADropBox() throws Exception {
        List<Node> all = fleet();
        Node n = all.get(2);
        Node f = all.get(0);
        assertThatThrownBy(() -> ReplicatedSpace.builder(n.runtime(), "vault", n.id(), "app").clock(clock)
                .admission(n.warrants().admission("vault")).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("cannot attach the closed space 'vault'")
                .hasMessageContaining("AZ-E-04");
        assertThat(n.warrants().index().refusals().count("vault", "read", "no-read")).isPositive();
        f.warrants().grant(subject(n.id()), List.of("vault-writer"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(30, () -> n.warrants().index().peerWrites(n.id().peerId(), "vault", now()))).isNotNegative();
        ReplicatedSpace vault = ReplicatedSpace.builder(n.runtime(), "vault", n.id(), "app").clock(clock)
                .settleWindow(Duration.ZERO).admission(n.warrants().admission("vault")).build();
        assertThat(vault.dropBox()).as("a writer without read attaches a drop box").isTrue();
        // guarded and open spaces attach for everyone, as before
        assertThat(n.warrants().admission("jobs").refusesAttach(n.id().peerId(), now())).isEmpty();
        assertThat(n.warrants().admission("lobby").refusesAttach(n.id().peerId(), now())).isEmpty();
    }

    @Test
    void aBlockAClosedSpaceReferencesIsServedOnlyToItsReaders() throws Exception {
        List<Node> all = fleet();
        Node f = all.get(0);
        Node r = all.get(1);
        Node n = all.get(2);
        String big = "x".repeat(EntryRecordLimit.BYTES + 1024);
        EntryId id = f.space("ledger").write(new TaskEntry(big, 1), HOUR).entryId();
        assertThat(tickUntil(30, () -> count(r, "ledger") == 1)).as("the reader fetches the block").isNotNegative();
        String cid = f.space("ledger").signedState(id).orElseThrow().record().payloadRef();
        assertThat(cid).isNotNull();
        assertThat(n.blocks().fetch(cid, List.of(f.id().peerId(), r.id().peerId()), 1)).as("PREVENTED").isEmpty();
        assertThat(f.runtime().gossip().withheld().get("payload")).as("the want is withheld and counted").isPositive();
        assertThat(f.runtime().gossip().servesPayload(r.id().peerId(), cid)).isTrue();
    }

    /** The inline bound of a record's payload. */
    private static final class EntryRecordLimit {
        static final int BYTES = ai.badmonkey.agentspaces.api.entry.EntryRecord.INLINE_PAYLOAD_LIMIT;
    }

    @Test
    void aTakeOnlyPeerIsServedAndTakesWhileAWriteOnlyPeerStaysADropBox() throws Exception {
        List<Node> all = fleet();
        Node f = all.get(0);
        Node n = all.get(2);
        Node w = all.get(3);
        f.warrants().grant(subject(n.id()), List.of("taker"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(30, () -> f.warrants().index().peerReads(n.id().peerId(), "ledger", now())
                && n.warrants().index().peerReads(n.id().peerId(), "ledger", now()))).isNotNegative();
        for (int i = 0; i < 3; i++) {
            f.space("ledger").write(new TaskEntry("job-" + i, i), HOUR);
        }
        assertThat(tickUntil(30, () -> count(n, "ledger") == 3)).as("D29g: take implies serving").isNotNegative();
        assertThat(f.space("ledger").servingTo(n.id().peerId())).isEqualTo(ReconcilableState.Serving.FULL);
        assertThat(n.space("ledger").readAll(Template.of(TaskEntry.class), 10))
                .as("D29g per agent: the taker sees what it may take").hasSize(3);
        assertThat(n.space("ledger").take(Template.of(TaskEntry.class), HOUR, Duration.ZERO)).as("and takes it")
                .isPresent();
        assertThat(w.space("ledger").dropBox()).as("a write-only peer is still a drop box").isTrue();
        assertThat(f.space("ledger").servingTo(w.id().peerId())).isEqualTo(ReconcilableState.Serving.COLLECT);
    }

    @Test
    void onOnePeerAnAgentWithReadReadsAndOneWithoutIsRefusedAndHearsNothing() throws Exception {
        List<Node> all = fleet();
        Node f = all.get(0);
        Node n = all.get(2);
        var readerAgent = n.id().subordinate("analyst", clock.instant(), Duration.ofDays(30));
        var otherAgent = n.id().subordinate("helper", clock.instant(), Duration.ofDays(30));
        f.warrants().grant(WarrantRules.agentSubject(readerAgent.id()), List.of("reporter"),
                WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(30, () -> n.warrants().index().peerReads(n.id().peerId(), "ledger", now())
                && f.warrants().index().peerReads(n.id().peerId(), "ledger", now())))
                .as("D29a: an agent's read makes its peer a reader").isNotNegative();
        var a = n.space("ledger").as(readerAgent);
        var b = n.space("ledger").as(otherAgent);
        List<Object> heardByA = new ArrayList<>();
        List<Object> heardByB = new ArrayList<>();
        a.notify(Template.of(TaskEntry.class), event -> heardByA.add(event), HOUR);
        b.notify(Template.of(TaskEntry.class), event -> heardByB.add(event), HOUR);
        f.space("ledger").write(new TaskEntry("for-the-analyst", 1), HOUR);
        assertThat(tickUntil(30, () -> count(n, "ledger") == 1)).isNotNegative();
        assertThat(a.readAll(Template.of(TaskEntry.class), 10)).extracting(TaskEntry::topic)
                .containsExactly("for-the-analyst");
        long refusedBefore = n.warrants().index().refusals().count("ledger", "read", "no-grant");
        assertThatThrownBy(() -> b.readAll(Template.of(TaskEntry.class), 10)).isInstanceOf(SpaceAdmissionException.class)
                .hasMessageContaining("is not admitted to read on space 'ledger'")
                .hasMessageContaining("read ledger any needs");
        assertThatThrownBy(() -> b.read(Template.of(TaskEntry.class))).isInstanceOf(SpaceAdmissionException.class);
        assertThat(n.warrants().index().refusals().count("ledger", "read", "no-grant"))
                .as("each refusal is counted, as a write's is").isEqualTo(refusedBefore + 2);
        assertThat(heardByA).as("notifications reach the reader").hasSize(1);
        assertThat(heardByB).as("and only the reader").isEmpty();
        // guarded and open spaces read as before for every agent
        f.space("jobs").write(new TaskEntry("job", 1), HOUR);
        assertThat(tickUntil(30, () -> n.space("jobs").as(otherAgent).read(Template.of(TaskEntry.class)).isPresent()))
                .isNotNegative();
    }

    @Test
    void aDropBoxLearnsOnlyThatItsEntryArrivedNotWhatBecameOfIt() throws Exception {
        List<Node> all = fleet();
        Node f = all.get(0);
        Node w = all.get(3);
        w.space("ledger").write(new WarrantedSpaceTest.Order("o-1"), HOUR);
        assertThat(tickUntil(30, () -> f.space("ledger").readAll(Template.of(WarrantedSpaceTest.Order.class), 10)
                .size() == 1)).isNotNegative();
        tickUntil(20, () -> false); // acknowledged
        byte[] before = f.space("ledger").acknowledgementsFor(w.id().peerId());
        long answers = w.space("ledger").dropBoxAnswers();
        var taken = f.space("ledger").take(Template.of(WarrantedSpaceTest.Order.class), HOUR, Duration.ZERO);
        assertThat(taken).isPresent();
        f.space("ledger").complete(taken.get());
        tickUntil(40, () -> false);
        assertThat(f.space("ledger").readAll(Template.of(WarrantedSpaceTest.Order.class), 10))
                .as("the reader completed it").isEmpty();
        assertThat(f.space("ledger").acknowledgementsFor(w.id().peerId()))
                .as("D29i: the acknowledgement names the state the writer wrote, before and after the take")
                .isEqualTo(before);
        assertThat(new String(before, StandardCharsets.UTF_8)).startsWith("e:");
        assertThat(w.space("ledger").dropBoxAnswers()).as("the writer sends nothing again: quiet").isEqualTo(answers);
        assertThat(count(w, "ledger")).as("the writer's own copy is untouched").isEqualTo(1);
        assertThat(w.space("ledger").readAll(Template.of(WarrantedSpaceTest.Order.class), 10))
                .as("D44: the writer reads its own entry as it wrote it, though the reader took and completed it")
                .containsExactly(new WarrantedSpaceTest.Order("o-1"));
    }

    @Test
    void aWriteOnlyAgentReadsBackExactlyItsOwnEntries() throws Exception {
        List<Node> all = fleet();
        Node f = all.get(0);
        Node n = all.get(2);
        var readerAgent = n.id().subordinate("analyst", clock.instant(), Duration.ofDays(30));
        var writerAgent = n.id().subordinate("clerk", clock.instant(), Duration.ofDays(30));
        f.warrants().grant(WarrantRules.agentSubject(readerAgent.id()), List.of("reporter"),
                WarrantRules.DEFAULT_GRANT_LIFETIME);
        f.warrants().grant(WarrantRules.agentSubject(writerAgent.id()), List.of("orders"),
                WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(30, () -> n.warrants().index().peerReads(n.id().peerId(), "ledger", now())
                && f.warrants().index().peerReads(n.id().peerId(), "ledger", now())
                && n.warrants().index().grant(WarrantRules.agentSubject(writerAgent.id()), now()).isPresent()))
                .isNotNegative();
        var reader = n.space("ledger").as(readerAgent);
        var writer = n.space("ledger").as(writerAgent);
        var order = Template.of(WarrantedSpaceTest.Order.class);
        assertThatThrownBy(() -> writer.readAll(order, 10)).as("D29h: no read and nothing of its own: refused")
                .isInstanceOf(SpaceAdmissionException.class);
        List<Object> heardByWriter = new ArrayList<>();
        writer.notify(order, event -> heardByWriter.add(event), HOUR);
        f.space("ledger").write(new WarrantedSpaceTest.Order("the-founders"), HOUR);
        writer.write(new WarrantedSpaceTest.Order("the-clerks"), HOUR);
        assertThat(tickUntil(30, () -> count(n, "ledger") == 2 && count(f, "ledger") == 2)).isNotNegative();
        assertThat(reader.readAll(order, 10)).as("the reader reads both").hasSize(2);
        assertThat(writer.readAll(order, 10)).as("D44: the writer reads exactly its own entry")
                .containsExactly(new WarrantedSpaceTest.Order("the-clerks"));
        assertThat(writer.read(order.where("id", Matchers.eq("the-founders")))).as("and never another's").isEmpty();
        assertThat(heardByWriter).as("it hears its own entry only").hasSize(1);

        var taken = f.space("ledger").take(order.where("id", Matchers.eq("the-clerks")),
                HOUR, Duration.ZERO);
        assertThat(taken).isPresent();
        assertThat(tickUntil(30, () -> reader.readAll(order, 10).size() == 1)).as("the take reaches the peer")
                .isNotNegative();
        assertThat(writer.readAll(order, 10))
                .as("D44: the writer sees its entry as its replica holds it, taken here, and nothing of another's")
                .isEmpty();
    }

    /**
     * D29c, the gate for streams a node holds no replica of (authorization audit 2026-12-10, AZ6-16): a closed space's
     * stream ({@code space:vault}, which no node here built) and a ref's push stream of a closed space
     * ({@code pdt:ledger:<ref>}) are served, and relayed, only to that space's readers, as the node's bus asks the group's
     * warrants. Before the audit no test failed when this gate answered {@code FULL} for every peer.
     */
    @Test
    void aStreamThisNodeHoldsNoReplicaOfIsServedOnlyToItsReaders() throws Exception {
        List<Node> all = fleet();
        Node f = all.get(0);
        Node r = all.get(1);
        Node n = all.get(2);
        Node w = all.get(3);
        var bus = f.runtime().gossip();
        assertThat(bus.servingTo("pdt:ledger:order-7", r.id().peerId())).as("the ledger's reader").isEqualTo(ReconcilableState.Serving.FULL);
        assertThat(bus.servingTo("pdt:ledger:order-7", n.id().peerId())).as("a member without read").isEqualTo(ReconcilableState.Serving.NONE);
        assertThat(bus.servingTo("pdt:ledger:order-7", w.id().peerId())).as("a drop box writes, it does not read")
                .isEqualTo(ReconcilableState.Serving.NONE);
        assertThat(bus.servingTo("space:vault", r.id().peerId())).as("closed, and the reporter reads only the ledger")
                .isEqualTo(ReconcilableState.Serving.NONE);
        assertThat(bus.servingTo("space:vault", f.id().peerId())).as("the founder reads every space").isEqualTo(ReconcilableState.Serving.FULL);
        assertThat(bus.servingTo("pdt:jobs:job-1", n.id().peerId())).as("a guarded space's ref reaches every member")
                .isEqualTo(ReconcilableState.Serving.FULL);
        assertThat(bus.servingTo("membership", n.id().peerId())).as("a stream of no space").isEqualTo(ReconcilableState.Serving.FULL);
    }

    @Test
    void aLegacyGroupIsGatedNowhere() throws Exception {
        PeerNode a = PeerNode.builder(WarrantsFixtures.id("legacy-a")).clock(clock).randomSeed(9).build();
        a.listen(network.register("la"), "la");
        nodes.add(a);
        GroupAdvertisement legacyAd = new GroupAdvertisement("aspace://zLegacySecrecy", a.peerId(),
                GroupId.of("zLegacySecrecy"), Instant.EPOCH, Duration.ofDays(30), "legacy",
                GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
                GroupAdvertisement.GossipParameters.defaults());
        GroupRuntime runtime = a.joinGroup(legacyAd,
                new GroupMembership.Config(Duration.ofMinutes(5), Duration.ofMinutes(1), 2), List.of());
        ReplicatedSpace ledger = ReplicatedSpace.builder(runtime, "ledger", WarrantsFixtures.id("legacy-a"), "app")
                .clock(clock).build();
        assertThat(runtime.gossip().gated()).as("no gate and no gated stream: every path as before").isFalse();
        assertThat(ledger.servingTo(WarrantsFixtures.id("legacy-b").peerId())).isEqualTo(ReconcilableState.Serving.FULL);
        assertThat(ledger.dropBox()).isFalse();
    }
}
