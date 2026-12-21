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
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.crypto.Ed25519;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.measure.Direction;
import ai.badmonkey.agentspaces.measure.Kind;
import ai.badmonkey.agentspaces.measure.Measure;
import ai.badmonkey.agentspaces.measure.Params;
import ai.badmonkey.agentspaces.measure.Rec;
import ai.badmonkey.agentspaces.measure.Unit;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.JoinCredentials;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.warrants.GrantSource;
import ai.badmonkey.agentspaces.space.SpaceAdmissionException;
import ai.badmonkey.agentspaces.space.local.NamespaceSchemaRegistry;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.space.replicated.SpaceAdmission;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.TestClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BooleanSupplier;

import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.subject;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A warranted group on a {@link SimNetwork} (srad/authorization.md AZ-E-01, E-02, J-01, J-06, J-08, AZ-Q-REL-01,
 * AZ-Q-SEC-02): the founder writes the book and grants into {@code warrants}, every replica judges every delta
 * locally, a writer that bypasses its own check gets nothing merged, a grant carried only in a hint counts, a late
 * grant lets the dropped write merge on the next re-offer, a member without {@code wire.authz=1} is refused, and the
 * renewer keeps a 7-day grant live on the test clock.
 */
class WarrantedSpaceTest {

    private static final Lease HOUR = Lease.of(Duration.ofHours(1));
    private static final List<String> SPACES = List.of("jobs", "ledger", "chat");
    /** An application's own credential hint, which the group proves delegations from beside aspace:join (D25). */
    private static final String APP_CREDENTIAL = "app.credential";

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final PeerIdentity founderId = WarrantsFixtures.id("space-founder");
    private final GroupId groupId = GroupId.of("zWarrantedSpace");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zWarrantedSpace", founderId.peerId(),
            groupId, Instant.EPOCH, Duration.ofDays(30), "warranted", GroupAdvertisement.MembershipPolicy.OPEN,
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

    /**
     * A member. A bypassing member's replicas admit everything it writes (a spoiler that skips its local check); the
     * others judge by the warrants.
     */
    private Node node(String name, long seed, PeerIdentity id, boolean bypass, boolean advertise, List<RoleGrant> hint,
                      String... seeds) throws IOException {
        return credentialed(name, seed, id, bypass, advertise, hint, JoinCredentials.HINT_KEY, null, seeds);
    }

    /** A member that presents a join credential under {@code aspace:join} (a delegated one proves a delegation). */
    private Node credentialed(String name, long seed, PeerIdentity id, boolean bypass, boolean advertise,
                              List<RoleGrant> hint, String hintKey, String joinCredential, String... seeds) throws IOException {
        return build(name, seed, id, bypass, advertise, hint, hintKey, joinCredential, SPACES, false, seeds);
    }

    /**
     * A member with the named application spaces. With {@code lateBook} its {@code warrants} space is not built yet, so
     * no book reaches this replica until {@link #attachWarrants} (D27: a replica the book has not reached).
     */
    private Node build(String name, long seed, PeerIdentity id, boolean bypass, boolean advertise, List<RoleGrant> hint,
                       String hintKey, String joinCredential, List<String> spaceNames, boolean lateBook,
                       String... seeds) throws IOException {
        PeerNode node = PeerNode.builder(id).clock(clock).randomSeed(seed).build();
        node.listen(network.register(name), name);
        nodes.add(node);
        List<RoleGrant> sourced = List.of();
        if (advertise) {
            sourced = GroupWarrants.prepare(node, groupId, List.of(GrantSource.of(hint)));
        }
        if (joinCredential != null) {
            node.groupHint(groupId, hintKey, joinCredential);
        }
        List<PeerAdvertisement.Endpoint> endpoints = new ArrayList<>();
        for (String s : seeds) {
            endpoints.add(new PeerAdvertisement.Endpoint("mem", s, 0));
        }
        GroupRuntime runtime = node.joinGroup(groupAd,
                new GroupMembership.Config(Duration.ofMinutes(5), Duration.ofMinutes(1), 2), endpoints);
        GroupWarrants warrants = GroupWarrants.create(node, runtime, id, clock, sourced, List.of(APP_CREDENTIAL));
        if (joinCredential != null) {
            warrants.ownCredentials(List.of(joinCredential)); // judged for its own writes too
        }
        Map<String, ReplicatedSpace> spaces = new LinkedHashMap<>();
        Node built = new Node(name, id, node, runtime, warrants, spaces);
        if (!lateBook) {
            attachWarrants(built, bypass);
        }
        for (String space : spaceNames) {
            spaces.put(space, ReplicatedSpace.builder(runtime, space, id, "app").clock(clock).settleWindow(Duration.ZERO)
                    .admission(bypass ? SpaceAdmission.group() : warrants.admission(space)).build());
        }
        return built;
    }

    /** Builds and attaches a member's {@code warrants} space: from here on the book can reach this replica. */
    private void attachWarrants(Node n, boolean bypass) {
        ReplicatedSpace warrantsSpace = warrantsSpace(n, bypass);
        n.warrants().attach(warrantsSpace);
        n.spaces().put(WarrantRules.SPACE, warrantsSpace);
    }

    /**
     * Builds a member's {@code warrants} space as the starter does, its record types known from the start (D49). It
     * hears the gossip bus from here on, attached or not.
     */
    private ReplicatedSpace warrantsSpace(Node n, boolean bypass) {
        return ReplicatedSpace.builder(n.runtime(), WarrantRules.SPACE, n.id(), "app").clock(clock)
                .settleWindow(Duration.ZERO).schemaRegistry(GroupWarrants.schemaRegistry())
                .admission(bypass ? SpaceAdmission.group() : n.warrants().admission(WarrantRules.SPACE)).build();
    }

    private Node node(String name, long seed, PeerIdentity id, String... seeds) throws IOException {
        return node(name, seed, id, false, true, List.of(), seeds);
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

    /**
     * Whether a replica's own agent reads a match, false while its read is refused (D27: before the book every space is
     * closed, and D29h refuses a local read the agent may not make).
     */
    private static boolean holds(ReplicatedSpace space, Class<?> type) {
        try {
            return space.read(Template.of(type)).isPresent();
        } catch (SpaceAdmissionException refused) {
            return false;
        }
    }

    private static int strikes(PeerNode node, PeerId peer) throws Exception {
        Method strikes = PeerNode.class.getDeclaredMethod("strikes", PeerId.class);
        strikes.setAccessible(true);
        return (int) strikes.invoke(node, peer);
    }

    /** The founder's book: worker takes jobs, ledger closed, chat attests subject. */
    private RoleBook writeBook(Node founder) {
        return founder.warrants().writeBook("guarded", List.of(), WarrantsFixtures.roles(), WarrantsFixtures.spaces());
    }

    @Test
    void everyReplicaJudgesEveryDeltaAndALocalWriteNamesTheMissingPermission() throws Exception {
        Node f = node("f", 1, founderId);
        Node m = node("m", 2, WarrantsFixtures.id("space-member"), "f");
        Node w = node("w", 3, WarrantsFixtures.id("space-worker"), "f");
        Node x = node("x", 4, WarrantsFixtures.id("space-spoiler"), true, true, List.of(), "f");
        writeBook(f);
        f.warrants().grant(subject(w.id()), List.of("worker"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(60, () -> List.of(m, w).stream().allMatch(n ->
                n.warrants().book().isPresent() && n.warrants().index().grant(subject(w.id()), now()).isPresent())))
                .as("the book and the grant reach every member").isNotNegative();

        // AZ-E-01: a local write without the right fails at once and says what it needs
        assertThatThrownBy(() -> m.space("ledger").write(new TaskEntry("secret", 1), HOUR))
                .isInstanceOf(SpaceAdmissionException.class)
                .hasMessageContaining("write ledger/TaskEntry#v1 own needs role")
                .hasMessageContaining("posture closed");
        // a take finds only what this agent may take
        m.space("jobs").write(new TaskEntry("m's job", 1), HOUR);
        assertThat(tickUntil(30, () -> w.space("jobs").read(Template.of(TaskEntry.class)).isPresent())).isNotNegative();
        assertThat(f.warrants().permits(f.id().agent("app"), "take", "jobs", null, false)).isTrue();
        Node other = node("o", 5, WarrantsFixtures.id("space-other"), "f");
        assertThat(tickUntil(30, () -> holds(other.space("jobs"), TaskEntry.class))).isNotNegative();
        assertThat(other.space("jobs").take(Template.of(TaskEntry.class), HOUR, Duration.ZERO))
                .as("guarded: another member's job is no candidate").isEmpty();
        Optional<TakenEntry<TaskEntry>> taken = w.space("jobs").take(Template.of(TaskEntry.class), HOUR, Duration.ZERO);
        assertThat(taken).as("the worker holds take jobs any").isPresent();
        w.space("jobs").complete(taken.get());

        // AZ-Q-SEC-02: the spoiler bypasses its own check; 1,000 writes into the closed ledger and a forged person line
        for (int i = 0; i < 1000; i++) {
            x.space("ledger").write(new TaskEntry("spoiled-" + i, i), HOUR);
        }
        x.space("chat").write(new TaskEntry("forged", 1), HOUR, Map.of("subject", "person:ana"));
        tickUntil(40, () -> false);
        for (Node honest : List.of(f, m, w)) {
            assertThat(honest.space("ledger").knownEntries())
                    .as(honest.name() + " merged none of the spoiler's ledger writes").isZero();
            assertThat(honest.space("chat").readAll(Template.of(TaskEntry.class), 10))
                    .as(honest.name() + " merged no forged person line").isEmpty();
            assertThat(honest.warrants().index().refusals().countReason("stamp")).isPositive();
            assertThat(strikes(honest.node(), x.id().peerId())).as("late evidence never strikes").isZero();
        }
        assertThat(x.space("ledger").readAll(Template.of(TaskEntry.class), 2000)).as("it fools only itself").hasSize(1000);
        assertThat(w.space("jobs").readAll(Template.of(TaskEntry.class), 10)).as("the completion merged").isEmpty();
        assertThat(m.space("jobs").readAll(Template.of(TaskEntry.class), 10)).isEmpty();
        Measure.record("core.warrants.bypass-merged", Unit.COUNT, Direction.LOWER,
                f.space("ledger").readAll(Template.of(TaskEntry.class), 2000).size(),
                Rec.with().params(Params.of("harness", "sim", "writes", "1000")).kind(Kind.COUNT));
    }

    @Test
    void aGrantInTheHintCountsAndALateGrantLetsTheDroppedWriteMerge() throws Exception {
        PeerIdentity workerId = WarrantsFixtures.id("hint-worker");
        PeerIdentity lateId = WarrantsFixtures.id("late-writer");
        // the founder signs the worker's grant out of band: it travels only in the worker's hint
        RoleGrant hinted = signed(founderId, subject(workerId), List.of("orders"), 1, now());
        Node f = node("f", 1, founderId);
        writeBook(f);
        Node w = node("w", 2, workerId, false, true, List.of(hinted), "f");
        Node late = node("l", 3, lateId, true, true, List.of(), "f");
        assertThat(tickUntil(60, () -> f.warrants().roles(workerId.agent("app")).contains("orders")
                && w.warrants().book().isPresent())).as("the hint reaches the founder").isNotNegative();
        assertThat(f.warrants().index().grant(subject(workerId), now())).isPresent();
        assertThat(f.space(WarrantRules.SPACE).readAll(Template.of(RoleGrant.class), 10))
                .as("the grant is in no space").isEmpty();
        w.space("ledger").write(new Order("o-1"), HOUR);
        assertThat(tickUntil(30, () -> !f.space("ledger").readAll(Template.of(Order.class), 10).isEmpty()))
                .as("J-01: the founder judges the worker's write by the hinted grant").isNotNegative();

        // AZ-Q-REL-01: the late writer writes before its grant exists; every replica drops it; the grant arrives;
        // anti-entropy re-offers the write, which then merges
        late.space("ledger").write(new Order("late-1"), HOUR);
        tickUntil(10, () -> false);
        assertThat(f.space("ledger").readAll(Template.of(Order.class), 10)).extracting(Order::id).containsExactly("o-1");
        long granted = now();
        f.warrants().grant(subject(lateId), List.of("orders"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        int rounds = tickUntil(120, () -> f.space("ledger").readAll(Template.of(Order.class), 10).size() == 2);
        assertThat(rounds).as("the dropped write merges once its grant arrives").isNotNegative();
        // D29b: the worker writes the closed ledger and does not read it, so it is a drop box and gets nothing back
        assertThat(w.space("ledger").dropBox()).isTrue();
        assertThat(w.space("ledger").knownEntries()).as("it holds its own order alone").isEqualTo(1);
        assertThat(w.space("ledger").readAll(Template.of(Order.class), 10)).extracting(Order::id)
                .as("D44: without read its agent reads its own order alone").containsExactly("o-1");
        Measure.record("core.warrants.late-grant-merge", Unit.MS, Direction.LOWER, now() - granted,
                Rec.with().params(Params.of("harness", "sim")).kind(Kind.PERF));
        assertThat(strikes(f.node(), lateId.peerId())).isZero();
    }

    @Test
    void aWarrantedGroupRefusesAMemberThatDoesNotAdvertiseTheCapability() throws Exception {
        Node f = node("f", 1, founderId);
        Node m = node("m", 2, WarrantsFixtures.id("cap-member"), "f");
        Node old = node("old", 3, WarrantsFixtures.id("cap-old"), false, false, List.of(), "f");
        tickUntil(20, () -> false);
        assertThat(f.runtime().membership().member(m.id().peerId())).isPresent();
        assertThat(f.runtime().membership().member(old.id().peerId())).as("AZ-J-08: no wire.authz=1, no membership")
                .isEmpty();
        assertThat(m.runtime().membership().member(old.id().peerId())).isEmpty();
        assertThat(f.node().requiredMemberHints(groupId)).containsEntry(WarrantRules.AUTHZ_HINT, "1");
    }

    @Test
    void theRenewerKeepsASevenDayGrantLiveAndItLapsesWhenRenewalStops() throws Exception {
        Node f = node("f", 1, founderId);
        writeBook(f);
        PeerIdentity w = WarrantsFixtures.id("renewed-worker");
        RoleGrant first = f.warrants().grant(subject(w), List.of("worker"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        tick();
        for (int day = 1; day <= 10; day++) {
            clock.advance(Duration.ofDays(1));
            f.warrants().renewDue(now());
            tick();
            assertThat(f.warrants().index().roles(w.agent("app"), now())).as("day " + day).contains("worker");
        }
        RoleGrant newest = f.warrants().index().grant(subject(w), now()).orElseThrow();
        assertThat(newest.version()).as("renewed daily").isEqualTo(first.version() + 10);
        assertThat(Duration.between(newest.notBefore(), newest.notAfter())).isEqualTo(WarrantRules.DEFAULT_GRANT_LIFETIME);
        // the renewer stops: 7 days later the grant grants nothing (AZ-J-06)
        f.warrants().close();
        clock.advance(WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(f.warrants().index().roles(w.agent("app"), now())).doesNotContain("worker");
        assertThat(f.warrants().index().judge(w.agent("app"), "take", "jobs", null, false, Map.of(), now()).reason())
                .isEqualTo("expired");
    }

    /**
     * Phase 1 follow-up to §10.8 deviation 5, a misbehaving peer: a deployment's replica proves a
     * {@code delegation:} subject with its delegated join credential; the delegation expires while the grant naming it
     * is still live; the replica bypasses its own check and keeps writing. Every honest replica drops each write made
     * after the expiry (PREVENTED, counted {@code expired}, no strike) and keeps the one made before it (freeze rule).
     */
    @Test
    void anExpiredDelegateThatKeepsWritingGetsNothingMerged() throws Exception {
        Node f = node("f", 1, founderId);
        writeBook(f);
        Node m = node("m", 2, WarrantsFixtures.id("expiry-member"), "f");
        java.security.KeyPair invite = Ed25519.generate();
        PeerIdentity delegateId = WarrantsFixtures.id("expired-delegate");
        Instant expiry = clock.instant().plus(Duration.ofMinutes(3));
        String delegation = JoinCredentials.delegate(founderId, groupId, Ed25519.rawPublicKey(invite.getPublic()),
                expiry, "three minutes");
        String credential = JoinCredentials.issueDelegated(delegation, invite.getPrivate(), delegateId.peerId());
        String subject = WarrantRules.delegationSubject(JoinCredentials.delegationHash(delegation));
        RoleGrant grant = f.warrants().grant(subject, List.of("orders"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        Node x = credentialed("x", 3, delegateId, true, true, List.of(), JoinCredentials.HINT_KEY, credential, "f");
        List<Node> honest = List.of(f, m);
        assertThat(tickUntil(60, () -> honest.stream().allMatch(n ->
                n.warrants().index().roles(delegateId.agent("app"), now()).contains("orders"))))
                .as("every honest replica sees the delegation proved and granted").isNotNegative();

        x.space("ledger").write(new Order("before-expiry"), HOUR);
        assertThat(tickUntil(30, () -> f.space("ledger").readAll(Template.of(Order.class), 10).size() == 1))
                .as("a write under the live delegation merges at the ledger's reader").isNotNegative();

        assertThat(tickUntil(400, () -> !clock.instant().isBefore(expiry))).isNotNegative();
        assertThat(grant.liveAt(clock.instant())).as("the grant itself is still live").isTrue();
        for (Node n : honest) {
            assertThat(n.warrants().index().roles(delegateId.agent("app"), now())).as(n.name()).doesNotContain("orders");
        }
        for (int i = 0; i < 50; i++) {
            x.space("ledger").write(new Order("after-expiry-" + i), HOUR);
        }
        tickUntil(40, () -> false);
        assertThat(f.space("ledger").readAll(Template.of(Order.class), 100)).extracting(Order::id)
                .as("f merged only the write made before the expiry").containsExactly("before-expiry");
        assertThat(m.space("ledger").knownEntries())
                .as("D29: m reads no closed ledger, so no holder served it any").isZero();
        for (Node n : honest) {
            assertThat(n.warrants().index().refusals().countReason("expired")).as(n.name()).isPositive();
            assertThat(strikes(n.node(), delegateId.peerId())).as("an expired delegation is no forgery").isZero();
        }
        assertThat(x.space("ledger").readAll(Template.of(Order.class), 100)).as("it fools only itself").hasSize(51);
    }

    /**
     * D25 (AZ-J-09 as written), on a SimNetwork fleet with a misbehaving peer: the founder's book trusts an application's
     * delegation signer key K2. A replica presenting a K2 delegation under the application's own hint proves its
     * deployment, and its writes merge. A spoiler presenting a delegation it signed with its own key, under a grant that
     * names it, bypasses its local check and writes: every honest replica drops every write (PREVENTED, no strike). A
     * newer book without K2 ends K2's delegations: the trusted replica's later writes are dropped too.
     */
    @Test
    void aDelegationCountsOnlyWhileTheBookTrustsItsSigner() throws Exception {
        Node f = node("f", 1, founderId);
        PeerIdentity k2 = WarrantsFixtures.id("app-delegation-signer");
        String k2Hex = java.util.HexFormat.of().formatHex(k2.rawPublicKey());
        f.warrants().writeBook("guarded", List.of(), WarrantsFixtures.roles(), WarrantsFixtures.spaces(), List.of(k2Hex));
        Node m = node("m", 2, WarrantsFixtures.id("trust-member"), "f");
        Instant until = clock.instant().plus(Duration.ofDays(30));

        PeerIdentity replicaId = WarrantsFixtures.id("trusted-replica");
        java.security.KeyPair invite = Ed25519.generate();
        String delegation = JoinCredentials.delegate(k2, groupId, Ed25519.rawPublicKey(invite.getPublic()), until, "dep-a");
        String credential = JoinCredentials.issueDelegated(delegation, invite.getPrivate(), replicaId.peerId());
        String subject = WarrantRules.delegationSubject(JoinCredentials.delegationHash(delegation));
        f.warrants().grant(subject, List.of("orders"), WarrantRules.DEFAULT_GRANT_LIFETIME);

        PeerIdentity spoilerId = WarrantsFixtures.id("untrusted-signer");
        java.security.KeyPair spoilerInvite = Ed25519.generate();
        String forged = JoinCredentials.delegate(spoilerId, groupId, Ed25519.rawPublicKey(spoilerInvite.getPublic()), until,
                "dep-a");
        String forgedCredential = JoinCredentials.issueDelegated(forged, spoilerInvite.getPrivate(), spoilerId.peerId());
        String forgedSubject = WarrantRules.delegationSubject(JoinCredentials.delegationHash(forged));
        f.warrants().grant(forgedSubject, List.of("orders"), WarrantRules.DEFAULT_GRANT_LIFETIME);

        Node t = credentialed("t", 3, replicaId, false, true, List.of(), APP_CREDENTIAL, credential, "f");
        Node x = credentialed("x", 4, spoilerId, true, true, List.of(), APP_CREDENTIAL, forgedCredential, "f");
        List<Node> honest = List.of(f, m);
        assertThat(tickUntil(60, () -> honest.stream().allMatch(n ->
                n.warrants().index().roles(replicaId.agent("app"), now()).contains("orders")
                        && n.warrants().index().delegationsOf(spoilerId.peerId(), now()).isEmpty()
                        && n.warrants().index().grant(forgedSubject, now()).isPresent())))
                .as("the trusted delegation is proved, the untrusted one is not").isNotNegative();

        t.space("ledger").write(new Order("trusted-1"), HOUR);
        for (int i = 0; i < 20; i++) {
            x.space("ledger").write(new Order("untrusted-" + i), HOUR);
        }
        assertThat(tickUntil(40, () -> f.space("ledger").readAll(Template.of(Order.class), 100).size() == 1))
                .isNotNegative();
        tickUntil(20, () -> false);
        assertThat(f.space("ledger").readAll(Template.of(Order.class), 100)).extracting(Order::id)
                .as("f: the untrusted signer's delegation proves nothing").containsExactly("trusted-1");
        assertThat(m.space("ledger").knownEntries())
                .as("D29: m reads no closed ledger, so no holder served it any").isZero();
        for (Node n : honest) {
            assertThat(n.warrants().index().refusals().countReason("standing")).as(n.name()).isPositive();
            assertThat(strikes(n.node(), spoilerId.peerId())).as("an untrusted delegation is no forgery").isZero();
        }

        // the founder stops trusting K2: its delegations end at once on every replica
        f.warrants().writeBook("guarded", List.of(), WarrantsFixtures.roles(), WarrantsFixtures.spaces());
        assertThat(tickUntil(40, () -> honest.stream().allMatch(n ->
                n.warrants().book().map(b -> b.delegationKeys() == null).orElse(false)
                        && !n.warrants().index().roles(replicaId.agent("app"), now()).contains("orders"))))
                .as("the book without K2 reaches every replica").isNotNegative();
        assertThat(tickUntil(20, () -> !t.warrants().index().roles(replicaId.agent("app"), now()).contains("orders")))
                .isNotNegative();
        assertThatThrownBy(() -> t.space("ledger").write(new Order("trusted-2"), HOUR))
                .isInstanceOf(SpaceAdmissionException.class);
        assertThat(f.space("ledger").readAll(Template.of(Order.class), 100)).extracting(Order::id).containsExactly("trusted-1");
    }

    /** The book of the D27 cases: the standard book, plus {@code commands} closed and role {@code console} on it. */
    private RoleBook writeConsoleBook(Node founder) {
        Map<String, RoleBook.CustomRole> roles = new LinkedHashMap<>(WarrantsFixtures.roles());
        roles.put("console", new RoleBook.CustomRole("Reads, writes and takes commands", List.of(
                ai.badmonkey.agentspaces.api.warrants.Permission.parse("read commands"),
                ai.badmonkey.agentspaces.api.warrants.Permission.parse("write commands own"),
                ai.badmonkey.agentspaces.api.warrants.Permission.parse("take commands any"))));
        roles.put("auditor", new RoleBook.CustomRole("Reads commands", List.of(
                ai.badmonkey.agentspaces.api.warrants.Permission.parse("read commands"))));
        Map<String, RoleBook.SpaceRule> spaces = new LinkedHashMap<>(WarrantsFixtures.spaces());
        spaces.put("commands", new RoleBook.SpaceRule("closed", null));
        return founder.warrants().writeBook("guarded", List.of(), roles, spaces);
    }

    /**
     * D27, closed until the book arrives (srad/authorization.md §6.8; phase 3 deviation 1), with a misbehaving peer. The
     * book reaches every replica but {@code r}. In that window the spoiler, which holds no {@code console} role, writes
     * 10 forged commands into the closed {@code commands} space, bypassing its own check; the console writes an honest
     * command and a plain member writes its own job. {@code r} refuses all of them ({@code no-book}, no strike). Once
     * the book reaches {@code r}, the honest command and the job land there (REPAIRED), and no honest replica holds a
     * forged command (PREVENTED). Before D27, {@code r} judged by {@code guarded} and kept the forged commands.
     */
    @Test
    void aCommandForgedBeforeTheBookReachesAReplicaNeverLandsAndTheHonestOnesLandAfterIt() throws Exception {
        List<String> spaces = List.of("commands", "jobs");
        PeerIdentity consoleId = WarrantsFixtures.id("d27-console");
        PeerIdentity spoilerId = WarrantsFixtures.id("d27-spoiler");
        Node f = build("f", 1, founderId, false, true, List.of(), JoinCredentials.HINT_KEY, null, spaces, false);
        Node c = build("c", 2, consoleId, false, true, List.of(), JoinCredentials.HINT_KEY, null, spaces, false, "f");
        Node m = build("m", 3, WarrantsFixtures.id("d27-member"), false, true, List.of(), JoinCredentials.HINT_KEY, null,
                spaces, false, "f");
        Node x = build("x", 4, spoilerId, true, true, List.of(), JoinCredentials.HINT_KEY, null, spaces, false, "f");
        writeConsoleBook(f);
        f.warrants().grant(subject(consoleId), List.of("console"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        // D29: r reads commands, so the holders serve it the space; m does not, so it is served none of it
        PeerIdentity replicaId = WarrantsFixtures.id("d27-replica");
        f.warrants().grant(subject(replicaId), List.of("auditor"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(60, () -> List.of(c, m).stream().allMatch(n -> n.warrants().book().isPresent()
                && n.warrants().index().grant(subject(replicaId), now()).isPresent())
                && c.warrants().roles(consoleId.agent("app")).contains("console")))
                .as("the book and the console's grant reach every replica but r").isNotNegative();
        Node r = build("r", 5, replicaId, false, true, List.of(), JoinCredentials.HINT_KEY, null,
                spaces, true, "f");
        assertThat(tickUntil(60, () -> r.runtime().membership().member(c.id().peerId()).isPresent()
                && r.runtime().membership().member(x.id().peerId()).isPresent())).isNotNegative();

        for (int i = 0; i < 10; i++) {
            x.space("commands").write(new Command("forged-" + i), HOUR);
        }
        c.space("commands").write(new Command("honest-1"), HOUR);
        m.space("jobs").write(new TaskEntry("m's job", 1), HOUR);
        Refusals rr = r.warrants().index().refusals();
        assertThat(tickUntil(60, () -> rr.count("commands", "write", "no-book") >= 11
                && rr.count("jobs", "write", "no-book") >= 1))
                .as("the forged and honest writes reach r ahead of the book, and r refuses them").isNotNegative();
        assertThat(r.warrants().book()).isEmpty();
        assertThat(r.space("commands").knownEntries()).as("r holds nothing before the book").isZero();
        assertThat(r.space("jobs").knownEntries()).isZero();
        assertThatThrownBy(() -> r.space("jobs").readAll(Template.of(TaskEntry.class), 10))
                .as("D27 and D29h: before the book every space is closed, so a local read is refused")
                .isInstanceOf(SpaceAdmissionException.class).hasMessageContaining("D27");
        assertThatThrownBy(() -> r.space("jobs").write(new TaskEntry("r's own", 1), HOUR))
                .as("r's own member writes nothing before the book").isInstanceOf(SpaceAdmissionException.class)
                .hasMessageContaining("D27");

        // the book reaches r
        long attached = now();
        attachWarrants(r, false);
        assertThat(tickUntil(60, () -> r.warrants().book().isPresent())).isNotNegative();
        long bookAt = now();
        assertThat(tickUntil(60, () -> r.space("commands").readAll(Template.of(Command.class), 100).size() == 1
                && r.space("jobs").readAll(Template.of(TaskEntry.class), 10).size() == 1))
                .as("REPAIRED: the honest command and the member's job land at r after the book").isNotNegative();
        long landedAt = now();
        tickUntil(30, () -> false);
        for (Node honest : List.of(f, c, r)) {
            assertThat(honest.space("commands").readAll(Template.of(Command.class), 100)).extracting(Command::id)
                    .as("PREVENTED: " + honest.name() + " holds no forged command").containsExactly("honest-1");
            assertThat(strikes(honest.node(), spoilerId.peerId())).as("refused, never struck").isZero();
        }
        assertThat(m.space("commands").knownEntries())
                .as("D29: m reads no closed commands, so no holder served it any").isZero();
        // D29: under the book r and the spoiler (no read on commands) leave commands out of every round, so the forged
        // commands are never offered to r again; the spoiler's openings that still carry commands are withheld
        assertThat(tickUntil(60, () -> r.runtime().gossip().withheldByStream().getOrDefault("space:commands", 0L) > 0))
                .as("r withholds commands from the spoiler").isNotNegative();
        assertThat(x.space("commands").readAll(Template.of(Command.class), 100))
                .as("it fools only itself, and D29 serves it no honest command").hasSize(10);
        System.out.printf("D27: book at r %d ms after it could reach r; honest writes landed %d ms after the book%n",
                bookAt - attached, landedAt - bookAt);
        Measure.record("core.warrants.d27-repair", Unit.MS, Direction.LOWER, landedAt - bookAt,
                Rec.with().params(Params.of("harness", "sim")).kind(Kind.PERF));
    }

    /**
     * D27 on an ordinary join: a new replica accepts no member's entry until its book counts, and then accepts the
     * member's earlier write. Five replicas join one after another; each records the delay from its join to holding
     * the member's entry ({@code core.warrants.first-book-delay}).
     */
    @Test
    void aNewReplicaAcceptsMembersWritesOnlyOnceItsBookArrives() throws Exception {
        Node f = node("f", 1, founderId);
        writeBook(f);
        Node m = node("m", 2, WarrantsFixtures.id("join-member"), "f");
        assertThat(tickUntil(60, () -> m.warrants().book().isPresent())).isNotNegative();
        m.space("jobs").write(new TaskEntry("m's job", 1), HOUR);
        assertThat(tickUntil(30, () -> f.space("jobs").read(Template.of(TaskEntry.class)).isPresent())).isNotNegative();
        List<Long> delays = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            long joined = now();
            Node r = node("r" + i, 10 + i, WarrantsFixtures.id("join-replica-" + i), "f");
            boolean[] early = {false};
            int ticks = tickUntil(60, () -> {
                boolean held = r.space("jobs").knownEntries() > 0; // held, readable or not (D27 refuses reads before the book)
                early[0] |= held && r.warrants().book().isEmpty();
                return held;
            });
            assertThat(ticks).as(r.name() + " accepts the member's entry once its book arrives").isNotNegative();
            assertThat(early[0]).as(r.name() + " held a member's entry before its book").isFalse();
            long ms = now() - joined;
            delays.add(ms);
            Measure.record("core.warrants.first-book-delay", Unit.MS, Direction.LOWER, ms,
                    Rec.with().params(Params.of("harness", "sim")).kind(Kind.PERF));
        }
        System.out.println("D27: join to first member write accepted, ms: " + delays);
    }

    /**
     * D49 (srad/authorization.md §6.8, 2026-12-11): the {@code warrants} space joins the gossip bus as it is built,
     * before {@link GroupWarrants#attach} first reads it. Built with its record types known, a book that reaches it in
     * that window decodes and counts at once: no {@code forged} refusal, no strike against the founder. Before D49 the
     * space's registry was empty until attach, so the book decoded to nothing and was judged a forgery.
     */
    @Test
    void aBookDeliveredBeforeAttachReadsItCountsWithNoForgeryAndNoStrike() throws Exception {
        Node f = node("f", 1, founderId);
        writeBook(f);
        Node m = build("m", 2, WarrantsFixtures.id("d49-member"), false, true, List.of(), JoinCredentials.HINT_KEY,
                null, List.of(), true, "f");
        ReplicatedSpace unattached = warrantsSpace(m, false);
        assertThat(tickUntil(60, () -> unattached.knownEntries() > 0))
                .as("the founder's book reaches the space before attach").isNotNegative();
        assertThat(m.warrants().book()).as("the book counted on arrival, before attach").isPresent();
        assertThat(m.warrants().index().refusals().countReason("forged")).as("no forged refusal").isZero();
        assertThat(strikes(m.node(), founderId.peerId())).as("the founding peer is not struck").isZero();

        m.warrants().attach(unattached);
        m.spaces().put(WarrantRules.SPACE, unattached);
        assertThat(m.warrants().book().map(RoleBook::version)).contains(1L);
        assertThat(m.warrants().index().refusals().countReason("forged")).isZero();
        assertThat(strikes(m.node(), founderId.peerId())).isZero();
    }

    /**
     * D50 (srad/authorization.md §6.8, 2026-12-11): after a partition a replica can hear a take before the entry it
     * takes, since an anti-entropy batch merges its claims before its states. Such a take is not judged while the
     * replica does not hold the entry: it waits, acknowledged, and is judged by the entry's real writer once the record
     * arrives. Replica {@code r} hears only the owner after the heal, so the owner's take of its own entry, heard
     * before the entry, lands with it. Replica {@code s} hears only a stranger (a spoiler that bypasses its own check)
     * that took the same entry, so the stranger's take, heard before the entry too, is still refused there, counted and
     * not struck. Before D50 a replica judged such a take as a take of another's entry, refused the owner's in the
     * guarded space, and acknowledged it, so it did not land until the warrants next moved.
     */
    @Test
    void anOwnersTakeHeardBeforeItsEntryLandsOnceTheEntryArrivesAndAStrangersTakeIsStillRefused() throws Exception {
        Node f = node("f", 1, founderId);
        Node o = node("o", 2, WarrantsFixtures.id("d50-owner"), "f");
        Node x = node("x", 3, WarrantsFixtures.id("d50-stranger"), true, true, List.of(), "f");
        Node r = node("r", 4, WarrantsFixtures.id("d50-replica"), "f");
        Node s = node("s", 5, WarrantsFixtures.id("d50-second-replica"), "f");
        writeBook(f);
        assertThat(tickUntil(60, () -> List.of(o, r, s).stream().allMatch(n -> n.warrants().book().isPresent())))
                .as("the book reaches every honest member").isNotNegative();
        tickUntil(3, () -> false); // each replica has handled the book's arrival (its participant ran since)

        // r and s are cut off before the entry exists, and hear no rumor of it after: each learns the entry and a take
        // of it together, from one anti-entropy batch
        AutoCloseable noRumors = network.filter(null, null, frame -> List.of("r", "s").contains(frame.to())
                && frame.header().map(h -> h.carriesKind("RUMOR") && h.carriesStream("space:jobs")).orElse(false)
                ? ai.badmonkey.agentspaces.test.LinkFilter.Verdict.drop()
                : ai.badmonkey.agentspaces.test.LinkFilter.Verdict.pass());
        List<String> cuts = new ArrayList<>(List.of("r|f", "r|o", "r|x", "r|s", "s|f", "s|o", "s|x"));
        cut(cuts);
        o.space("jobs").write(new TaskEntry("o's job", 1), HOUR);
        assertThat(tickUntil(30, () -> holds(x.space("jobs"), TaskEntry.class)
                && holds(f.space("jobs"), TaskEntry.class))).isNotNegative();
        // the owner and the stranger each take it while cut off from each other
        cuts.addAll(List.of("o|x", "x|f"));
        cut(cuts);
        Optional<TakenEntry<TaskEntry>> strangers = x.space("jobs").take(Template.of(TaskEntry.class), HOUR, Duration.ZERO);
        Optional<TakenEntry<TaskEntry>> owners = o.space("jobs").take(Template.of(TaskEntry.class), HOUR, Duration.ZERO);
        assertThat(strangers).as("the spoiler fools itself").isPresent();
        assertThat(owners).as("guarded: the owner takes its own entry").isPresent();
        ai.badmonkey.agentspaces.api.entry.EntryId entry = owners.get().entryId();
        ai.badmonkey.agentspaces.common.id.AgentId owner = o.id().agent("app");
        ai.badmonkey.agentspaces.common.id.AgentId stranger = x.id().agent("app");
        assertThat(x.space("jobs").currentClaim(entry).map(c -> c.holder())).contains(stranger);

        // r now hears only the owner, and s only the stranger
        cuts.removeAll(List.of("r|o", "s|x"));
        cut(cuts);
        assertThat(tickUntil(60, () -> r.space("jobs").knownEntries() > 0 && s.space("jobs").knownEntries() > 0))
                .isNotNegative();
        assertThat(r.space("jobs").currentClaim(entry).map(c -> c.holder()))
                .as("the owner's take lands at r with the entry, not on some later move of the warrants").contains(owner);
        assertThat(s.space("jobs").currentClaim(entry)).as("the stranger's take is refused at s").isEmpty();
        for (Node judge : List.of(r, s)) {
            assertThat(judge.space("jobs").claimsJudgedLate()).as(judge.name() + ": a take waited for its entry")
                    .isPositive();
            assertThat(judge.space("jobs").claimsPending()).as(judge.name() + ": nothing still waits").isZero();
        }
        assertThat(takesRefused(r)).as("r refused nothing: it heard no stranger").isZero();
        assertThat(takesRefused(s)).as("s refused and counted the stranger's take").isPositive();

        // healed, every honest replica holds the owner's take, and nobody is struck
        noRumors.close();
        network.heal();
        assertThat(tickUntil(60, () -> List.of(f, o, r, s).stream().allMatch(n ->
                n.space("jobs").currentClaim(entry).map(c -> c.holder().equals(owner)).orElse(false))))
                .as("the owner's take everywhere").isNotNegative();
        for (Node honest : List.of(f, o, r, s)) {
            assertThat(strikes(honest.node(), x.id().peerId())).as(honest.name() + ": refused, never struck").isZero();
            assertThat(strikes(honest.node(), o.id().peerId())).isZero();
        }
    }

    /**
     * A take judges only the entries its template matches (task 305ec769, found by the mock FIT of 2026-12-12: a
     * warranted app feed taking one shared file logged "warrants refused take ... take shared/SharedFile any needs role
     * officer" for every other member's file in the space, which it never asked for). In the guarded {@code jobs} space
     * a member takes its own job by a template that names it, beside another member's job it may not take: the take
     * lands and the replica records no refusal. A template that also matches the other member's job is still refused
     * that one and counts it.
     */
    @Test
    void aTakeJudgesOnlyTheEntriesItsTemplateMatches() throws Exception {
        Node f = node("f", 1, founderId);
        Node o = node("o", 2, WarrantsFixtures.id("match-owner"), "f");
        Node m = node("m", 3, WarrantsFixtures.id("match-other"), "f");
        writeBook(f);
        assertThat(tickUntil(60, () -> List.of(o, m).stream().allMatch(n -> n.warrants().book().isPresent()))).isNotNegative();
        m.space("jobs").write(new TaskEntry("m's job", 1), HOUR);
        o.space("jobs").write(new TaskEntry("o's job", 2), HOUR);
        assertThat(tickUntil(30, () -> o.space("jobs").readAll(Template.of(TaskEntry.class), 10).size() == 2)).isNotNegative();

        Optional<TakenEntry<TaskEntry>> own = o.space("jobs").take(
                Template.of(TaskEntry.class).where("topic", ai.badmonkey.agentspaces.api.space.Matchers.eq("o's job")), HOUR, Duration.ZERO);
        assertThat(own).as("guarded: the member takes its own job").isPresent();
        assertThat(takesRefused(o)).as("the other member's job, which the template does not match, is not judged").isZero();
        o.space("jobs").complete(own.get());

        assertThat(o.space("jobs").take(Template.of(TaskEntry.class), HOUR, Duration.ZERO))
                .as("a template that matches only the other member's job now").isEmpty();
        assertThat(takesRefused(o)).as("a matching entry it may not take is refused and counted").isPositive();
    }

    /**
     * srad/authorization.md D65 (the full mock FIT of 2026-12-14): ending a grant keeps what the party did while it held
     * the role, revoking does not. A door writes a stamped person line, then the founder ends its grant; a second door
     * writes one and is revoked. A replica that joins only afterwards, and so judges both lines late, merges the line
     * written before the end and refuses the revoked door's. The ended door's own replica refuses its write after the end,
     * and the late replica's judge, asked for an act stamped before and after the end, answers by the stamp.
     */
    @Test
    void anEndedGrantStillCountsForWhatItsHolderDidWhileItHeldTheRoleAndARevocationForNothing() throws Exception {
        Node f = node("f", 1, founderId);
        Node ended = node("e", 2, WarrantsFixtures.id("d65-ended"), "f");
        Node revoked = node("r", 3, WarrantsFixtures.id("d65-revoked"), "f");
        Map<String, RoleBook.CustomRole> roles = new LinkedHashMap<>(WarrantsFixtures.roles());
        roles.put("scribe", new RoleBook.CustomRole("Writes person lines of any kind",
                List.of(ai.badmonkey.agentspaces.api.warrants.Permission.parse("write chat own stamp subject"))));
        f.warrants().writeBook("guarded", List.of(), roles, WarrantsFixtures.spaces());
        f.warrants().grant(subject(ended.id()), List.of("scribe"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        f.warrants().grant(subject(revoked.id()), List.of("scribe"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(60, () -> List.of(ended, revoked).stream().allMatch(n -> n.warrants().book().isPresent()
                && n.warrants().roles().contains("scribe")))).as("the book and both grants reach the doors").isNotNegative();

        ended.space("chat").write(new TaskEntry("before the end", 1), HOUR, Map.of("subject", "person:ana"));
        revoked.space("chat").write(new TaskEntry("before the revocation", 2), HOUR, Map.of("subject", "person:bo"));
        long before = now();
        assertThat(tickUntil(30, () -> f.space("chat").readAll(Template.of(TaskEntry.class), 10).size() == 2))
                .as("the founder merges both lines while their writers hold the role").isNotNegative();

        clock.advance(Duration.ofMinutes(1));
        long endedAt = now();
        assertThat(f.warrants().end(subject(ended.id()))).as("the ending grant").isPresent()
                .get().satisfies(g -> assertThat(g.roles()).containsExactly("scribe"));
        f.warrants().revoke(subject(revoked.id()));
        assertThat(tickUntil(60, () -> !ended.warrants().roles().contains("scribe") && !revoked.warrants().roles().contains("scribe")))
                .as("the end and the revocation reach the doors").isNotNegative();
        clock.advance(Duration.ofMinutes(1));
        assertThatThrownBy(() -> ended.space("chat").write(new TaskEntry("after the end", 3), HOUR, Map.of("subject", "person:ana")))
                .as("the ended door's own replica refuses its write after the end").isInstanceOf(SpaceAdmissionException.class);

        Node late = node("l", 4, WarrantsFixtures.id("d65-late"), "f");
        assertThat(tickUntil(90, () -> late.warrants().book().isPresent()
                && late.warrants().index().grant(subject(ended.id()), now()).isPresent()
                && late.space("chat").knownEntries() + late.warrants().index().refusals().countReason("stamp") >= 2))
                .as("the late replica hears the warrants and both lines").isNotNegative();
        tickUntil(20, () -> false);
        assertThat(late.space("chat").readAll(Template.of(TaskEntry.class), 10)).extracting(TaskEntry::topic)
                .as("the ended door's line, written while it held the role; not the revoked door's").containsExactly("before the end");
        assertThat(late.warrants().index().refusals().countReason("stamp")).as("the revoked door's line").isPositive();

        WarrantsIndex index = late.warrants().index();
        Map<String, String> person = Map.of("subject", "person:ana");
        assertThat(index.judge(ended.id().agent("app"), "write", "chat", null, true, person, now(), before).permitted())
                .as("an act stamped before the end").isTrue();
        assertThat(index.judge(ended.id().agent("app"), "write", "chat", null, true, person, now(), endedAt + 1).permitted())
                .as("an act stamped after the end").isFalse();
        assertThat(index.judge(ended.id().agent("app"), "write", "chat", null, true, person, now()).permitted())
                .as("an act judged now").isFalse();
        assertThat(index.judge(revoked.id().agent("app"), "write", "chat", null, true, person, now(), before).permitted())
                .as("a revocation counts for no act, whenever stamped").isFalse();
    }

    /**
     * Task 3fd3cc49 (owner-approved 2026-12-17; SPEC §7.5a draft): a revocation is kept until the grant it revokes
     * would have expired. A grant of 30 days is revoked at once; at day 29 a replica that joins fresh still holds the
     * revocation, so the revoked subject holds nothing there. Before, the revocation lived 7 days and the fresh
     * replica found only the 30-day grant, live again. After the grant's own expiry both lapse.
     */
    @Test
    void aRevocationIsKeptUntilTheRevokedGrantWouldHaveExpired() throws Exception {
        Node f = node("f", 1, founderId);
        writeBook(f);
        PeerIdentity w = WarrantsFixtures.id("revoked-for-thirty-days");
        RoleGrant month = f.warrants().grant(subject(w), List.of("worker"), WarrantRules.MAX_GRANT_LIFETIME);
        tick();
        clock.advance(Duration.ofMinutes(1));
        RoleGrant revocation = f.warrants().revoke(subject(w));
        assertThat(revocation.revokes()).isTrue();
        assertThat(revocation.notAfter()).as("it lives as long as the grant it revokes")
                .isAfterOrEqualTo(month.notAfter());
        tick();

        clock.advance(Duration.ofDays(29));
        tickUntil(5, () -> false);
        Node fresh = node("fresh", 2, WarrantsFixtures.id("fresh-at-day-29"), "f");
        assertThat(tickUntil(60, () -> fresh.warrants().book().isPresent()
                && fresh.warrants().index().grant(subject(w), now()).isPresent()))
                .as("the fresh replica hears the book and the subject's grants").isNotNegative();
        tickUntil(5, () -> false);
        assertThat(fresh.warrants().index().grant(subject(w), now()).orElseThrow().revokes())
                .as("day 29: the fresh replica counts the revocation").isTrue();
        assertThat(fresh.warrants().index().roles(w.agent("app"), now())).doesNotContain("worker");

        clock.advance(Duration.ofDays(2));
        tickUntil(5, () -> false);
        Node later = node("later", 3, WarrantsFixtures.id("fresh-at-day-31"), "f");
        assertThat(tickUntil(60, () -> later.warrants().book().isPresent())).isNotNegative();
        tickUntil(10, () -> false);
        assertThat(later.warrants().index().grant(subject(w), now())).as("day 31: both lapsed with the grant's expiry").isEmpty();
        assertThat(later.warrants().index().roles(w.agent("app"), now())).doesNotContain("worker");
    }

    /**
     * srad/person-subject.md (core half): the signer writes a {@code person:} grant of a custom role that carries no
     * permission, refuses one naming a role that does, renews it like any grant it signed, and never carries it in its
     * roles hint; a member's replica looks it up by {@link WarrantsIndex#personRoles}.
     */
    @Test
    void aPersonGrantIsWrittenRenewedAndLookedUpButNeverHinted() throws Exception {
        Node f = node("f", 1, founderId);
        Node m = node("m", 2, WarrantsFixtures.id("person-reader"), "f");
        Map<String, RoleBook.CustomRole> roles = new LinkedHashMap<>(WarrantsFixtures.roles());
        roles.put("analyst", new RoleBook.CustomRole("Acknowledges alerts", List.of()));
        f.warrants().writeBook("guarded", List.of(), roles, WarrantsFixtures.spaces());
        String ana = WarrantRules.personSubject("https://login.example.org", "ana");
        assertThatThrownBy(() -> f.warrants().grant(ana, List.of("worker"), WarrantRules.DEFAULT_GRANT_LIFETIME))
                .as("a role that carries permissions").isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("worker");
        RoleGrant first = f.warrants().grant(ana, List.of("analyst"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(60, () -> m.warrants().index().personRoles(ana, now()).contains("analyst")))
                .as("the member's replica looks the person up").isNotNegative();
        clock.advance(Duration.ofDays(1).plusMinutes(1));
        assertThat(f.warrants().renewDue(now())).as("renewDue renews a person grant").isPositive();
        assertThat(f.warrants().index().grant(ana, now()).orElseThrow().version()).isEqualTo(first.version() + 1);
        tick();
        for (Node n : List.of(f, m)) {
            String hint = n.warrants().publishedHint();
            assertThat(hint == null ? List.<RoleGrant>of() : WarrantRules.readHint(hint))
                    .noneMatch(g -> WarrantRules.isPersonSubject(g.subject()));
        }
        f.warrants().revoke(ana);
        assertThat(tickUntil(60, () -> m.warrants().index().personRoles(ana, now()).isEmpty())).as("revoked").isNotNegative();
    }

    /** Partitions exactly the given pairs ({@code a|b}), healing every other. */
    private void cut(List<String> pairs) {
        network.heal();
        for (String pair : pairs) {
            String[] ends = pair.split("\\|");
            network.partition(ends[0], ends[1]);
        }
    }

    /** The takes of {@code jobs} a replica refused, whatever the reason. */
    private static long takesRefused(Node n) {
        return n.warrants().index().refusals().counts().entrySet().stream()
                .filter(e -> e.getKey().startsWith("jobs|take|")).mapToLong(Map.Entry::getValue).sum();
    }

    /** The namespace the D36 case names its {@link Finding} entries in, as a platform names its own kinds. */
    private static final String CONSOLE_NS = "https://example.org/console#";

    /**
     * A member's {@code findings} space, whose entries carry the namespaced schema name
     * {@code https://example.org/console#Finding} (a {@link NamespaceSchemaRegistry}, as a platform maps its packages).
     */
    private ReplicatedSpace findings(Node n, boolean bypass) {
        NamespaceSchemaRegistry schemas = NamespaceSchemaRegistry.of(Map.of(Finding.class.getPackageName(), CONSOLE_NS));
        schemas.register(Finding.class);
        ReplicatedSpace space = ReplicatedSpace.builder(n.runtime(), "findings", n.id(), "app").clock(clock)
                .settleWindow(Duration.ZERO).schemaRegistry(schemas)
                .admission(bypass ? SpaceAdmission.group() : n.warrants().admission("findings")).build();
        n.spaces().put("findings", space);
        return space;
    }

    /**
     * D36 (srad/authorization.md §6.8, 2026-12-10): a permission names a namespaced (IRI) schema name by a tail after
     * a {@code /}. The analyst holds {@code write findings/console#Finding own} in the closed {@code findings} space, so
     * its {@code https://example.org/console#Finding} entry lands at every replica. A plain member's local write is
     * refused with the permission it needs and counted; a spoiler that bypasses its own check gets nothing merged, each
     * write refused and counted at every honest replica, never struck. Before D36 the judge threw on both paths.
     */
    @Test
    void aPermissionNamingANamespacedKindLetsItsHolderWriteAndRefusesTheRestWithoutThrowing() throws Exception {
        PeerIdentity analystId = WarrantsFixtures.id("d36-analyst");
        PeerIdentity spoilerId = WarrantsFixtures.id("d36-spoiler");
        List<String> none = List.of();
        Node f = build("f", 1, founderId, false, true, List.of(), JoinCredentials.HINT_KEY, null, none, false);
        Node a = build("a", 2, analystId, false, true, List.of(), JoinCredentials.HINT_KEY, null, none, false, "f");
        Node m = build("m", 3, WarrantsFixtures.id("d36-member"), false, true, List.of(), JoinCredentials.HINT_KEY, null,
                none, false, "f");
        Node x = build("x", 4, spoilerId, true, true, List.of(), JoinCredentials.HINT_KEY, null, none, false, "f");
        for (Node n : List.of(f, a, m)) {
            findings(n, false);
        }
        findings(x, true);
        Map<String, RoleBook.CustomRole> roles = new LinkedHashMap<>(WarrantsFixtures.roles());
        roles.put("analyst", new RoleBook.CustomRole("Writes console findings", List.of(
                ai.badmonkey.agentspaces.api.warrants.Permission.parse("write findings/console#Finding own"))));
        Map<String, RoleBook.SpaceRule> spaces = new LinkedHashMap<>(WarrantsFixtures.spaces());
        spaces.put("findings", new RoleBook.SpaceRule("closed", null));
        f.warrants().writeBook("guarded", List.of(), roles, spaces);
        f.warrants().grant(subject(analystId), List.of("analyst"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(60, () -> List.of(a, m).stream().allMatch(n -> n.warrants().book().isPresent())
                && a.warrants().roles(analystId.agent("app")).contains("analyst")
                && m.warrants().index().grant(subject(analystId), now()).isPresent()))
                .as("the book and the analyst's grant reach every member").isNotNegative();

        a.space("findings").write(new Finding("f-1"), HOUR);
        assertThat(tickUntil(30, () -> f.space("findings").readAll(Template.of(Finding.class), 10).size() == 1))
                .as("the analyst's namespaced entry lands at the space's reader").isNotNegative();
        assertThat(f.space("findings").readAll(Template.of(Finding.class), 10)).extracting(Finding::id).containsExactly("f-1");

        assertThatThrownBy(() -> m.space("findings").write(new Finding("m-1"), HOUR))
                .isInstanceOf(SpaceAdmissionException.class)
                .hasMessageContaining("write findings/console#Finding own needs role analyst or officer")
                .hasMessageContaining("posture closed");
        assertThat(m.warrants().index().refusals().count("findings", "write", "no-grant")).isPositive();

        for (int i = 0; i < 20; i++) {
            x.space("findings").write(new Finding("forged-" + i), HOUR);
        }
        assertThat(tickUntil(60, () -> List.of(f, a, m).stream().allMatch(n ->
                n.warrants().index().refusals().count("findings", "write", "no-grant") >= 20)))
                .as("every honest replica refuses and counts the spoiler's writes").isNotNegative();
        assertThat(f.space("findings").readAll(Template.of(Finding.class), 100)).extracting(Finding::id)
                .as("f holds only the analyst's finding").containsExactly("f-1");
        assertThat(a.space("findings").knownEntries()).as("the analyst's drop box holds its own finding alone")
                .isEqualTo(1);
        for (Node honest : List.of(f, a)) {
            assertThat(strikes(honest.node(), spoilerId.peerId())).as("refused, never struck").isZero();
        }
        assertThat(m.space("findings").knownEntries())
                .as("D29: m reads no closed findings, so no holder served it any").isZero();
        assertThat(x.space("findings").readAll(Template.of(Finding.class), 100))
                .as("it fools only itself, and D29 serves it no finding of the closed space").hasSize(20);
    }

    /** A finding: the D36 case's entry, named {@code https://example.org/console#Finding} in the findings space. */
    public record Finding(String id) {
    }

    /** A command: the kind the {@code console} role writes into the closed {@code commands} space. */
    public record Command(String id) {
    }

    private RoleGrant signed(PeerIdentity signer, String subject, List<String> roles, long version, long at) {
        Instant t = Instant.ofEpochMilli(at);
        RoleGrant unsigned = new RoleGrant(1, groupId, subject, roles, 1, version,
                new ai.badmonkey.agentspaces.common.hlc.HlcTimestamp(at, 0, signer.peerId().value()), t,
                t.plus(WarrantRules.DEFAULT_GRANT_LIFETIME), signer.peerId(), signer.rawPublicKey(), null);
        return unsigned.withSig(signer.sign(unsigned.signingBytes()));
    }

    /** An order: the kind the {@code orders} role writes into the closed ledger. */
    public record Order(String id) {
    }
}
