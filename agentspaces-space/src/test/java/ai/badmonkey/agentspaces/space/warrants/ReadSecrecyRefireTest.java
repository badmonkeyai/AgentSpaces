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
import ai.badmonkey.agentspaces.api.space.SpaceEvent;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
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
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.subject;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * D29h and the notifications a subscriber was denied (srad/authorization.md §6.8, AS-132; 2026-12-12). A subscription
 * on a {@code closed} space hears only the entries its agent may read, judged at each event. These tests show what
 * becomes of an event judged while the agent could not read, once its standing changes: the role book arrives after
 * the entry, or a grant lands. A revoke re-fires nothing.
 */
class ReadSecrecyRefireTest {

    private static final Lease HOUR = Lease.of(Duration.ofHours(1));

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final PeerIdentity founderId = WarrantsFixtures.id("refire-founder");
    private final GroupId groupId = GroupId.of("zRefire");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zRefire", founderId.peerId(),
            groupId, Instant.EPOCH, Duration.ofDays(30), "refire", GroupAdvertisement.MembershipPolicy.OPEN,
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
        Map<String, ReplicatedSpace> spaces = new LinkedHashMap<>();
        ReplicatedSpace warrantsSpace = ReplicatedSpace.builder(runtime, WarrantRules.SPACE, id, "app").clock(clock)
                .settleWindow(Duration.ZERO).admission(warrants.admission(WarrantRules.SPACE)).build();
        warrants.attach(warrantsSpace);
        spaces.put(WarrantRules.SPACE, warrantsSpace);
        spaces.put("ledger", ReplicatedSpace.builder(runtime, "ledger", id, "app").clock(clock)
                .settleWindow(Duration.ZERO).admission(warrants.admission("ledger")).build());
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

    private static List<String> topics(List<SpaceEvent<TaskEntry>> heard) {
        return heard.stream().map(e -> e.entry().topic()).toList();
    }

    /**
     * The record of 2026-12-12: an agent subscribes before its role book counts, the founder's entry arrives (D27
     * admits the founder's writes before the book), and the book arrives after it. The agent may read the entry now,
     * so its subscription hears it, exactly once.
     */
    @Test
    void aSubscriberWhoseBookArrivesAfterTheEntryHearsItOnce() throws Exception {
        Node f = node("f", 1, founderId);
        f.warrants().writeBook("guarded", List.of(), WarrantsFixtures.roles(), WarrantsFixtures.spaces());
        PeerIdentity xId = WarrantsFixtures.id("refire-newcomer");
        f.warrants().grant(subject(xId), List.of("reporter"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        // The warrants space's frames to the newcomer wait under a gate: its book arrives only when the test says.
        AutoCloseable holdBook = network.filter("f", "x", frame -> frame.header()
                .map(h -> h.carriesStream("space:" + WarrantRules.SPACE)).orElse(false)
                ? LinkFilter.Verdict.hold("book") : LinkFilter.Verdict.pass());
        Node x = node("x", 2, xId, "f");
        assertThat(tickUntil(30, () -> x.runtime().membership().member(f.id().peerId()).isPresent()
                && f.space("ledger").servingTo(x.id().peerId()) == ReconcilableState.Serving.FULL))
                .as("the founder serves the newcomer the closed space by its own book").isNotNegative();
        assertThat(x.warrants().book()).as("the newcomer's book has not arrived").isEmpty();

        List<SpaceEvent<TaskEntry>> heard = new CopyOnWriteArrayList<>();
        x.space("ledger").notify(Template.of(TaskEntry.class), heard::add, HOUR);
        f.space("ledger").write(new TaskEntry("configuration", 1), HOUR);
        assertThat(tickUntil(30, () -> x.space("ledger").knownEntries() == 1))
                .as("the founder's entry lands before the book (D27)").isNotNegative();
        assertThat(heard).as("D29h: the agent may not read it yet, so it hears nothing yet").isEmpty();

        holdBook.close();
        network.releaseGate("book", SimNetwork.Order.FIFO, 0);
        assertThat(tickUntil(30, () -> x.warrants().book().isPresent()
                && x.warrants().index().peerReads(x.id().peerId(), "ledger", now()))).isNotNegative();
        tickUntil(5, () -> false);
        assertThat(x.space("ledger").readAll(Template.of(TaskEntry.class), 10)).extracting(TaskEntry::topic)
                .containsExactly("configuration");
        assertThat(topics(heard)).as("the entry it may read now is heard, once").containsExactly("configuration");
    }

    /**
     * On one peer an agent without {@code read} subscribes; an entry arrives, which a reading agent on the same peer
     * hears; then a grant lands for the first agent. It hears the entry once, and a later revoke re-fires nothing.
     */
    @Test
    void aSubscriberGrantedReadLaterHearsTheEntriesItWasDeniedOnceAndARevokeRefiresNothing() throws Exception {
        Node f = node("f", 1, founderId);
        f.warrants().writeBook("guarded", List.of(), WarrantsFixtures.roles(), WarrantsFixtures.spaces());
        Node n = node("n", 3, WarrantsFixtures.id("refire-member"), "f");
        var readerAgent = n.id().subordinate("analyst", clock.instant(), Duration.ofDays(30));
        var laterAgent = n.id().subordinate("helper", clock.instant(), Duration.ofDays(30));
        f.warrants().grant(WarrantRules.agentSubject(readerAgent.id()), List.of("reporter"),
                WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(60, () -> n.warrants().book().isPresent()
                && n.warrants().index().peerReads(n.id().peerId(), "ledger", now())
                && f.warrants().index().peerReads(n.id().peerId(), "ledger", now()))).isNotNegative();

        List<SpaceEvent<TaskEntry>> heardByReader = new CopyOnWriteArrayList<>();
        List<SpaceEvent<TaskEntry>> heardLater = new CopyOnWriteArrayList<>();
        n.space("ledger").as(readerAgent).notify(Template.of(TaskEntry.class), heardByReader::add, HOUR);
        n.space("ledger").as(laterAgent).notify(Template.of(TaskEntry.class), heardLater::add, HOUR);
        f.space("ledger").write(new TaskEntry("denied-then-granted", 1), HOUR);
        assertThat(tickUntil(30, () -> n.space("ledger").knownEntries() == 1)).isNotNegative();
        assertThat(topics(heardByReader)).containsExactly("denied-then-granted");
        assertThat(heardLater).as("D29h: no read, no event").isEmpty();

        f.warrants().grant(WarrantRules.agentSubject(laterAgent.id()), List.of("reporter"),
                WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(tickUntil(30, () -> n.space("ledger").as(laterAgent).read(Template.of(TaskEntry.class))
                .isPresent())).as("the grant lands").isNotNegative();
        tickUntil(5, () -> false);
        assertThat(topics(heardLater)).as("the entry it was denied is heard once the grant lands")
                .containsExactly("denied-then-granted");
        assertThat(topics(heardByReader)).as("the reader hears nothing twice").containsExactly("denied-then-granted");

        f.warrants().revoke(WarrantRules.agentSubject(laterAgent.id()));
        assertThat(tickUntil(30, () -> {
            try {
                n.space("ledger").as(laterAgent).readAll(Template.of(TaskEntry.class), 10);
                return false;
            } catch (SpaceAdmissionException refused) {
                return true;
            }
        })).as("the revoke lands").isNotNegative();
        f.space("ledger").write(new TaskEntry("after-revoke", 2), HOUR);
        assertThat(tickUntil(30, () -> n.space("ledger").knownEntries() == 2)).isNotNegative();
        tickUntil(5, () -> false);
        assertThat(topics(heardLater)).as("a revoke re-fires nothing, and hides what comes after")
                .containsExactly("denied-then-granted");
        assertThat(topics(heardByReader)).containsExactly("denied-then-granted", "after-revoke");
    }
}
