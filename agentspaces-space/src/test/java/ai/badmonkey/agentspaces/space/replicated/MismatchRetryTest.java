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

import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.gossip.GossipBus;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.wire.Bodies;
import ai.badmonkey.agentspaces.peering.wire.Envelope;
import ai.badmonkey.agentspaces.peering.wire.WireCodec;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import ai.badmonkey.agentspaces.test.LinkFilter;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.TestClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A trie audit refused with {@code fingerprint-mismatch} is asked again of the same partner at once (AS-013,
 * 2026-12-12). The record: a deployed agent joined its group and missed a configuration entry the console had written
 * twelve seconds before. Its first exchange of the space with the console was refused with
 * {@code fingerprint-mismatch}, because the console wrote another entry into the space between the root answer and
 * the answers under it. The audit left the rest to "a later round"; the agent's rounds had stretched and went to a
 * random member, and the entry came only with the agent's own periodic read sixty seconds later.
 *
 * <p>Here a seed holds a space of forty-one entries, three bystanders hold none, and a newcomer opens the space as it
 * joins. The fabric delivers on the sender's thread, so a tap on the newcomer's first requests under the root writes
 * into the seed's space before the seed answers them: every answer then hashes to something other than its parent
 * gave. The seed's rumors of the space never reach the newcomer, as they did not reach the agent. Virtual time only.
 */
class MismatchRetryTest {

    private static final CborCodec CODEC = CborCodec.defaultCodec();
    private static final WireCodec WIRE = new WireCodec(CODEC);
    private static final Lease HOUR = Lease.of(Duration.ofHours(1));
    private static final String STREAM = "space:policy";
    private static final long BASE_MILLIS = 1_000;
    private static final long STEP_MILLIS = 100;

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final GroupAdvertisement groupAd = new GroupAdvertisement(
            "aspace://zRetry", PeerIdentity.generate().peerId(), GroupId.of("zRetry"),
            java.time.Instant.EPOCH, Duration.ofDays(1), "retry",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());

    private record Peer(String address, PeerIdentity identity, PeerNode node, GroupRuntime runtime) {
        ReplicatedSpace space(String name, TestClock clock) {
            return ReplicatedSpace.builder(runtime, name, identity, "worker").clock(clock)
                    .settleWindow(Duration.ZERO).build();
        }

        PeerId id() {
            return identity.peerId();
        }

        GossipBus gossip() {
            return runtime.gossip();
        }
    }

    @AfterEach
    void tearDown() {
        nodes.forEach(PeerNode::close);
    }

    private Peer peer(String address, long seed, String... seeds) throws IOException {
        PeerIdentity identity = PeerIdentity.generate();
        PeerNode node = PeerNode.builder(identity).clock(clock).randomSeed(seed).audit(true).build();
        node.listen(network.register(address), address);
        List<PeerAdvertisement.Endpoint> endpoints = new ArrayList<>();
        for (String s : seeds) {
            endpoints.add(new PeerAdvertisement.Endpoint("mem", s, 0));
        }
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), endpoints);
        nodes.add(node);
        return new Peer(address, identity, node, runtime);
    }

    private void tickFor(long millis) {
        for (long t = 0; t < millis; t += STEP_MILLIS) {
            nodes.forEach(PeerNode::tick);
            clock.advance(Duration.ofMillis(STEP_MILLIS));
        }
    }

    /** Whether a frame is a DIGEST asking request nodes under the root of the space's trie. */
    private static boolean requestsUnderRoot(byte[] frame) {
        return WIRE.decode(frame).map(envelope -> {
            if (envelope.kind() != Envelope.Kind.DIGEST) {
                return false;
            }
            Bodies.Digest body = CODEC.fromWire(envelope.body(), Bodies.Digest.class);
            List<Bodies.TreeNode> nodes = body.tree() == null ? null : body.tree().get(STREAM);
            return nodes != null && nodes.stream().anyMatch(n -> n.path().length > 0 && n.count() != null);
        }).orElse(false);
    }

    /** The counts of the root's sixteen children in a space's trie. */
    private static long[] childCounts(ReplicatedSpace space) {
        long[] counts = new long[16];
        for (int c = 0; c < 16; c++) {
            counts[c] = space.auditNode(new byte[]{(byte) c}).count();
        }
        return counts;
    }

    @Test
    void aNewcomerWhoseFirstExchangeMismatchedAsksTheSamePartnerAgainWithinABasePeriod() throws Exception {
        AtomicReference<Throwable> failed = new AtomicReference<>();
        Thread thread = new Thread(null, () -> {
            try {
                run();
            } catch (Throwable t) {
                failed.set(t);
            }
        }, "mismatch-retry", 512L << 20);
        thread.start();
        thread.join();
        if (failed.get() instanceof Exception e) {
            throw e;
        }
        if (failed.get() instanceof Error e) {
            throw e;
        }
    }

    private void run() throws Exception {
        Peer seed = peer("a", 1);
        for (int i = 0; i < 3; i++) {
            peer("bystander-" + i, 10 + i, "a");
        }
        tickFor(6_000);
        ReplicatedSpace held = seed.space("policy", clock);
        for (int i = 0; i < 40; i++) {
            held.write(new TaskEntry("filler-" + i, i), HOUR);
        }
        held.write(new TaskEntry("config", 1), HOUR);
        tickFor(12_000); // the configuration is twelve seconds old when the newcomer joins

        // The seed's rumors of the space never reach the newcomer: only anti-entropy brings what it holds.
        network.filter("a", "b", frame -> frame.header().map(h -> h.carriesKind("RUMOR") && h.carriesStream(STREAM))
                .orElse(false) ? LinkFilter.Verdict.drop() : LinkFilter.Verdict.pass());
        // Mid-exchange: the seed writes into the space after its root answer and before it answers the requests
        // under the root, until every child the newcomer asks about has moved.
        AtomicBoolean wrote = new AtomicBoolean();
        AtomicInteger written = new AtomicInteger();
        network.tap("b", "a", frame -> {
            if (!wrote.get() && requestsUnderRoot(frame) && wrote.compareAndSet(false, true)) {
                long[] before = childCounts(held);
                boolean allMoved = false;
                while (!allMoved && written.get() < 400) {
                    held.write(new TaskEntry("enroll-" + written.getAndIncrement(), 0), HOUR);
                    long[] now = childCounts(held);
                    allMoved = true;
                    for (int c = 0; c < 16; c++) {
                        allMoved &= before[c] == 0 || now[c] != before[c];
                    }
                }
            }
        });

        // The newcomer joins and is quiet a while, so its rounds stretch, as the agent's did while it waited for its
        // role book to count; then it opens the space, and its first exchange of the space is the targeted round
        // ReplicatedSpace.servingMoved runs toward a member the space is newly served to (here called directly).
        Peer newcomer = peer("b", 2, "a");
        tickFor(70_000);
        ReplicatedSpace space = newcomer.space("policy", clock);
        AtomicLong heardAt = new AtomicLong(-1);
        space.notify(Template.of(TaskEntry.class), event -> {
            if ("config".equals(event.entry().topic())) {
                heardAt.compareAndSet(-1, clock.millis());
            }
        }, HOUR);

        long start = clock.millis();
        long mismatchedAt = -1;
        newcomer.gossip().antiEntropyWith(seed.id());
        for (long t = 0; t < 120_000 && heardAt.get() < 0; t += STEP_MILLIS) {
            nodes.forEach(PeerNode::tick);
            if (mismatchedAt < 0 && newcomer.gossip().auditSignals().refusals()
                    .getOrDefault("fingerprint-mismatch", 0L) > 0) {
                mismatchedAt = clock.millis();
            }
            clock.advance(Duration.ofMillis(STEP_MILLIS));
        }

        assertThat(wrote).as("the seed wrote into the space mid-exchange").isTrue();
        assertThat(mismatchedAt).as("the newcomer's first exchange was refused with fingerprint-mismatch")
                .isGreaterThanOrEqualTo(0);
        assertThat(heardAt.get()).as("the configuration reached the newcomer and its watch fired").isGreaterThan(0);
        long late = heardAt.get() - mismatchedAt;
        System.out.println("MismatchRetryTest: first exchange at +0, mismatch at +" + (mismatchedAt - start)
                + " ms, watch fired at +" + (heardAt.get() - start) + " ms (" + late + " ms after the mismatch), "
                + written.get() + " entries written mid-exchange");
        assertThat(late).as("heard within two base periods of the mismatch, not on a stretched round")
                .isLessThanOrEqualTo(2 * BASE_MILLIS);
        assertThat(newcomer.gossip().mismatchRounds()).as("the newcomer asked the seed again").isPositive();
        assertThat(space.readAll(Template.of(TaskEntry.class), 10_000)).hasSize(41 + written.get());
    }
}
