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
package ai.badmonkey.agentspaces.peering.node;

import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.spi.TransportConnection;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.wire.Bodies;
import ai.badmonkey.agentspaces.peering.wire.Envelope;
import ai.badmonkey.agentspaces.peering.wire.WireCodec;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.VirtualTime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A spoiler seed (the replaced card host of 2026-12-07, a pod replaced under the same identity): it answers a node's introduction
 * with one verified frame and closes the link without ever admitting the node, as the console did when a probe of the
 * node's predecessor dropped the member a second after the node's link opened.
 *
 * <p>The node's seed round counted as won on that first verified frame, and a won round scheduled no next one: the
 * next round was set only when the view went from held to empty, and this node's view was never held. So it never
 * dialled again and stayed isolated until restarted, against the redial table's rule that it never gives up. Now a
 * round won while the view stays empty keeps the next round on the table.
 *
 * <p>Everything runs on virtual time over the in-memory fabric: no sockets, no sleeps.
 */
@Timeout(120)
class SeedAnswerWithoutAdmissionTest {

    private static final WireCodec WIRE = new WireCodec(CborCodec.defaultCodec());

    private final VirtualTime time = VirtualTime.startingAt(Instant.parse("2026-12-08T00:00:00Z"));
    private final SimNetwork network = new SimNetwork();
    private final GroupId groupId = GroupId.of("zSeedNoAdmit");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zSeedNoAdmit",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "seed-no-admit",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private final List<PeerNode> nodes = new ArrayList<>();
    private final List<AutoCloseable> listeners = new ArrayList<>();
    /** The spoiler's links to close, and when. */
    private final java.util.Map<TransportConnection, Long> closeAt = new java.util.concurrent.ConcurrentHashMap<>();

    /** Advances in ticks, closing each answered link a second after its answer. */
    private void advance(Duration d) {
        long end = time.monoMillis() + d.toMillis();
        while (time.monoMillis() < end) {
            time.advance(Duration.ofMillis(250));
            long now = time.monoMillis();
            closeAt.entrySet().removeIf(e -> {
                if (now >= e.getValue()) {
                    e.getKey().close();
                    return true;
                }
                return false;
            });
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        nodes.forEach(PeerNode::close);
        for (AutoCloseable l : listeners) {
            l.close();
        }
    }

    /**
     * The spoiler: on each link, answers the first frame with a signed PING from its own identity (a verified frame,
     * which wins the dialler's seed round) and closes the link a second later ({@link #advance}), as the console's probe
     * verdict did; it admits nobody and sends nothing else.
     */
    private AtomicInteger spoilerSeed(String address) throws Exception {
        PeerIdentity seed = PeerIdentity.generate();
        AtomicInteger links = new AtomicInteger();
        AtomicInteger logical = new AtomicInteger();
        listeners.add(network.register(address).listen(address, (TransportConnection connection) -> {
            links.incrementAndGet();
            java.util.concurrent.atomic.AtomicBoolean answered = new java.util.concurrent.atomic.AtomicBoolean();
            connection.onReceive(frame -> {
                Optional<Envelope> decoded;
                try {
                    decoded = WIRE.decode(frame);
                } catch (RuntimeException e) {
                    return;
                }
                if (decoded.isEmpty() || !answered.compareAndSet(false, true)) {
                    return;
                }
                PeerId dialler = decoded.get().from();
                try {
                    connection.send(TestFrames.signed(seed, groupId, Envelope.Kind.PING, dialler, time,
                            logical.incrementAndGet(), new Bodies.Ping(1L)));
                } catch (java.io.IOException e) {
                    return;
                }
                closeAt.put(connection, time.monoMillis() + 1_000);
            });
        }));
        return links;
    }

    private PeerNode node(String name, String seed) throws Exception {
        PeerNode node = PeerNode.builder(PeerIdentity.generate()).clock(time).time(time).randomSeed(name.hashCode()).build();
        node.listen(network.register(name), name);
        node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of(new PeerAdvertisement.Endpoint("mem", seed, 0)));
        node.startTicking(Duration.ofMillis(250));
        nodes.add(node);
        return node;
    }

    @Test
    void aSeedThatAnswersAndClosesWithoutAdmittingIsDialledAgainOnTheTable() throws Exception {
        AtomicInteger links = spoilerSeed("s");
        PeerNode node = node("n", "s");
        time.runDue();
        advance(Duration.ofSeconds(2));
        assertThat(links.get()).as("the first round dialled the seed").isEqualTo(1);
        advance(Duration.ofMinutes(3));
        System.out.printf("[seed-no-admit] links to the seed in 3 minutes: %d; node %s%n", links.get(),
                node.membershipStatus(groupId).map(s -> s.state().name()).orElse("-"));
        // the table: 5, 10, 20 and 30 s (+/-10 %), then 5 s again; at least four more rounds in three minutes
        assertThat(links.get()).as("the node never gives up on its seed").isGreaterThanOrEqualTo(5);
    }

    @Test
    void aSeedThatAdmitsTheNodeIsDialledOnceAsBefore() throws Exception {
        PeerNode seed = PeerNode.builder(PeerIdentity.generate()).clock(time).time(time).randomSeed(1).build();
        seed.listen(network.register("c"), "c");
        seed.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        seed.startTicking(Duration.ofMillis(250));
        nodes.add(seed);
        PeerNode node = node("n", "c");
        time.advance(Duration.ofMinutes(3));
        assertThat(node.membershipStatus(groupId).orElseThrow().state()).isEqualTo(PeerNode.MembershipState.CONNECTED);
        assertThat(node.seedLinkStats().seedDials()).as("a held view runs no more rounds").isEqualTo(1);
    }
}
