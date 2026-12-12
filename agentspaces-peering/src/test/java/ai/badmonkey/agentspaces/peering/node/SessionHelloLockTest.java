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
import ai.badmonkey.agentspaces.test.LinkFilter;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.VirtualTime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The SESSION channel mode's hellos never go out under a session's lock (2026-12-11). On a synchronous fabric a send
 * runs the receiver's handlers on the sender's thread, and the receiver's {@code onSessionHello} takes the receiver's
 * session lock. When both ends of a link opened their halves at once on two threads, each sending under its own
 * session's lock, each waited for the other's lock for good: the core gate's PDT fleet test
 * ({@code ConcurrentHeadsTest}, SESSION mode) hung 55 minutes with two virtual threads blocked in
 * {@code onSessionHello}. Here the two opens are made to overlap: a link filter holds each end's first hello in its send
 * until the other end's is in its send too, then lets both through.
 */
@Timeout(60)
class SessionHelloLockTest {

    private final VirtualTime time = VirtualTime.startingAt(Instant.parse("2026-12-11T00:00:00Z"));
    private final SimNetwork network = new SimNetwork();
    private final GroupId groupId = GroupId.of("zSessionHelloLock");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zSessionHelloLock",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "session-hello-lock",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private final List<PeerNode> nodes = new ArrayList<>();
    private final List<GroupRuntime> runtimes = new ArrayList<>();

    @AfterEach
    void tearDown() {
        nodes.forEach(PeerNode::close);
    }

    private PeerNode node(String name, boolean listening, String... seeds) throws Exception {
        PeerNode node = PeerNode.builder(PeerIdentity.generate()).clock(time).time(time).randomSeed(name.hashCode())
                .channelAuth(PeerNode.ChannelAuth.SESSION).build();
        if (listening) {
            node.listen(network.register(name), name);
        } else {
            node.transport(network.register(name)); // dial-only: the pair has exactly one link
        }
        List<PeerAdvertisement.Endpoint> endpoints = new ArrayList<>();
        for (String seed : seeds) {
            endpoints.add(new PeerAdvertisement.Endpoint("mem", seed, 0));
        }
        runtimes.add(node.joinGroup(groupAd, GroupMembership.Config.defaults(), endpoints));
        nodes.add(node); // ticked by hand: nothing runs between the test's own steps
        return node;
    }

    private void tick() {
        for (PeerNode node : nodes) {
            node.tick();
        }
        time.advance(Duration.ofMillis(250));
    }

    @Test
    void bothEndsOpeningTheirHalvesAtOnceOnTwoThreadsNeverDeadlock() throws Exception {
        // the join runs with every hello dropped, so the link holds no session yet and each end has opened once
        AutoCloseable dropHellos = network.filter(null, null, frame -> "SESSION_HELLO".equals(frame.kind())
                ? LinkFilter.Verdict.drop() : LinkFilter.Verdict.pass());
        PeerNode a = node("a", true);
        PeerNode b = node("b", false, "a");
        long start = time.monoMillis();
        while (!(runtimes.get(0).membership().member(b.peerId()).isPresent()
                && runtimes.get(1).membership().member(a.peerId()).isPresent())) {
            assertThat(time.monoMillis() - start).as("joined").isLessThan(60_000);
            tick();
        }
        tick();
        time.advance(Duration.ofSeconds(6)); // no tick: past the 5 s an unanswered opening hello stands
        dropHellos.close();
        TransportConnection aLink = a.connectionFor(b.peerId());
        TransportConnection bLink = b.connectionFor(a.peerId());
        assertThat(aLink).isNotNull();
        assertThat(bLink).isNotNull();

        // each end's first hello waits in its send until the other end's is in its send too
        CyclicBarrier bothSending = new CyclicBarrier(2);
        AtomicBoolean aHeld = new AtomicBoolean();
        AtomicBoolean bHeld = new AtomicBoolean();
        network.filter(null, null, frame -> {
            if ("SESSION_HELLO".equals(frame.kind())
                    && (frame.from().equals("a") ? aHeld : bHeld).compareAndSet(false, true)) {
                try {
                    bothSending.await(5, TimeUnit.SECONDS);
                } catch (Exception e) {
                    // the other end never sent: let this one through alone
                }
            }
            return LinkFilter.Verdict.pass();
        });
        Method open = PeerNode.class.getDeclaredMethod("maybeSessionHello", GroupId.class, TransportConnection.class,
                PeerId.class);
        open.setAccessible(true);
        Thread aOpens = Thread.ofVirtual().start(() -> invoke(open, a, aLink, b.peerId()));
        Thread bOpens = Thread.ofVirtual().start(() -> invoke(open, b, bLink, a.peerId()));
        boolean aDone = aOpens.join(Duration.ofSeconds(10));
        boolean bDone = bOpens.join(Duration.ofSeconds(5));
        System.out.printf("[session-hello] both ends opened at once on two threads: a's open returned %s, b's %s%n",
                aDone, bDone);
        assertThat(aDone && bDone).as("neither open waits for the other end's session lock").isTrue();
        assertThat(aHeld.get() && bHeld.get()).as("both ends sent a hello").isTrue();
    }

    private void invoke(Method open, PeerNode node, TransportConnection link, PeerId peer) {
        try {
            open.invoke(node, groupId, link, peer);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }
}
