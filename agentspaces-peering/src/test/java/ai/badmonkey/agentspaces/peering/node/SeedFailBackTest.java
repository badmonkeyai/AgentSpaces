/*
 * Copyright 2026 Bad Monkey, Inc.
 * Author: Al Baker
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
package ai.badmonkey.agentspaces.peering.node;

import static org.assertj.core.api.Assertions.assertThat;

import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.transport.TcpTransport;
import ai.badmonkey.agentspaces.peering.wire.Envelope;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Seed fail-back (owner decision 2026-12-28): a dial-only member that failed over to its second seed is reached by
 * its first seed again once that seed restarts, and holds it as its seed link.
 */
class SeedFailBackTest {

    private final List<PeerNode> nodes = new ArrayList<>();

    @AfterEach
    void tearDown() {
        nodes.forEach(PeerNode::close);
    }

    private static final GroupId GROUP_ID = GroupId.of("zFailBack");
    private static final GroupAdvertisement GROUP = new GroupAdvertisement("aspace://zFailBack",
            PeerIdentity.generate().peerId(), GroupId.of("zFailBack"), Instant.EPOCH, Duration.ofDays(1), "fail-back",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());

    private PeerNode node(PeerIdentity identity, Integer port) throws Exception {
        return node(identity, port, Duration.ofSeconds(30));
    }

    private PeerNode node(PeerIdentity identity, Integer port, Duration failBackAfter) throws Exception {
        PeerNode node = PeerNode.builder(identity).failBackAfter(failBackAfter).build();
        if (port != null) {
            node.listen(new TcpTransport(), "127.0.0.1:" + port);
        } else {
            node.transport(new TcpTransport()); // dial-only
        }
        nodes.add(node);
        return node;
    }

    private static PeerAdvertisement.Endpoint tcp(int port, int priority) {
        return new PeerAdvertisement.Endpoint("tcp", "127.0.0.1:" + port, priority);
    }

    private static boolean await(BooleanSupplier condition, Duration within) throws InterruptedException {
        long deadline = System.nanoTime() + within.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Thread.sleep(20); // polls a condition under its deadline; measures nothing
        }
        return true;
    }

    private static boolean knows(GroupRuntime runtime, ai.badmonkey.agentspaces.common.id.PeerId peer) {
        return runtime.membership().allMembers().stream().anyMatch(m -> m.id().equals(peer));
    }

    @Test
    @Timeout(240)
    void aMemberOnItsSecondSeedIsReachedByItsFirstSeedAgainAfterItRestarts() throws Exception {
        int firstPort = ai.badmonkey.agentspaces.test.Ports.free();
        int secondPort = ai.badmonkey.agentspaces.test.Ports.free();
        PeerIdentity firstIdentity = PeerIdentity.generate();
        PeerNode first = node(firstIdentity, firstPort);
        first.joinGroup(GROUP, GroupMembership.Config.defaults(), List.of());
        first.startTicking(Duration.ofMillis(50));
        PeerNode second = node(PeerIdentity.generate(), secondPort);
        second.joinGroup(GROUP, GroupMembership.Config.defaults(), List.of(tcp(firstPort, 0)));
        second.startTicking(Duration.ofMillis(50));
        PeerNode member = node(PeerIdentity.generate(), null); // dial-only
        GroupRuntime atMember = member.joinGroup(GROUP, GroupMembership.Config.defaults(),
                List.of(tcp(firstPort, 0), tcp(secondPort, 1)));
        member.startTicking(Duration.ofMillis(50));
        assertThat(await(() -> first.connectedTo(member.peerId()) && knows(atMember, first.peerId())
                && knows(atMember, second.peerId()), Duration.ofSeconds(30)))
                .as("the member joined at its first seed (knows %s)", atMember.membership().allMembers()).isTrue();
        assertThat(member.seedLinkPeer(GROUP_ID)).isEqualTo(first.peerId());

        // The first seed restarts: the member keeps the second meanwhile.
        first.close();
        nodes.remove(first);
        assertThat(await(() -> member.connectedTo(second.peerId()), Duration.ofSeconds(60)))
                .as("the member reaches the second seed").isTrue();
        Thread.sleep(20_000); // the first seed stays down a while: polls nothing, the outage itself
        PeerNode again = node(firstIdentity, firstPort);
        GroupRuntime atFirst = again.joinGroup(GROUP, GroupMembership.Config.defaults(), List.of(tcp(secondPort, 1)));
        again.startTicking(Duration.ofMillis(50));
        long restarted = System.nanoTime();

        assertThat(await(() -> again.connectedTo(member.peerId()), Duration.ofSeconds(90)))
                .as("the restarted first seed holds a link to the member").isTrue();
        System.out.printf("measured: the first seed linked to the member %d ms after its restart%n",
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - restarted));
        CompletableFuture<byte[]> heard = new CompletableFuture<>();
        atMember.onKind(Envelope.Kind.PIPE_DATA, (from, body) -> {
            if (from.equals(again.peerId())) {
                heard.complete(body);
            }
        });
        atFirst.send(member.peerId(), Envelope.Kind.PIPE_DATA, Map.of("capability", "fail-back", "payload", new byte[] {1}));
        assertThat(heard.get(10, TimeUnit.SECONDS)).isNotNull();
        assertThat(await(() -> again.peerId().equals(member.seedLinkPeer(GROUP_ID)), Duration.ofSeconds(90)))
                .as("the first seed is the member's seed link again (now %s)", member.seedLinkPeer(GROUP_ID))
                .isTrue();
    }

    /**
     * A member that joined while its first seed was down has the second as its seed link; once the first seed starts,
     * the member makes it the seed link within the fail-back wait, and the first seed's addressed frames reach it.
     */
    @Test
    @Timeout(240)
    void aMemberThatJoinedAtItsSecondSeedMovesItsSeedLinkToTheFirstOnceItStarts() throws Exception {
        int firstPort = ai.badmonkey.agentspaces.test.Ports.free();
        int secondPort = ai.badmonkey.agentspaces.test.Ports.free();
        PeerNode second = node(PeerIdentity.generate(), secondPort);
        second.joinGroup(GROUP, GroupMembership.Config.defaults(), List.of());
        second.startTicking(Duration.ofMillis(50));
        PeerNode member = node(PeerIdentity.generate(), null, Duration.ofSeconds(1)); // dial-only
        GroupRuntime atMember = member.joinGroup(GROUP, GroupMembership.Config.defaults(),
                List.of(tcp(firstPort, 0), tcp(secondPort, 1)));
        member.startTicking(Duration.ofMillis(50));
        assertThat(await(() -> second.peerId().equals(member.seedLinkPeer(GROUP_ID)), Duration.ofSeconds(30)))
                .as("the first seed is down: the second is the seed link").isTrue();

        PeerNode first = node(PeerIdentity.generate(), firstPort);
        GroupRuntime atFirst = first.joinGroup(GROUP, GroupMembership.Config.defaults(), List.of(tcp(secondPort, 1)));
        first.startTicking(Duration.ofMillis(50));
        long started = System.nanoTime();
        assertThat(await(() -> first.peerId().equals(member.seedLinkPeer(GROUP_ID)), Duration.ofSeconds(60)))
                .as("the first seed is the seed link (now %s)", member.seedLinkPeer(GROUP_ID)).isTrue();
        System.out.printf("measured: the seed link moved to the first seed %d ms after it started%n",
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
        assertThat(member.failBackCounts()[1]).isEqualTo(1);
        CompletableFuture<byte[]> heard = new CompletableFuture<>();
        atMember.onKind(Envelope.Kind.PIPE_DATA, (from, body) -> {
            if (from.equals(first.peerId())) {
                heard.complete(body);
            }
        });
        assertThat(await(() -> first.connectedTo(member.peerId()), Duration.ofSeconds(30))).isTrue();
        atFirst.send(member.peerId(), Envelope.Kind.PIPE_DATA, Map.of("capability", "fail-back", "payload", new byte[] {2}));
        assertThat(heard.get(10, TimeUnit.SECONDS)).isNotNull();
    }

    /** A member whose seed link is its first seed never dials for a fail-back. */
    @Test
    @Timeout(120)
    void aMemberOnItsFirstSeedNeverDialsForAFailBack() throws Exception {
        int firstPort = ai.badmonkey.agentspaces.test.Ports.free();
        int secondPort = ai.badmonkey.agentspaces.test.Ports.free();
        PeerNode first = node(PeerIdentity.generate(), firstPort);
        first.joinGroup(GROUP, GroupMembership.Config.defaults(), List.of());
        first.startTicking(Duration.ofMillis(50));
        PeerNode second = node(PeerIdentity.generate(), secondPort);
        second.joinGroup(GROUP, GroupMembership.Config.defaults(), List.of(tcp(firstPort, 0)));
        second.startTicking(Duration.ofMillis(50));
        PeerNode member = node(PeerIdentity.generate(), null, Duration.ofMillis(300));
        member.joinGroup(GROUP, GroupMembership.Config.defaults(), List.of(tcp(firstPort, 0), tcp(secondPort, 1)));
        member.startTicking(Duration.ofMillis(50));
        assertThat(await(() -> first.peerId().equals(member.seedLinkPeer(GROUP_ID)), Duration.ofSeconds(30))).isTrue();
        Thread.sleep(3_000); // ten fail-back waits: polls nothing, the stretch itself
        assertThat(member.failBackCounts()).containsExactly(0, 0);
        assertThat(member.seedLinkPeer(GROUP_ID)).isEqualTo(first.peerId());
    }
}
