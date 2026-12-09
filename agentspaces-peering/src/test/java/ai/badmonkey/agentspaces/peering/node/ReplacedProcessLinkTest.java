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
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.time.TimeSource;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.VirtualTime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A spoiler for the replaced process (srad/card-deployer.md §10.0j, "a replaced pod can stay outside its group",
 * 2026-12-07): a member's process dies while the link it dialed in on stays open at the node it dialed, swallowing
 * every frame both ways as a forwarder that never closes does (Docker Desktop's, on k3d), and a new process under the
 * same identity dials in on a new link.
 *
 * <p>The suspicion was that the seed would keep the dead link as the member's channel for good, since the new
 * process's frames keep the member heard. It does not: the seed's own probes go unanswered on the dead link, SWIM drops
 * the member, {@code memberLeft} closes the dead link, and the new process's next introduction is taken (REPAIRED, about
 * 23 s). So the 6-minute isolation seen once on k3d has another cause, still open; the card host's liveness check
 * restarts a host isolated that long, and its successor joins.
 *
 * <p>Everything runs on virtual time over the in-memory fabric: no sockets, no sleeps.
 */
@Timeout(120)
class ReplacedProcessLinkTest {

    private static final Duration TICK = Duration.ofMillis(250);

    private final VirtualTime time = VirtualTime.startingAt(Instant.parse("2026-12-07T00:00:00Z"));
    private final SimNetwork network = new SimNetwork();
    private final GroupId groupId = GroupId.of("zReplacedProcess");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zReplacedProcess",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "replaced-process",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private final List<PeerNode> nodes = new ArrayList<>();
    private final Map<String, GroupRuntime> runtimes = new HashMap<>();

    @AfterEach
    void tearDown() {
        nodes.forEach(PeerNode::close);
    }

    private PeerNode node(String name, PeerIdentity identity, TimeSource view, String... seeds) throws IOException {
        PeerNode node = PeerNode.builder(identity).clock(view).time(view).randomSeed(name.hashCode()).build();
        node.listen(network.register(name), name);
        List<PeerAdvertisement.Endpoint> endpoints = new ArrayList<>();
        for (String seed : seeds) {
            endpoints.add(new PeerAdvertisement.Endpoint("mem", seed, 0));
        }
        runtimes.put(name, node.joinGroup(groupAd, GroupMembership.Config.defaults(), endpoints));
        node.startTicking(TICK);
        nodes.add(node);
        return node;
    }

    private boolean sees(String host, PeerNode other) {
        return runtimes.get(host).membership().member(other.peerId()).isPresent();
    }

    private long until(Duration limit, Duration step, BooleanSupplier condition) {
        time.runDue();
        long start = time.monoMillis();
        while (!condition.getAsBoolean()) {
            if (time.monoMillis() - start > limit.toMillis()) {
                return -1;
            }
            time.advance(step);
        }
        return time.monoMillis() - start;
    }

    @Test
    void aReplacedProcessJoinsAlthoughItsPredecessorsLinkStaysOpenAndSilent() throws Exception {
        PeerNode seed = node("c", PeerIdentity.generate(), time);
        PeerIdentity host = PeerIdentity.generate();
        VirtualTime.NodeTime oldView = time.unwatchedNode();
        PeerNode old = node("x1", host, oldView, "c");
        assertThat(until(Duration.ofSeconds(60), Duration.ofMillis(100), () -> sees("c", old) && sees("x1", seed)))
                .isNotNegative();
        time.advance(Duration.ofMinutes(2)); // settled: the link x1 dialed is the member's channel at c
        PeerNode.SeedLinkStats before = seed.seedLinkStats();

        // The old process stops dead, and its link stays open at c, swallowing frames both ways (never closed).
        oldView.suspend();
        network.oneWay("x1", "c");
        network.oneWay("c", "x1");
        // Its replacement: the same identity, a new address, the same seed.
        PeerNode replacement = node("x2", host, time, "c");

        long joined = until(Duration.ofMinutes(5), Duration.ofMillis(250), () -> sees("x2", seed));
        PeerNode.SeedLinkStats after = seed.seedLinkStats();
        System.out.printf("[replaced] the replacement saw the seed after %d ms (the seed's SWIM drops the silent member,"
                        + " which closes the dead link; dead-link PINGs %d, links closed as silent %d)%n", joined,
                after.seedPings() - before.seedPings(), after.linksSilent() - before.linksSilent());
        assertThat(joined).as("the replacement is taken into the group though its predecessor's link stays open")
                .isNotNegative();
        // a measurement, not a deadline: the seed's probes find the member silent, drop it (memberLeft closes the dead
        // link), and the replacement's next introduction is taken; typical ~23 s on virtual time (2026-12-07)
        assertThat(joined).as("repaired within the out-of-bounds limit").isLessThan(Duration.ofMinutes(3).toMillis());
        assertThat(sees("c", replacement)).isTrue();
        // and it stays in: the seed's traffic reaches it from now on
        time.advance(Duration.ofMinutes(3));
        assertThat(sees("x2", seed)).as("still a member 3 minutes on").isTrue();
        assertThat(replacement.membershipStatus(groupId).orElseThrow().state())
                .isEqualTo(PeerNode.MembershipState.CONNECTED);
    }

    @Test
    void aSettledGroupOfListeningMembersKeepsEveryLinkItAccepted() throws Exception {
        PeerNode a = node("a", PeerIdentity.generate(), time);
        PeerNode b = node("b", PeerIdentity.generate(), time, "a");
        PeerNode c = node("c", PeerIdentity.generate(), time, "a", "b");
        PeerNode d = node("d", PeerIdentity.generate(), time, "b");
        List<PeerNode> all = List.of(a, b, c, d);
        List<String> names = List.of("a", "b", "c", "d");
        assertThat(until(Duration.ofSeconds(90), Duration.ofMillis(100), () -> {
            for (String n : names) {
                for (PeerNode other : all) {
                    if (other != nodes.get(names.indexOf(n)) && !sees(n, other)) {
                        return false;
                    }
                }
            }
            return true;
        })).isNotNegative();
        long[] silent = all.stream().mapToLong(n -> n.seedLinkStats().linksSilent()).toArray();
        time.advance(Duration.ofMinutes(15));
        for (int i = 0; i < all.size(); i++) {
            long closed = all.get(i).seedLinkStats().linksSilent() - silent[i];
            System.out.printf("[replaced] settled group, %s: links closed as silent in 15 min: %d%n", names.get(i), closed);
            assertThat(closed).as(names.get(i) + ": a link whose member answers is never closed").isZero();
        }
    }
}
