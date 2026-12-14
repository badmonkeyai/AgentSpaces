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
import ai.badmonkey.agentspaces.test.LinkFilter;
import ai.badmonkey.agentspaces.test.LinkFrame;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.VirtualTime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * srad/durable-spaces.md section 7: a seed (the PWS) restarts while a dial-only member (the resident) stays up and a
 * listening member (the dev dashboard's observer) keeps the dial-only member's advertisement in the view it forwards.
 * The restarted seed must ask the dial-only member for what it holds (a {@code DIGEST} on the member's link) soon after
 * that link is back, whether it took the member into its view from the member's own introduction or from the
 * observer's forwarded copy first.
 *
 * <p>Everything runs on virtual time over the in-memory fabric: no sockets, no sleeps.
 */
@Timeout(120)
class DialOnlyCatchUpTest {

    private static final Duration TICK = Duration.ofMillis(250);

    private final VirtualTime time = VirtualTime.startingAt(Instant.parse("2026-12-12T00:00:00Z"));
    private final SimNetwork network = new SimNetwork();
    private final GroupId groupId = GroupId.of("zDialOnlyCatchUp");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zDialOnlyCatchUp",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "dial-only-catch-up",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private final List<PeerNode> nodes = new ArrayList<>();
    private final Map<String, GroupRuntime> runtimes = new HashMap<>();
    /** When each DIGEST went from one address to another: "from>to" to virtual millis. */
    private final Map<String, List<Long>> digests = new java.util.concurrent.ConcurrentHashMap<>();

    @BeforeEach
    void wire() {
        network.filter(null, null, new LinkFilter() {
            @Override
            public Verdict decide(LinkFrame frame) {
                if ("DIGEST".equals(String.valueOf(frame.kind()))) {
                    digests.computeIfAbsent(frame.from() + ">" + frame.to(), k -> new CopyOnWriteArrayList<>())
                            .add(time.monoMillis());
                }
                return Verdict.pass();
            }
        });
    }

    @AfterEach
    void tearDown() {
        nodes.forEach(PeerNode::close);
    }

    private PeerNode node(String name, boolean listening, PeerIdentity identity, TimeSource view, String... seeds)
            throws IOException {
        PeerNode node = PeerNode.builder(identity).clock(view).time(view).randomSeed(name.hashCode()).build();
        if (listening) {
            node.listen(network.register(name), name);
        } else {
            node.transport(network.register(name)); // dial-only: nobody can dial it back
        }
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

    private List<Long> digestsSince(String from, String to, long since) {
        return digests.getOrDefault(from + ">" + to, List.of()).stream().filter(t -> t >= since).toList();
    }

    @Test
    void aRestartedSeedAsksItsDialOnlyMemberSoonAfterItsLinkIsBack() throws Exception {
        restartAndMeasure(Duration.ZERO);
    }

    /** The owner's PWS takes about 26 s to start: the members' dials are refused meanwhile and back off. */
    @Test
    void aSeedDownForHalfAMinuteAsksItsDialOnlyMemberSoonAfterItsLinkIsBack() throws Exception {
        restartAndMeasure(Duration.ofSeconds(26));
    }

    private void restartAndMeasure(Duration down) throws Exception {
        PeerIdentity seedIdentity = PeerIdentity.generate();
        PeerNode seed = node("c", true, seedIdentity, time);
        PeerNode observer = node("o", true, PeerIdentity.generate(), time, "c");
        PeerNode resident = node("r", false, PeerIdentity.generate(), time, "c");
        assertThat(until(Duration.ofSeconds(60), Duration.ofMillis(100), () -> sees("c", observer)
                && sees("c", resident) && sees("o", resident) && sees("r", seed))).isNotNegative();
        time.advance(Duration.ofMinutes(3)); // settled and idle: the seed's rounds have backed off

        // The seed restarts under the same identity and address; the observer and the resident stay up.
        seed.close();
        nodes.remove(seed);
        time.advance(down);
        long restarted = time.monoMillis();
        PeerNode again = node("c", true, seedIdentity, time);
        long back = until(Duration.ofMinutes(2), Duration.ofMillis(100),
                () -> sees("c", resident));
        assertThat(back).as("the restarted seed takes the resident back").isNotNegative();
        long inView = time.monoMillis();
        long asked = until(Duration.ofSeconds(30), Duration.ofMillis(100),
                () -> !digestsSince("c", "r", restarted).isEmpty());
        System.out.printf("[dial-only catch-up, down " + down.toSeconds() + " s] the restarted seed held the resident %d ms after its restart and asked"
                + " it %d ms after that (DIGESTs c>r since the restart: %s)%n", inView - restarted, asked,
                digestsSince("c", "r", restarted));
        assertThat(asked).as("the restarted seed asks the dial-only member for what it holds").isNotNegative();
        assertThat(asked).as("within a few seconds, not whenever a random partner choice lands on it")
                .isLessThan(Duration.ofSeconds(5).toMillis());
    }
}
