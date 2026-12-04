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
import ai.badmonkey.agentspaces.api.space.SpaceEvent;
import ai.badmonkey.agentspaces.api.space.SpaceListener;
import ai.badmonkey.agentspaces.api.space.Subscription;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.VirtualTime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A closed subscription lets go of its listener at once (srad/card-deployer.md CDP-F-20, phase 0 of 2026-12-01).
 * Before, {@code close()} only marked it closed and the space dropped it at its next event, so on a quiet space every
 * closed subscription kept its listener, and whatever the listener held, reachable: in one long-lived JVM that
 * deploys and undeploys agents, every undeployed agent.
 */
@Timeout(60)
class ClosedSubscriptionReleaseTest {

    private static final Duration TICK = Duration.ofMillis(250);
    private static final Lease HOUR = Lease.of(Duration.ofHours(1));

    private final SimNetwork network = new SimNetwork();
    private final VirtualTime time = VirtualTime.startingAt(Instant.parse("2026-12-01T00:00:00Z"));
    private final GroupId groupId = GroupId.of("zClosedSubscription");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zClosedSubscription",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "closed-subscription",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private final List<PeerNode> nodes = new ArrayList<>();

    @AfterEach
    void tearDown() {
        nodes.forEach(PeerNode::close);
    }

    private ReplicatedSpace space() throws IOException {
        PeerIdentity identity = PeerIdentity.generate();
        PeerNode node = PeerNode.builder(identity).time(time.unwatchedNode()).randomSeed(7).build();
        node.listen(network.register("solo"), "solo");
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(),
                List.<PeerAdvertisement.Endpoint>of());
        node.startTicking(TICK);
        nodes.add(node);
        return ReplicatedSpace.builder(runtime, "tasks", identity, "worker").settleWindow(Duration.ZERO).build();
    }

    /** A listener holding a payload, as an undeployed agent's listener holds the agent. */
    private static final class Holder implements SpaceListener<TaskEntry> {
        private final byte[] payload = new byte[64 * 1024];

        @Override
        public void onEvent(SpaceEvent<TaskEntry> event) {
            payload[0]++;
        }
    }

    private static WeakReference<Holder> subscribeAndClose(ReplicatedSpace space) {
        Holder holder = new Holder();
        Subscription sub = space.notify(Template.of(TaskEntry.class), holder, HOUR);
        sub.close();
        return new WeakReference<>(holder);
    }

    @Test
    void aClosedSubscriptionReleasesItsListenerWithNoFurtherEventInTheSpace() throws Exception {
        ReplicatedSpace space = space();
        WeakReference<Holder> released = subscribeAndClose(space);

        // No write, no take, no lapse: the space stays quiet, as a group's policy space does for hours.
        for (int i = 0; i < 40 && released.get() != null; i++) {
            System.gc();
            Thread.sleep(25);
        }
        assertThat(released.get()).as("the closed subscription's listener is collectable before any further event").isNull();
    }

    @Test
    void closingOneSubscriptionLeavesTheOthersDelivering() throws Exception {
        ReplicatedSpace space = space();
        AtomicInteger kept = new AtomicInteger();
        AtomicInteger dropped = new AtomicInteger();
        space.notify(Template.of(TaskEntry.class), event -> kept.incrementAndGet(), HOUR);
        Subscription gone = space.notify(Template.of(TaskEntry.class), event -> dropped.incrementAndGet(), HOUR);
        gone.close();
        gone.close();   // a second close is harmless

        space.write(new TaskEntry("after-close", 1), HOUR);
        time.advance(TICK);

        assertThat(kept.get()).isEqualTo(1);
        assertThat(dropped.get()).isZero();
    }
}
