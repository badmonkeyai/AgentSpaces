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
package ai.badmonkey.agentspaces.observability;

import ai.badmonkey.agentspaces.agent.AgentBinder;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.observation.AgentSpacesInstrumentation;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.test.SimNetwork;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;

/** Peers on one in-memory network, each with a "work" space and a binder (after AgentBinderFleetTest). */
final class Fleet implements AutoCloseable {

    record Peer(PeerNode node, PeerIdentity identity, GroupRuntime runtime, ReplicatedSpace work, AgentBinder binder) {
    }

    private final SimNetwork network = new SimNetwork();
    private final List<Peer> peers = new ArrayList<>();
    private final String founding;

    Fleet(String founding) {
        this.founding = founding;
    }

    Peer peer(String address, String seedAddress, AgentSpacesInstrumentation instrumentation) throws IOException {
        PeerIdentity identity = PeerIdentity.generate();
        PeerNode node = PeerNode.builder(identity).randomSeed(peers.size() + 1).build();
        node.listen(network.register(address), address);
        List<PeerAdvertisement.Endpoint> seeds = seedAddress == null ? List.of()
                : List.of(new PeerAdvertisement.Endpoint("mem", seedAddress, 0));
        GroupRuntime runtime = node.joinGroup(group(),
                new GroupMembership.Config(Duration.ofSeconds(30), Duration.ofSeconds(2), 2), seeds);
        ReplicatedSpace work = ReplicatedSpace.builder(runtime, "work", identity, "host")
                .settleWindow(Duration.ofMillis(150)).build();
        AgentBinder binder = new AgentBinder(identity, runtime.id(), null, InstantSource.system());
        binder.instrumentation(instrumentation);
        binder.space("work", work);
        node.startTicking(Duration.ofMillis(250));
        Peer peer = new Peer(node, identity, runtime, work, binder);
        peers.add(peer);
        return peer;
    }

    void awaitMembers() throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline && !allKnowEachOther()) {
            Thread.sleep(50);
        }
    }

    private boolean allKnowEachOther() {
        for (Peer a : peers) {
            for (Peer b : peers) {
                if (a != b && a.runtime().membership().member(b.identity().peerId()).isEmpty()) {
                    return false;
                }
            }
        }
        return true;
    }

    private GroupAdvertisement group() {
        GroupId groupId = GroupId.fromFounding(founding.getBytes(StandardCharsets.UTF_8));
        return new GroupAdvertisement("aspace://" + groupId.value(), PeerIdentity.generate().peerId(), groupId,
                Instant.EPOCH, Duration.ofDays(365), founding, GroupAdvertisement.MembershipPolicy.OPEN,
                ConflictStrategyType.LEASE_RACE, GroupAdvertisement.GossipParameters.defaults());
    }

    @Override
    public void close() {
        for (Peer peer : peers) {
            peer.binder().close();
            peer.work().close();
            peer.node().close();
        }
    }
}
