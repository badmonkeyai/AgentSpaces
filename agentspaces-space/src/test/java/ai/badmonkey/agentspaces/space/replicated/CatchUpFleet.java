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
import ai.badmonkey.agentspaces.api.space.ReplicaState;
import ai.badmonkey.agentspaces.api.space.ReplicaStatus;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.VirtualTime;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;

/**
 * The fleet of the caught-up tests (srad/replica-caught-up.md §7): members on one {@link SimNetwork} under one
 * {@link VirtualTime}, each ticked by hand on the test's thread, so every run is the same run. The fabric delivers on
 * the sender's thread, so an audit and its fetches nest inside the call that opens the round; the tests run on a thread
 * with a deep stack ({@link #deep}).
 */
final class CatchUpFleet implements AutoCloseable {

    static final Duration TICK = Duration.ofMillis(250);
    static final Lease HOUR = Lease.of(Duration.ofHours(1));
    static final String SPACE = "tasks";

    final VirtualTime clock;
    final SimNetwork network = new SimNetwork();
    final GroupAdvertisement groupAd;
    final Map<String, Node> nodes = new LinkedHashMap<>();
    private final List<AutoCloseable> closing = new ArrayList<>();

    record Node(String name, PeerIdentity identity, PeerNode node, GroupRuntime runtime) {
        ai.badmonkey.agentspaces.common.id.PeerId id() {
            return identity.peerId();
        }

        boolean sees(Node other) {
            return runtime.membership().member(other.id()).isPresent();
        }

        int viewSize() {
            int n = 0;
            for (GroupMembership.Member m : runtime.membership().allMembers()) {
                if (!m.id().equals(id())) {
                    n++;
                }
            }
            return n;
        }
    }

    /** One transition a space published, with what it held then. */
    record Seen(ReplicaState state, ReplicaStatus status, long atMillis, Set<String> live) {
        int count() {
            return live.size();
        }
    }

    CatchUpFleet(String name) {
        this(name, VirtualTime.startingAt(Instant.parse("2026-12-16T00:00:00Z")), null);
    }

    private CatchUpFleet(String name, VirtualTime clock, GroupAdvertisement groupAd) {
        this.clock = clock;
        this.network.clock(clock);
        this.groupAd = groupAd != null ? groupAd : new GroupAdvertisement("aspace://z" + name,
                PeerIdentity.generate().peerId(), GroupId.of("z" + name), Instant.EPOCH, Duration.ofDays(1), name,
                GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
                GroupAdvertisement.GossipParameters.defaults());
    }

    /** A fleet of the same group and clock on a fabric of its own: a member there reaches nobody here. */
    CatchUpFleet isolated() {
        return new CatchUpFleet(null, clock, groupAd);
    }

    Node node(String name, String... seeds) throws IOException {
        return node(name, PeerIdentity.generate(), b -> b, seeds);
    }

    Node node(String name, UnaryOperator<PeerNode.Builder> config, String... seeds) throws IOException {
        return node(name, PeerIdentity.generate(), config, seeds);
    }

    Node node(String name, PeerIdentity identity, UnaryOperator<PeerNode.Builder> config, String... seeds)
            throws IOException {
        PeerNode node = config.apply(PeerNode.builder(identity).clock(clock).randomSeed(name.hashCode())).build();
        node.listen(network.register(name), name);
        List<PeerAdvertisement.Endpoint> endpoints = new ArrayList<>();
        for (String seed : seeds) {
            endpoints.add(new PeerAdvertisement.Endpoint("mem", seed, 0));
        }
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), endpoints);
        Node n = new Node(name, identity, node, runtime);
        nodes.put(name, n);
        return n;
    }

    ReplicatedSpace space(Node n) {
        return space(n, b -> b);
    }

    ReplicatedSpace space(Node n, UnaryOperator<ReplicatedSpace.Builder> config) {
        return space(n, SPACE, config);
    }

    ReplicatedSpace space(Node n, String name, UnaryOperator<ReplicatedSpace.Builder> config) {
        ReplicatedSpace space = config.apply(ReplicatedSpace.builder(n.runtime(), name, n.identity(), "worker")
                .clock(clock).settleWindow(Duration.ZERO)).build();
        closing.add(space);
        return space;
    }

    /** Stops a member as a crash does: its node closes and it is gone from the fabric's point of view. */
    void stop(String name) {
        Node n = nodes.remove(name);
        if (n != null) {
            n.node().close();
        }
    }

    void tick() {
        for (Node n : List.copyOf(nodes.values())) {
            n.node().tick();
        }
        clock.advance(TICK);
        network.pump();
    }

    void tick(int ticks) {
        for (int i = 0; i < ticks; i++) {
            tick();
        }
    }

    void run(Duration span) {
        tick((int) (span.toMillis() / TICK.toMillis()));
    }

    /** Ticks until the condition holds, at most {@code max}; answers the time it took, or -1. */
    long until(Duration max, BooleanSupplier condition) {
        long start = clock.millis();
        while (!condition.getAsBoolean()) {
            if (clock.millis() - start > max.toMillis()) {
                return -1;
            }
            tick();
        }
        return clock.millis() - start;
    }

    /** Records every transition a space publishes, with the entries it held when the listener ran. */
    List<Seen> watch(ReplicatedSpace space) {
        List<Seen> seen = new CopyOnWriteArrayList<>();
        space.onReplicaState(state -> seen.add(new Seen(state, space.replicaStatus(), clock.millis(), live(space))));
        return seen;
    }

    static Set<String> live(Space space) {
        Set<String> topics = new HashSet<>();
        for (TaskEntry task : space.readAll(Template.of(TaskEntry.class), 1_000_000)) {
            topics.add(task.topic());
        }
        return topics;
    }

    static void write(Space space, String prefix, int count, Lease lease) {
        for (int i = 0; i < count; i++) {
            space.write(new TaskEntry(prefix + i, i), lease);
        }
    }

    @Override
    public void close() {
        for (AutoCloseable c : closing) {
            try {
                c.close();
            } catch (Exception ignored) {
                // closing a space whose node is gone
            }
        }
        for (Node n : nodes.values()) {
            n.node().close();
        }
    }

    @FunctionalInterface
    interface Body {
        void run() throws Exception;
    }

    /** Runs a test body on a thread with a deep stack: the fabric nests every exchange of an audit in its opener. */
    static void deep(Body body) throws Exception {
        AtomicReference<Throwable> failed = new AtomicReference<>();
        Thread thread = new Thread(null, () -> {
            try {
                body.run();
            } catch (Throwable t) {
                failed.set(t);
            }
        }, "catch-up-deep", 1L << 30);
        thread.start();
        thread.join();
        if (failed.get() instanceof Exception e) {
            throw e;
        }
        if (failed.get() instanceof Error e) {
            throw e;
        }
    }
}
