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
package ai.badmonkey.agentspaces.content;

import ai.badmonkey.agentspaces.agent.content.Manifest;
import ai.badmonkey.agentspaces.api.ad.CapabilityAdvertisement;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.capabilities.runtime.CapabilityPipes;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.content.tree.MemoryTreeStore;
import ai.badmonkey.agentspaces.content.tree.NodeFixtures;
import ai.badmonkey.agentspaces.content.tree.SourceRanking;
import ai.badmonkey.agentspaces.content.tree.TreeFetch;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.blocks.BlockExchange;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.test.LinkFilter;
import ai.badmonkey.agentspaces.test.LinkFrame;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.TestClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongPredicate;
import java.util.function.LongUnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The piece fetch over a slowed link (srad/authorization.md §10.27.2, the core fix of 2026-12-13).
 * A holder on a loaded machine answers every want, but its answers queue behind a narrow link and it
 * goes quiet for seconds at a time. The fetch must not time out answers that are only queued, must not
 * drop a root's only source, and must not ask a source for more than it delivers in a few seconds;
 * and a source that truly stops must still be noticed. Everything runs on the simulated network and
 * the fleet clock, with no sleeps: a {@link Throttle} on the holder's link serialises its content
 * frames at a rate that follows the clock, so a frame waits behind the bytes queued before it, as
 * answers do behind a full send buffer.
 *
 * <p>The scheduler before the fix timed a request from its send: a window of 32 one-MiB ranges
 * queued behind a link that pauses for 9 s timed out at the 10 s floor, was asked again (the holder
 * served 1.5 to 2.25 times the layer), and the only source was dropped for 60 s; behind a link that
 * pauses for 12 s the fetch did not finish in five minutes.
 */
class ContentSlowLinkTest {

    private static final int MIB = 1 << 20;
    private static final int KIB = 1 << 10;
    private static final long STEP_MILLIS = 100;

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final CborCodec codec = CborCodec.defaultCodec();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final List<Content> contents = new ArrayList<>();
    private final List<Throttle> throttles = new ArrayList<>();

    private record Member(PeerNode node, Content content, MemoryTreeStore trees) {
    }

    private final Map<PeerId, CapabilityAdvertisement> ads = new ConcurrentHashMap<>();

    /**
     * A narrow link for content frames. Each content frame waits behind the bytes queued before it and
     * then takes its own size over the rate the link has when it starts; nothing starts while the link
     * is paused (a loaded holder that gets no CPU). Frames are held under their own gate and released
     * on the step their time comes, so {@link #stop} loses the queue as well as every later frame, as
     * a holder that has hung while it stays in the group. Other frames (membership, gossip) pass.
     */
    private final class Throttle implements LinkFilter {
        private final LongUnaryOperator bytesPerSecond;
        private final LongPredicate paused;
        private final long createdMillis = clock.millis();
        private final String name = "throttle-" + throttles.size();
        private final Deque<Object[]> queue = new ArrayDeque<>(); // {due millis, gate, bytes}
        /** Content bytes this link has delivered. */
        private long delivered;
        private double freeAtMillis;
        private long frames;
        private boolean stopped;

        Throttle(LongUnaryOperator bytesPerSecond, LongPredicate paused) {
            this.bytesPerSecond = bytesPerSecond;
            this.paused = paused;
            throttles.add(this);
        }

        @Override
        public synchronized Verdict decide(LinkFrame frame) {
            if (!"PIPE_DATA".equals(frame.kind())) {
                return Verdict.pass();
            }
            if (stopped) {
                return Verdict.drop();
            }
            double start = Math.max(freeAtMillis, clock.millis());
            while (paused.test((long) start - createdMillis)) {
                start += 10;
            }
            freeAtMillis = start + frame.bytes().length * 1000.0 / bytesPerSecond.applyAsLong((long) start - createdMillis);
            String gate = name + "-" + frames++;
            queue.addLast(new Object[]{(long) Math.ceil(freeAtMillis), gate, (long) frame.bytes().length});
            return Verdict.hold(gate);
        }

        /** Delivers the frames whose time has come. */
        void release() {
            List<String> due = new ArrayList<>();
            synchronized (this) {
                while (!queue.isEmpty() && (long) queue.peekFirst()[0] <= clock.millis()) {
                    Object[] head = queue.pollFirst();
                    due.add((String) head[1]);
                    delivered += (long) head[2];
                }
            }
            for (String gate : due) {
                network.releaseGate(gate, SimNetwork.Order.FIFO, 0); // outside the lock: delivery runs inline
            }
        }

        /** Content bytes delivered so far, frames and all. */
        synchronized long delivered() {
            return delivered;
        }

        /** The holder stops: what is queued is lost and nothing more is sent. */
        synchronized void stop() {
            stopped = true;
            queue.clear();
        }

        /** The holder answers again. */
        synchronized void resume() {
            stopped = false;
            freeAtMillis = clock.millis();
        }
    }

    private Throttle throttle(String from, String to, LongUnaryOperator bytesPerSecond, LongPredicate paused) {
        Throttle t = new Throttle(bytesPerSecond, paused);
        network.filter(from, to, t);
        return t;
    }

    private Throttle steady(String from, String to, long bytesPerSecond) {
        return throttle(from, to, t -> bytesPerSecond, t -> false);
    }

    @AfterEach
    void tearDown() {
        contents.forEach(Content::close);
        nodes.forEach(PeerNode::close);
    }

    private static GroupAdvertisement group(String id) {
        return new GroupAdvertisement("aspace://" + id, PeerIdentity.generate().peerId(), GroupId.of(id),
                Instant.EPOCH, Duration.ofDays(1), id, GroupAdvertisement.MembershipPolicy.OPEN,
                ConflictStrategyType.LEASE_RACE, new GroupAdvertisement.GossipParameters(3, Duration.ofSeconds(1)));
    }

    private Member member(GroupAdvertisement ad, String address, String... seeds) throws IOException {
        PeerIdentity identity = PeerIdentity.generate();
        PeerNode node = PeerNode.builder(identity).clock(clock).randomSeed(address.hashCode()).build();
        node.listen(network.register(address), address);
        List<PeerAdvertisement.Endpoint> endpoints = new ArrayList<>();
        for (String seed : seeds) {
            endpoints.add(new PeerAdvertisement.Endpoint("mem", seed, 0));
        }
        GroupRuntime runtime = node.joinGroup(ad, GroupMembership.Config.defaults(), endpoints);
        BlockExchange blocks = new BlockExchange(runtime, codec, clock, 0, BlockExchange.DEFAULT_MAX_BLOCK_BYTES);
        ReplicatedSpace space = ReplicatedSpace.builder(runtime, "content", identity, "content")
                .clock(clock).settleWindow(Duration.ZERO).blocks(blocks).build();
        MemoryTreeStore trees = new MemoryTreeStore();
        Content content = Content.builder(new CapabilityPipes(runtime, codec), runtime, space, identity.peerId())
                .codec(codec).clock(clock).store(new MemoryPieceStore(clock, 0)).blocks(blocks)
                .random(new Random(address.hashCode())).treeStore(trees)
                .advertisements(peer -> Optional.ofNullable(ads.get(peer))).build();
        ads.put(identity.peerId(), content.describe(ad.group()));
        runtime.onTick(content::tick);
        content.start();
        nodes.add(node);
        contents.add(content);
        return new Member(node, content, trees);
    }

    /** One step of the fleet: every node ticks, the clock moves on, and content frames whose time came arrive. */
    private void step() {
        for (PeerNode node : nodes) {
            node.tick();
        }
        clock.advance(Duration.ofMillis(STEP_MILLIS));
        for (Throttle t : List.copyOf(throttles)) {
            t.release();
        }
    }

    private void steps(long millis) {
        for (long t = 0; t < millis; t += STEP_MILLIS) {
            step();
        }
    }

    /** Steps until the fetch completes or the span runs out; the virtual milliseconds it took. */
    private long runUntilComplete(Fetch fetch, long maxMillis) {
        long started = clock.millis();
        while (!fetch.complete() && clock.millis() - started < maxMillis) {
            step();
        }
        return clock.millis() - started;
    }

    /** Steps until the tree fetch completes or the span runs out; the virtual milliseconds it took. */
    private long runUntilComplete(TreeFetch fetch, long maxMillis) {
        long started = clock.millis();
        while (!fetch.complete() && clock.millis() - started < maxMillis) {
            step();
        }
        return clock.millis() - started;
    }

    private static Manifest publish(Member holder, long length, int pieceSize, long seed) {
        byte[] data = new byte[(int) length];
        new Random(seed).nextBytes(data);
        return holder.content().publish(data, PublishOptions.defaults().withPieceSize(pieceSize));
    }

    private static long timeouts(Fetch fetch) {
        return ((FetchSession) fetch).timeouts();
    }

    private static boolean dropNoted(Fetch fetch, PeerNode source) {
        return fetch.trace().stream().anyMatch(l -> l.contains(source.peerId().display()) && l.contains("dropped"));
    }

    @Test
    @Timeout(180)
    void aSlowButSteadyOnlySourceIsNeitherTimedOutNorDroppedAndServesTheLayerOnce() throws Exception {
        GroupAdvertisement ad = group("zSlowOnly");
        Member a = member(ad, "a");
        Member b = member(ad, "b", "a");
        steps(6_000);
        long layer = 32L * MIB;
        Manifest manifest = publish(a, layer, MIB, 1);
        // a loaded holder: 2 MiB/s for 3 s, then nothing for 9 s, over and over (512 KiB/s on average);
        // it never goes quiet for the 10 s floor, so every request is answered
        throttle("a", "b", t -> 2 * MIB, t -> t % 12_000 >= 3_000);
        long servedBefore = a.content().stats().bytesServed();

        Fetch fetch = b.content().fetch(manifest.root());
        long took = runUntilComplete(fetch, 240_000);

        double ratio = (double) (a.content().stats().bytesServed() - servedBefore) / layer;
        long ideal = layer * 1000 / (512 * KIB);
        System.out.printf("slow but steady only source: complete=%s in %d ms (the link's average allows %d ms);"
                + " served %.2fx; %d timeouts%n", fetch.complete(), took, ideal, ratio, timeouts(fetch));
        assertThat(fetch.complete()).as(fetch.trace().toString()).isTrue();
        assertThat(timeouts(fetch)).as("a source that keeps delivering is never timed out; " + fetch.trace()).isZero();
        assertThat(dropNoted(fetch, a.node())).as(fetch.trace().toString()).isFalse();
        assertThat(ratio).as("bytes served over the layer").isLessThanOrEqualTo(1.05);
        assertThat(took).as("near the link's own time").isLessThanOrEqualTo(ideal * 3 / 2);
    }

    @Test
    @Timeout(180)
    void anOnlySourceThatGoesQuietPastTheFloorIsKeptAndTheLayerArrives() throws Exception {
        GroupAdvertisement ad = group("zQuietOnly");
        Member a = member(ad, "a");
        Member b = member(ad, "b", "a");
        steps(6_000);
        long layer = 32L * MIB;
        Manifest manifest = publish(a, layer, MIB, 2);
        // worse: 2 MiB/s for 3 s, then nothing for 12 s, past the 10 s floor (the §10.27.2 reproduction's shape)
        throttle("a", "b", t -> 2 * MIB, t -> t % 15_000 >= 3_000);
        long servedBefore = a.content().stats().bytesServed();

        Fetch fetch = b.content().fetch(manifest.root());
        long took = runUntilComplete(fetch, 240_000);

        double ratio = (double) (a.content().stats().bytesServed() - servedBefore) / layer;
        long ideal = layer * 1000 / (2 * MIB / 5);
        System.out.printf("only source quiet past the floor: complete=%s in %d ms (the link's average allows %d ms);"
                        + " served %.2fx; %d timeouts, %d late answers kept%n", fetch.complete(), took, ideal, ratio,
                timeouts(fetch), ((FetchSession) fetch).lateAnswers());
        assertThat(fetch.complete()).as(fetch.trace().toString()).isTrue();
        assertThat(dropNoted(fetch, a.node())).as("the only source is never dropped; " + fetch.trace()).isFalse();
        assertThat(ratio).as("bytes served over the layer").isLessThanOrEqualTo(1.3);
        assertThat(took).isLessThanOrEqualTo(ideal * 2);
    }

    @Test
    @Timeout(180)
    void anOnlySourceThatStopsIsDetectedAndKeptSoTheFetchResumesWhenItDoes() throws Exception {
        GroupAdvertisement ad = group("zStopOnly");
        Member a = member(ad, "a");
        Member b = member(ad, "b", "a");
        steps(6_000);
        long layer = 8L * MIB;
        Manifest manifest = publish(a, layer, 256 * KIB, 3);
        long rate = 200 * KIB;
        Throttle link = steady("a", "b", rate);

        Fetch fetch = b.content().fetch(manifest.root());
        int half = manifest.pieces() / 2;
        long started = clock.millis();
        while (fetch.progress().piecesVerified() < half && clock.millis() - started < 120_000) {
            step();
        }
        assertThat(fetch.progress().piecesVerified()).isGreaterThanOrEqualTo(half);
        link.stop();
        long stopped = clock.millis();
        while (!fetch.progress().waiting() && clock.millis() - stopped < 120_000) {
            step();
        }
        long detected = clock.millis() - stopped;
        List<String> trace = fetch.trace();
        System.out.printf("stopped only source: reported waiting %d ms after it went silent; %s%n",
                detected, trace.subList(Math.max(0, trace.size() - 2), trace.size()));
        assertThat(fetch.progress().waiting()).as("a silent only source is reported; " + trace).isTrue();
        assertThat(detected).as("within the timeout allowance").isLessThanOrEqualTo(60_000);
        assertThat(fetch.complete()).isFalse();

        link.resume();
        long remaining = layer - fetch.progress().bytesReceived();
        long took = runUntilComplete(fetch, 180_000);
        System.out.printf("stopped only source: complete %d ms after it resumed (%d bytes left take %d ms on the link)%n",
                took, remaining, remaining * 1000 / rate);
        assertThat(fetch.complete()).as(fetch.trace().toString()).isTrue();
        assertThat(took).as("the only source was kept and asked again within the floor, not dropped for "
                + SourceRanking.SOURCE_DROP_MILLIS + " ms").isLessThanOrEqualTo(remaining * 1000 / rate + 20_000);
    }

    @Test
    @Timeout(180)
    void withTwoSourcesTheFastOneCarriesMostBytes() throws Exception {
        GroupAdvertisement ad = group("zFastSlow");
        Member a = member(ad, "a");
        Member c = member(ad, "c", "a");
        Member b = member(ad, "b", "a");
        steps(6_000);
        long layer = 32L * MIB;
        Manifest manifest = publish(a, layer, MIB, 4);
        Fetch seed = c.content().fetch(manifest.root());
        assertThat(runUntilComplete(seed, 60_000)).isLessThan(60_000);
        steps(6_000); // c's holding reaches b
        // the fast holder is loaded (2 MiB/s in 3 s bursts every 12 s, 512 KiB/s on average); the slow one is steady
        throttle("a", "b", t -> 2 * MIB, t -> t % 12_000 >= 3_000);
        steady("c", "b", 64 * KIB);
        long aBefore = a.content().stats().bytesServed();
        long cBefore = c.content().stats().bytesServed();

        Fetch fetch = b.content().fetch(manifest.root());
        long took = runUntilComplete(fetch, 240_000);

        long fromA = a.content().stats().bytesServed() - aBefore;
        long fromC = c.content().stats().bytesServed() - cBefore;
        double ratio = (double) (fromA + fromC) / layer;
        long fastIdeal = layer * 1000 / (512 * KIB);
        System.out.printf("fast and slow: complete=%s in %d ms (the fast link alone %d ms); fast served %d, slow %d"
                        + " (%.2fx in all); verified by source %s%n", fetch.complete(), took, fastIdeal, fromA, fromC, ratio,
                fetch.progress().bytesBySource());
        assertThat(fetch.complete()).as(fetch.trace().toString()).isTrue();
        assertThat(fetch.progress().bytesBySource().get(a.node().peerId()))
                .as("the fast source carries most of the layer").isGreaterThanOrEqualTo(layer * 8 / 10);
        assertThat(dropNoted(fetch, a.node())).as(fetch.trace().toString()).isFalse();
        assertThat(ratio).as("bytes served over the layer (the endgame asks both for the last pieces)").isLessThanOrEqualTo(1.25);
        assertThat(took).isLessThanOrEqualTo(fastIdeal * 3 / 2);
    }

    @Test
    @Timeout(180)
    void aSourceThatStopsBesideASteadyOneIsDroppedAndTheFetchMovesOn() throws Exception {
        GroupAdvertisement ad = group("zStopBeside");
        Member a = member(ad, "a");
        Member c = member(ad, "c", "a");
        Member b = member(ad, "b", "a");
        steps(6_000);
        long layer = 8L * MIB;
        Manifest manifest = publish(a, layer, 256 * KIB, 5);
        Fetch seed = c.content().fetch(manifest.root());
        assertThat(runUntilComplete(seed, 60_000)).isLessThan(60_000);
        steps(6_000);
        long rate = 200 * KIB;
        steady("a", "b", rate);
        steady("c", "b", rate).stop(); // c holds the layer but has hung
        long servedBefore = a.content().stats().bytesServed();

        Fetch fetch = b.content().fetch(manifest.root());
        long took = runUntilComplete(fetch, 180_000);

        double ratio = (double) (a.content().stats().bytesServed() - servedBefore) / layer;
        System.out.printf("stopped source beside a steady one: complete=%s in %d ms (the steady link alone %d ms);"
                + " steady served %.2fx%n", fetch.complete(), took, layer * 1000 / rate, ratio);
        assertThat(fetch.complete()).as(fetch.trace().toString()).isTrue();
        assertThat(dropNoted(fetch, c.node())).as("the silent source is dropped; " + fetch.trace()).isTrue();
        assertThat(dropNoted(fetch, a.node())).as("the steady one is not; " + fetch.trace()).isFalse();
        assertThat(took).as("moves on within the link's time plus the detection")
                .isLessThanOrEqualTo(layer * 1000 / rate + 40_000);
        assertThat(ratio).isLessThanOrEqualTo(1.10);
    }

    private void kill(Member m) {
        nodes.remove(m.node());
        contents.remove(m.content());
        m.content().close();
        m.node().close();
    }

    @Test
    @Timeout(180)
    void aSlowTreeHolderThatDiesPartWayIsNotShippedTwice() throws Exception {
        GroupAdvertisement ad = group("zTreeSlow");
        Member a = member(ad, "a");
        Member b = member(ad, "b", "a");
        Member c = member(ad, "c", "a");
        Member d = member(ad, "d", "a");
        steps(6_000);
        // two subtrees of 16 MiB under the root (256 leaves of 128 KiB): one walk per holder, each walk several NODES
        NodeFixtures.Tree tree = NodeFixtures.tree(41, 8, 2, 128 * KIB);
        for (Member holder : List.of(a, b, c)) {
            holder.trees().putAll(tree);
            holder.content().holdTree(tree.root());
        }
        steps(6_000); // the holdings reach d
        // every holder is behind a 2 MiB/s link: the first NODES of a walk (up to 4 MiB) arrives about 2 s after
        // the walk was sent, past the endgame's 1 s, though each holder delivers steadily; a dies part way
        Throttle fromA = steady("a", "d", 2 * MIB);
        Throttle fromB = steady("b", "d", 2 * MIB);
        Throttle fromC = steady("c", "d", 2 * MIB);

        TreeFetch fetch = d.content().fetchTree(tree.root(), List.of(), FetchOptions.defaults().prefer(a.node().peerId()));
        long quarter = tree.bytes() / 4;
        long started = clock.millis();
        while (!fetch.complete() && fetch.progress().bytesBySource().getOrDefault(a.node().peerId(), 0L) < quarter
                && clock.millis() - started < 60_000) {
            step();
        }
        long fromAAtDeath = fetch.progress().bytesBySource().getOrDefault(a.node().peerId(), 0L);
        boolean diedPartWay = !fetch.complete();
        if (diedPartWay) {
            fromA.stop(); // what a still had queued is lost with it
            kill(a);
        }
        runUntilComplete(fetch, 120_000);
        long delivered = fromA.delivered() + fromB.delivered() + fromC.delivered();
        double ratio = (double) delivered / tree.bytes();
        TreeFetch.Progress p = fetch.progress();
        System.out.printf("slow tree holder dying part way: complete=%s in %d ms; a delivered %d of %d bytes before it %s;"
                        + " the holders put %d content bytes on d's links (%.2fx the tree); %d received; %d requests%n",
                fetch.complete(), clock.millis() - started, fromAAtDeath, tree.bytes(),
                diedPartWay ? "died" : "could die (the fetch was done)", delivered, ratio, p.bytesReceived(), p.requestsSent());
        fetch.trace().stream().filter(l -> l.contains("endgame") || l.contains("probe"))
                .forEach(l -> System.out.println("  trace: " + l));
        assertThat(fetch.complete()).as(fetch.trace().toString()).isTrue();
        assertThat(d.trees().complete(tree.root())).isTrue();
        assertThat(diedPartWay).as("a dies part way; " + fetch.trace()).isTrue();
        assertThat(ratio).as("a slow holder's walk is not shipped twice; " + fetch.trace()).isLessThanOrEqualTo(1.1);
    }
}
