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
package ai.badmonkey.agentspaces.pdt.refs;

import ai.badmonkey.agentspaces.agent.pdt.PRef;
import ai.badmonkey.agentspaces.api.ad.CapabilityAdvertisement;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Matchers;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.capabilities.runtime.CapabilityPipes;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.content.Content;
import ai.badmonkey.agentspaces.content.MemoryPieceStore;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.measure.SimWait;
import ai.badmonkey.agentspaces.measure.Wait;
import ai.badmonkey.agentspaces.pdt.NodeStore;
import ai.badmonkey.agentspaces.pdt.Pdt;
import ai.badmonkey.agentspaces.pdt.values.Codec;
import ai.badmonkey.agentspaces.peering.blocks.BlockExchange;
import ai.badmonkey.agentspaces.peering.blocks.MemoryBlockStore;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.test.OutsideWaitDriver;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.VirtualThreadsIdle;
import ai.badmonkey.agentspaces.test.VirtualTime;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * The sim fleet of the ref tests: the {@code newPeer}, {@code tickAll}, and
 * {@code runUntil} helper of {@code PdtSwarmTest}, with a second replicated
 * space per peer for the refs and a {@link Pdt} facade built before the content
 * swarm (so the swarm takes {@code pdt.treeStore()}) and attached after. Frames
 * travel inline. Every node runs its own loop on one {@link VirtualTime} (srad/agentspaces-event-loop.md EL-Q-TST-03):
 * a tick moves the time one period, each node runs what falls due in it as a task of that time, and the tick then
 * waits for the work that is no task of it (the swarm's frame handlers) to settle, so no tick sleeps and no wait
 * outruns a fetch.
 * Every node runs in {@code ChannelAuth.SESSION} (SESSION test fleets, ROBUSTNESS.md §10.10; ShareTest's
 * bridge test joined them, ROBUSTNESS.md §10.11).
 */
class RefFleet {

    /** Production scheduling by default; the old adapter remains an explicit comparison experiment. */
    final boolean eventLoop = !Boolean.getBoolean("pdt.legacyTicks");

    static final Codec<String> STR = Codec.of(String.class);
    static final Duration DEADLINE = Duration.ofSeconds(30);
    static final String REF_SPACE = "refs";

    final VirtualTime clock = VirtualTime.create();
    // the fabric's delays and spoiler holds run on the fleet clock (srad/spoiler-peers.md SP-N-02)
    final SimNetwork network = new SimNetwork().clock(clock);
    /** Work run after each {@link #tickAll} on the test thread, such as a spoiler script's time triggers. */
    final List<Runnable> afterTick = new java.util.concurrent.CopyOnWriteArrayList<>();
    final List<Peer> peers = new ArrayList<>();
    final CborCodec codec = CborCodec.defaultCodec();
    final GroupId groupId = GroupId.of("zPdtRefs");
    final GroupAdvertisement groupAd = new GroupAdvertisement(
            "aspace://zPdtRefs", PeerIdentity.generate().peerId(), groupId,
            java.time.Instant.EPOCH, Duration.ofDays(1), "content",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    final Map<PeerId, CapabilityAdvertisement> ads = new ConcurrentHashMap<>();
    final Set<String> dead = new HashSet<>();
    final java.util.concurrent.atomic.AtomicLong ticks = new java.util.concurrent.atomic.AtomicLong();
    /** The fleet time past which a {@link #call} fails; no call open, none. */
    private volatile long callLimitNanos = Long.MAX_VALUE;

    /** Moves the fleet's time while the test's thread waits on it in a blocking call (a linear swap, a loading read). */
    private final OutsideWaitDriver driver = OutsideWaitDriver.forCurrentThread(clock, () -> {
        settleHandlers();
        if (ownerWaiting()) {
            if (clock.monoNanos() >= callLimitNanos) {
                throw new AssertionError("a call waited past its limit of fleet time");
            }
            clock.advance(CALL_STEP);
            network.pump();
        }
    });

    private boolean ownerWaiting() {
        return driver.ownerWaiting();
    }

    record Peer(String name, PeerIdentity identity, PeerNode node, GroupRuntime runtime, ReplicatedSpace contentSpace,
                ReplicatedSpace refSpace, Content content, NodeStore store, Pdt pdt, java.util.concurrent.atomic.AtomicLong pdtTickNanos,
                java.util.concurrent.atomic.AtomicLong contentTickNanos) {
        PeerId id() {
            return node.peerId();
        }
    }

    /**
     * Per-peer choices; {@code store} reuses a node store, the shape of a restart over a durable store, and
     * {@code content} sets the swarm's options, such as its PDT feature level.
     */
    record Spec(Consumer<Pdt.Builder> pdt, Consumer<ReplicatedSpace.Builder> refSpace, NodeStore store,
                Consumer<Content.Builder> content) {
        static Spec defaults() {
            return new Spec(b -> { }, b -> { }, null, b -> { });
        }

        Spec pdt(Consumer<Pdt.Builder> value) {
            return new Spec(value, refSpace, store, content);
        }

        Spec refSpace(Consumer<ReplicatedSpace.Builder> value) {
            return new Spec(pdt, value, store, content);
        }

        Spec store(NodeStore value) {
            return new Spec(pdt, refSpace, value, content);
        }

        Spec content(Consumer<Content.Builder> value) {
            return new Spec(pdt, refSpace, store, value);
        }
    }

    void close() {
        driver.close();
        peers.forEach(p -> {
            if (!dead.contains(p.name())) {
                p.pdt().close();
                p.content().close();
                p.node().close();
            }
        });
    }

    /** Whether the fleet's members run the trie audit of annex I.6 ({@code wire.ae=2}); on, the node's default. */
    private boolean audit = true;

    /**
     * Sets whether the members created after this run the trie audit (srad/replication-by-entry.md phase 4). Off, a
     * fleet repairs by the text form of §5.3, whose answer carries the states in the map's order; on, a repair fetches
     * by id and an answer carries them in the order of annex I.6 (RE-I-06), newest first.
     */
    RefFleet audit(boolean on) {
        this.audit = on;
        return this;
    }

    Peer newPeer(String address, long seed, String... seedAddresses) throws IOException {
        return newPeer(address, seed, Spec.defaults(), seedAddresses);
    }

    Peer newPeer(String address, long seed, Spec spec, String... seedAddresses) throws IOException {
        PeerIdentity identity = PeerIdentity.generate();
        // SESSION test fleets (ROBUSTNESS.md §10.10): one signed SESSION_HELLO per connection, then a MAC per frame
        // (SPEC §5.6), where SIGNED spent most of the fleet's CPU on Ed25519 frame signatures; the fabric attests
        // nobody, so no frame travels bare (RefFleetSessionTest)
        PeerNode node = PeerNode.builder(identity).clock(clock).randomSeed(seed).channelAuth(PeerNode.ChannelAuth.SESSION)
                .audit(audit).build();
        node.startTicking(Duration.ofMillis(PERIOD_MILLIS)); // its own loop on the fleet's virtual time
        node.listen(network.register(address), address);
        List<PeerAdvertisement.Endpoint> seeds = new ArrayList<>();
        for (String s : seedAddresses) {
            seeds.add(new PeerAdvertisement.Endpoint("mem", s, 0));
        }
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), seeds);
        BlockExchange blocks = new BlockExchange(runtime, codec, clock, 0, BlockExchange.DEFAULT_MAX_BLOCK_BYTES);
        ReplicatedSpace contentSpace = ReplicatedSpace.builder(runtime, "content", identity, "content")
                .clock(clock).settleWindow(Duration.ZERO).blocks(blocks).build();
        ReplicatedSpace.Builder refBuilder = ReplicatedSpace.builder(runtime, REF_SPACE, identity, "refs")
                .clock(clock).settleWindow(Duration.ZERO);
        spec.refSpace().accept(refBuilder);
        ReplicatedSpace refSpace = refBuilder.build();
        NodeStore store = spec.store() != null ? spec.store() : new NodeStore(new MemoryBlockStore(), clock);
        Pdt.Builder pdtBuilder = Pdt.builder(refSpace).store(store).clock(clock).loadTimeout(DEADLINE)
                .collectEvery(Duration.ZERO);
        spec.pdt().accept(pdtBuilder);
        Pdt pdt = pdtBuilder.build();
        Content.Builder contentBuilder = Content.builder(new CapabilityPipes(runtime, codec), runtime, contentSpace, identity.peerId())
                .codec(codec).clock(clock).store(new MemoryPieceStore(clock, 0)).blocks(blocks).random(new Random(seed))
                .treeStore(pdt.treeStore()).advertisements(peer -> Optional.ofNullable(ads.get(peer)));
        spec.content().accept(contentBuilder);
        Content content = contentBuilder.build();
        ads.put(identity.peerId(), content.describe(groupId));
        java.util.concurrent.atomic.AtomicLong pdtTickNanos = new java.util.concurrent.atomic.AtomicLong();
        java.util.concurrent.atomic.AtomicLong contentTickNanos = new java.util.concurrent.atomic.AtomicLong();
        if (eventLoop) {
            content.joinLoop(runtime);
        } else runtime.onTick(() -> {
            long t = System.nanoTime();
            content.tick();
            contentTickNanos.addAndGet(System.nanoTime() - t);
        });
        content.start();
        pdt.attach(content).start();
        if (eventLoop) {
            pdt.joinLoop(runtime);
        } else runtime.onTick(() -> {
            long t = System.nanoTime();
            pdt.tick();
            pdtTickNanos.addAndGet(System.nanoTime() - t);
        });
        Peer peer = new Peer(address, identity, node, runtime, contentSpace, refSpace, content, store, pdt, pdtTickNanos, contentTickNanos);
        peers.add(peer);
        return peer;
    }

    void kill(Peer peer) {
        dead.add(peer.name());
        peer.pdt().close();
        peer.content().close();
        peer.node().close();
    }

    /**
     * One period of fleet time: every live node's loop runs what falls due in it (the onTick work of the swarm and the
     * facade once per period), then the frames a link delayed are delivered, then the work outside the time's tasks
     * settles (the swarm handles each frame on its own virtual thread).
     */
    void tickAll() {
        driver.rethrow();
        ticks.incrementAndGet();
        clock.advance(Duration.ofMillis(PERIOD_MILLIS));
        network.pump(); // frames a link delays are due on the fleet clock, never on the wall
        settleHandlers();
        for (Runnable r : afterTick) {
            r.run();
        }
    }

    /** The real-time bound of one settle: a handler that runs past it is left running, never failed here. */
    static final Duration SETTLE_BOUND = Duration.ofSeconds(2);

    /** Waits for the virtual threads outside the fleet time's tasks (frame handlers, fetch waiters) to settle. */
    void settleHandlers() {
        VirtualThreadsIdle.await(SETTLE_BOUND);
    }

    /** The step of the time the driver moves while the test's thread waits in a blocking call. */
    static final Duration CALL_STEP = Duration.ofMillis(10);

    /**
     * Runs a call that may wait on the fleet's time (a read that waits for a load, which ends at the load timeout) on
     * the test's thread, as the test called it before, and returns its value with the fleet time it took: while it
     * waits, the driver moves the time in {@link #CALL_STEP} steps and every node's loop runs what falls due on the way.
     *
     * @param limit the most fleet time the call may take before it is interrupted and fails
     * @param call  the call
     * @param <T>   its value
     * @return its value and the fleet time it took
     */
    <T> VirtualTime.Outcome<T> call(Duration limit, java.util.concurrent.Callable<T> call) {
        driver.rethrow();
        long started = clock.monoNanos();
        callLimitNanos = started + limit.toNanos();
        try {
            T value = call.call();
            return new VirtualTime.Outcome<>(value, Duration.ofNanos(clock.monoNanos() - started));
        } catch (Exception e) {
            driver.rethrow();
            throw new AssertionError("the call threw", e);
        } finally {
            callLimitNanos = Long.MAX_VALUE;
        }
    }

    /** A node's loop time in this fleet: the work its runs did ({@code LoopStats.busyNanos}). */
    static long loopBusyNanos(Peer peer) {
        return peer.node().loopStats().busyNanos();
    }

    /** One fleet tick's span of fleet clock: the gossip period a spoiler's ceilings count in. */
    static final long PERIOD_MILLIS = 250;

    /** One writer's operation per round of {@link #stepOnBarrier}. */
    @FunctionalInterface
    interface WriterStep {
        void step(int round) throws Exception;
    }

    /**
     * Steps writers on a barrier (srad/spoiler-peers.md §3.4.4, SP-T-01): each writer runs on its own thread, as
     * the concurrent writers of {@code ConcurrentHeadsTest} do, but does exactly one operation per round; when every
     * writer's operation of the round is done, the fleet ticks once. The scheduler then decides only the order of
     * the operations inside a round, never how many land between two ticks, so the fork shape no longer depends on
     * how long a writer's busy wait happened to sleep.
     *
     * @param writers the writers' operations
     * @param rounds  the rounds
     * @return the failures the writers raised, empty when none
     */
    List<Throwable> stepOnBarrier(List<WriterStep> writers, int rounds) throws InterruptedException {
        java.util.concurrent.Phaser phaser = new java.util.concurrent.Phaser(writers.size() + 1);
        List<Throwable> failures = new java.util.concurrent.CopyOnWriteArrayList<>();
        List<Thread> threads = new ArrayList<>();
        for (int w = 0; w < writers.size(); w++) {
            WriterStep step = writers.get(w);
            threads.add(Thread.ofVirtual().name("barrier-writer-" + w).start(() -> {
                for (int round = 0; round < rounds; round++) {
                    phaser.arriveAndAwaitAdvance(); // the round starts for every writer at once
                    try {
                        step.step(round);
                    } catch (Throwable t) {
                        failures.add(t);
                    }
                    phaser.arriveAndAwaitAdvance(); // every operation of the round is done
                }
                phaser.arriveAndDeregister();
            }));
        }
        for (int round = 0; round < rounds; round++) {
            phaser.arriveAndAwaitAdvance();
            phaser.arriveAndAwaitAdvance();
            tickAll();
        }
        phaser.arriveAndDeregister();
        for (Thread t : threads) {
            t.join();
        }
        return failures;
    }

    void settle(int ticks) {
        for (int i = 0; i < ticks; i++) {
            tickAll();
        }
    }

    /**
     * Ticks until the condition holds. Each tick settles before the next, so nothing sleeps; {@code max} stays the
     * real-time ceiling of a condition that never comes.
     */
    boolean runUntil(Duration max, BooleanSupplier until) throws InterruptedException {
        long deadline = System.nanoTime() + max.toNanos();
        while (!until.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            tickAll();
        }
        return true;
    }

    /**
     * {@link #runUntil(Duration, BooleanSupplier)} as a measured wait (srad/feature-measurements.md §3.5): it keeps the
     * wall ceiling and records the ticks, the fleet milliseconds and the tick rate beside it. The tick ceiling is left
     * open (FM-H-14).
     */
    boolean runUntil(String metric, Duration max, BooleanSupplier until) {
        SimWait.mixed(metric, Integer.MAX_VALUE, max, this::tickAll, clock::millis, until, Wait.with());
        return true;
    }

    /**
     * Ticks until the condition holds or the fleet clock has run the given time, so a wait sized to the swarm's own
     * timers ends at the same tick however loaded the host is.
     */
    boolean runFor(Duration fleetTime, BooleanSupplier until) throws InterruptedException {
        long deadline = clock.millis() + fleetTime.toMillis();
        while (!until.getAsBoolean()) {
            if (clock.millis() >= deadline) {
                return false;
            }
            tickAll();
        }
        return true;
    }

    /** Every live peer's store holds the root complete. */
    boolean allHold(String root) {
        for (Peer p : peers) {
            if (!dead.contains(p.name()) && !p.store().complete(root)) {
                return false;
            }
        }
        return true;
    }

    /** The live head entries of a name in a peer's ref space, as the space holds them. */
    static List<Space.Entry<PRef>> headEntries(Peer peer, String name) {
        return peer.refSpace().readAllEntries(Template.of(PRef.class).whereTag(PRef.NAME_TAG, Matchers.eq(name)), 1024);
    }

    static long bytesNotIn(NodeStore store, String root, String base) {
        Set<String> shared = base == null ? Set.of() : store.reachable(base);
        long total = 0;
        for (String cid : store.reachable(root)) {
            if (!shared.contains(cid)) {
                total += store.get(cid).orElseThrow().length;
            }
        }
        return total;
    }

    /** Writes a head for a value by hand, with the nodes not under {@code baseRoot} inline, as a forking writer would. */
    static PRef writeHead(Peer peer, String name, String kind, String root, String baseRoot, long seq, long size, Duration lease) {
        return writeHead(peer, name, kind, root, baseRoot, seq, size, lease, null);
    }

    /** As {@link #writeHead(Peer, String, String, String, String, long, long, Duration)}, with the given attrs. */
    static PRef writeHead(Peer peer, String name, String kind, String root, String baseRoot, long seq, long size,
                          Duration lease, java.util.Map<String, ?> attrs) {
        Set<String> shared = baseRoot == null ? Set.of() : peer.store().reachable(baseRoot);
        List<byte[]> nodes = new ArrayList<>();
        for (String cid : peer.store().reachable(root)) {
            if (!shared.contains(cid)) {
                nodes.add(peer.store().get(cid).orElseThrow());
            }
        }
        PRef head = new PRef(PRef.versionFor(kind), name, kind, root, baseRoot == null ? List.of() : List.of(baseRoot), seq, size,
                nodes.isEmpty() ? null : nodes, PRef.MODE_MULTI, PRef.SEALING_NONE, null, attrs);
        if (head.violation().isPresent()) {
            throw new IllegalStateException(head.violation().get());
        }
        peer.refSpace().write(head, Lease.of(lease), head.tags());
        return head;
    }

    static String key(int i) {
        return "key-" + i;
    }

    static String value(int chars, Random random) {
        char[] out = new char[chars];
        for (int c = 0; c < out.length; c++) {
            out[c] = (char) ('a' + random.nextInt(26));
        }
        return new String(out);
    }
}
