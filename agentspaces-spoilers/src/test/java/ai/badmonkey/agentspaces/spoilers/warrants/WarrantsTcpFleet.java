/*
 * Copyright 2026 Bad Monkey, Inc.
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

package ai.badmonkey.agentspaces.spoilers.warrants;

import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.spi.Transport;
import ai.badmonkey.agentspaces.api.spi.TransportConnection;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.common.time.TimeSource;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.node.SignedGroupAdvertisement;
import ai.badmonkey.agentspaces.peering.transport.TcpTransport;
import ai.badmonkey.agentspaces.peering.warrants.GrantSource;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.space.replicated.SpaceAdmission;
import ai.badmonkey.agentspaces.space.warrants.GroupWarrants;
import ai.badmonkey.agentspaces.test.EnvelopeHeaders;
import ai.badmonkey.agentspaces.test.FrameHeader;
import ai.badmonkey.agentspaces.test.VirtualThreadsIdle;
import ai.badmonkey.agentspaces.test.VirtualTime;

import java.io.IOException;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * A warranted group on real TCP for the warrants spoilers (srad/authorization.md §5.7, phase 1): members named as the
 * fixtures name them ({@code f} the founder, {@code o} the officer, {@code s} the steward, {@code m} an honest member,
 * {@code x} the spoiler, {@code r} the replica a script isolates), each on its own loopback port, their loops and the
 * scripts on one {@link VirtualTime} that the test moves in 10 ms steps, settling the reader threads between steps.
 *
 * <p>A spoiler member bypasses its own local check: its replicas admit everything it writes, as a patched peer's
 * would, and gossip it to the honest members, who judge each delta for themselves. A {@link Fence} in each member's
 * transport plays the frame scripts on TCP: it drops the frames between two islands (a partition) or holds every frame
 * into a member until released.
 *
 * <p>{@link #founded} builds the same fleet for a signed founding on the system clock instead, for members in other
 * processes that run on the wall clock and join by GroupID (the cross-language test): there {@link #time} is null and
 * the virtual-time helpers ({@link #step}, {@link #run}, {@link #runUntil}) are not used.
 */
final class WarrantsTcpFleet implements AutoCloseable {

    static final Duration TICK = Duration.ofMillis(250);
    static final Duration STEP = Duration.ofMillis(10);
    static final List<String> SPACES = List.of("jobs", "ledger", "chat", "results");

    final VirtualTime time;
    final TimeSource clock;
    final WarrantsSpoilers.Cast cast;
    final GroupAdvertisement groupAd;
    private final SignedGroupAdvertisement founding;
    final Map<String, Member> members = new LinkedHashMap<>();
    private final Map<String, String> names = new ConcurrentHashMap<>();
    private final EnvelopeHeaders headers = new EnvelopeHeaders();

    /** One member. */
    record Member(String name, PeerIdentity id, PeerNode node, Fence fence, GroupRuntime runtime, GroupWarrants warrants,
                  Map<String, ReplicatedSpace> spaces, boolean spoiler, int port,
                  ai.badmonkey.agentspaces.peering.blocks.BlockExchange blocks) {
        ReplicatedSpace space(String space) {
            return spaces.get(space);
        }

        PeerId peer() {
            return id.peerId();
        }
    }

    WarrantsTcpFleet(WarrantsSpoilers.Cast cast, Instant start) {
        this.cast = cast;
        this.time = VirtualTime.startingAt(start);
        this.clock = time;
        this.founding = null;
        this.groupAd = new GroupAdvertisement("aspace://" + cast.group.value(), WarrantsSpoilers.Cast.peer(cast.founder),
                cast.group, Instant.EPOCH, Duration.ofDays(365), "warrants-spoilers",
                GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
                GroupAdvertisement.GossipParameters.defaults());
    }

    private WarrantsTcpFleet(WarrantsSpoilers.Cast cast, SignedGroupAdvertisement founding) {
        this.cast = cast;
        this.time = null;
        this.clock = TimeSource.system();
        this.founding = founding;
        this.groupAd = founding.advertisement();
    }

    /**
     * A fleet for a signed founding on the system clock: every member joins with the founding, so each serves it to a
     * newcomer that asks by GroupID.
     *
     * @param cast     the cast
     * @param founding the group's signed founding
     * @return the fleet, with no members yet
     */
    static WarrantsTcpFleet founded(WarrantsSpoilers.Cast cast, SignedGroupAdvertisement founding) {
        return new WarrantsTcpFleet(cast, founding);
    }

    /**
     * Adds a member, seeded to the first member.
     *
     * @param name    its name
     * @param id      its identity
     * @param spoiler whether it bypasses its own check
     * @return the member
     */
    Member add(String name, PeerIdentity id, boolean spoiler) throws IOException {
        return add(name, id, spoiler, Set.of(), false, null);
    }

    /**
     * Adds a member with roles (a {@code RELAY}), optionally dial-only (no endpoint of its own: others reach it only
     * through a relay it holds a link to), seeded to the named member or else to the first.
     *
     * @param name     its name
     * @param id       its identity
     * @param spoiler  whether it bypasses its own check
     * @param roles    its advertised roles
     * @param dialOnly whether it listens on nothing
     * @param seed     the member it dials first, or null for the first member
     * @return the member
     */
    Member add(String name, PeerIdentity id, boolean spoiler, Set<PeerAdvertisement.PeerRole> roles, boolean dialOnly,
               String seed) throws IOException {
        return add(name, id, spoiler, roles, dialOnly, seed, Set.of());
    }

    /**
     * As {@link #add(String, PeerIdentity, boolean, Set, boolean, String)}, with members this one cannot dial.
     *
     * @param unreachable the names of members whose endpoints refuse this member's dials
     */
    Member add(String name, PeerIdentity id, boolean spoiler, Set<PeerAdvertisement.PeerRole> roles, boolean dialOnly,
               String seed, Set<String> unreachable) throws IOException {
        int port = dialOnly ? -1 : ai.badmonkey.agentspaces.test.Ports.free();
        Fence fence = new Fence(name);
        for (String other : unreachable) {
            fence.undialable.add("127.0.0.1:" + members.get(other).port());
        }
        PeerNode node = PeerNode.builder(id).clock(clock).coalesce(Duration.ofMillis(20)).roles(roles).build();
        if (dialOnly) {
            node.transport(fence);
        } else {
            node.listen(fence, "127.0.0.1:" + port);
        }
        names.put(id.peerId().value(), name);
        List<RoleGrant> sourced = GroupWarrants.prepare(node, groupAd.group(), List.of(GrantSource.none()));
        List<PeerAdvertisement.Endpoint> seeds = new ArrayList<>();
        if (!members.isEmpty()) {
            Member first = seed == null ? members.values().iterator().next() : members.get(seed);
            seeds.add(new PeerAdvertisement.Endpoint("tcp", "127.0.0.1:" + first.port(), 0));
        }
        GroupMembership.Config config = new GroupMembership.Config(Duration.ofMinutes(5), Duration.ofMinutes(1), 2);
        GroupRuntime runtime = founding != null ? node.joinGroup(founding, config, seeds)
                : node.joinGroup(groupAd, config, seeds);
        GroupWarrants warrants = GroupWarrants.create(node, runtime, id, clock, sourced);
        Map<String, ReplicatedSpace> spaces = new LinkedHashMap<>();
        ai.badmonkey.agentspaces.peering.blocks.BlockExchange blocks = new ai.badmonkey.agentspaces.peering.blocks
                .BlockExchange(runtime, ai.badmonkey.agentspaces.common.codec.CborCodec.defaultCodec(), clock, 0,
                ai.badmonkey.agentspaces.peering.blocks.BlockExchange.DEFAULT_MAX_BLOCK_BYTES);
        ReplicatedSpace warrantsSpace = ReplicatedSpace.builder(runtime, WarrantRules.SPACE, id, "app").clock(clock)
                .settleWindow(Duration.ZERO)
                .admission(spoiler ? SpaceAdmission.group() : warrants.admission(WarrantRules.SPACE)).build();
        warrants.attach(warrantsSpace);
        spaces.put(WarrantRules.SPACE, warrantsSpace);
        for (String space : SPACES) {
            spaces.put(space, ReplicatedSpace.builder(runtime, space, id, "app").clock(clock).settleWindow(Duration.ZERO)
                    .blocks(blocks).admission(spoiler ? SpaceAdmission.group() : warrants.admission(space)).build());
        }
        node.startTicking(TICK);
        Member member = new Member(name, id, node, fence, runtime, warrants, spaces, spoiler, port, blocks);
        members.put(name, member);
        return member;
    }

    Member get(String name) {
        return members.get(name);
    }

    /** The honest members. */
    List<Member> honest() {
        return members.values().stream().filter(m -> !m.spoiler()).toList();
    }

    /** Writes a signed book into the writer's warrants replica. */
    void write(Member writer, RoleBook book) {
        writer.space(WarrantRules.SPACE).write(book, Lease.of(WarrantRules.BOOK_LEASE));
    }

    /** Writes a signed grant into the writer's warrants replica, under a lease to its notAfter. */
    void write(Member writer, RoleGrant grant) {
        long life = Math.max(60_000, grant.notAfter().toEpochMilli() - time.millis());
        writer.space(WarrantRules.SPACE).write(grant, Lease.of(Duration.ofMillis(life)));
    }

    /** Moves the fleet's time a step and lets the TCP readers hand over what arrived. */
    void step() {
        time.advance(STEP);
        VirtualThreadsIdle.await(Duration.ofSeconds(2));
    }

    /** Moves the fleet's time by a span, a step at a time. */
    void run(Duration span) {
        long end = time.monoNanos() + span.toNanos();
        while (time.monoNanos() < end) {
            step();
        }
    }

    /**
     * Moves the fleet's time until the condition holds or the bound has passed.
     *
     * @return the fleet milliseconds it took, or -1 when the bound passed first
     */
    long runUntil(Duration bound, BooleanSupplier until) {
        long start = time.monoNanos();
        long end = start + bound.toNanos();
        while (!until.getAsBoolean()) {
            if (time.monoNanos() >= end) {
                return -1;
            }
            step();
        }
        return (time.monoNanos() - start) / 1_000_000L;
    }

    /** Whether every member sees every other in its view. */
    boolean formed() {
        for (Member m : members.values()) {
            for (Member other : members.values()) {
                if (m != other && m.fence().blocked.isEmpty()
                        && m.runtime().membership().member(other.peer()).isEmpty()) {
                    return false;
                }
            }
        }
        return true;
    }

    /** Cuts the frames between every member of one island and every member of the other, both ways. */
    void partition(Set<String> island, Set<String> rest) {
        for (String a : island) {
            for (String b : rest) {
                get(a).fence().blocked.add(get(b).peer().value());
                get(b).fence().blocked.add(get(a).peer().value());
            }
        }
    }

    /** Heals every partition. */
    void heal() {
        members.values().forEach(m -> m.fence().blocked.clear());
    }

    @Override
    public void close() {
        members.values().forEach(m -> {
            m.warrants().close();
            m.node().close();
        });
    }

    /**
     * The frame script on TCP: frames to or from a blocked peer are dropped at both ends; while {@link #holding}, every
     * frame into this member waits, and {@link #release()} hands them over in arrival order.
     */
    final class Fence implements Transport {
        private final TcpTransport tcp = new TcpTransport();
        private final String name;
        final Set<String> blocked = ConcurrentHashMap.newKeySet();
        volatile boolean holding;
        private final List<Runnable> held = new ArrayList<>();
        volatile long droppedFrames;
        volatile long heldFrames;
        /** Addresses this member's dials are refused at, as a NAT or a firewall would (the read secrecy spoilers). */
        final Set<String> undialable = ConcurrentHashMap.newKeySet();
        /** Every frame this member receives, before the script acts on it (the read secrecy spoilers' witness). */
        volatile Consumer<byte[]> inbound = frame -> { };
        /**
         * Every frame this member sends, with the PeerID that speaks at the other end of its connection, learned from
         * the first frame received on it (the cross-language read secrecy witness, which watches one worker's link). A
         * frame sent before the other end has spoken is handed over once it has.
         */
        volatile java.util.function.BiConsumer<String, byte[]> outbound = (peer, frame) -> { };

        Fence(String name) {
            this.name = name;
        }

        /** Hands over every held frame, in order, and stops holding. */
        void release() {
            List<Runnable> out;
            synchronized (held) {
                holding = false;
                out = new ArrayList<>(held);
                held.clear();
            }
            out.forEach(Runnable::run);
        }

        private boolean blockedFrame(byte[] frame) {
            if (blocked.isEmpty()) {
                return false;
            }
            Optional<FrameHeader> header = headers.header(frame);
            return header.isPresent() && (blocked.contains(header.get().sender())
                    || blocked.contains(header.get().recipient()));
        }

        @Override
        public String scheme() {
            return tcp.scheme();
        }

        @Override
        public Set<Capability> capabilities() {
            return tcp.capabilities();
        }

        @Override
        public boolean signalled() {
            return tcp.signalled();
        }

        @Override
        public TransportConnection dial(String address) throws IOException {
            if (undialable.contains(address)) {
                throw new IOException("unreachable from " + name + ": " + address);
            }
            return wrap(tcp.dial(address));
        }

        @Override
        public TransportConnection dial(String address, PeerId target) throws IOException {
            if (undialable.contains(address)) {
                throw new IOException("unreachable from " + name + ": " + address);
            }
            return wrap(tcp.dial(address, target));
        }

        @Override
        public AutoCloseable listen(String bindAddress, Consumer<TransportConnection> onAccept) throws IOException {
            return tcp.listen(bindAddress, c -> onAccept.accept(wrap(c)));
        }

        private TransportConnection wrap(TransportConnection c) {
            java.util.concurrent.atomic.AtomicReference<String> remote = new java.util.concurrent.atomic.AtomicReference<>();
            List<byte[]> early = new ArrayList<>();
            return new TransportConnection() {
                private void sent(byte[] frame) {
                    String peer = remote.get();
                    if (peer == null) {
                        synchronized (early) {
                            peer = remote.get();
                            if (peer == null) {
                                early.add(frame);
                                return;
                            }
                        }
                    }
                    outbound.accept(peer, frame);
                }

                private void spoke(byte[] frame) {
                    if (remote.get() != null) {
                        return;
                    }
                    Optional<FrameHeader> header = headers.header(frame);
                    if (header.isEmpty() || header.get().sender() == null) {
                        return;
                    }
                    List<byte[]> out;
                    synchronized (early) {
                        if (!remote.compareAndSet(null, header.get().sender())) {
                            return;
                        }
                        out = new ArrayList<>(early);
                        early.clear();
                    }
                    out.forEach(f -> outbound.accept(remote.get(), f));
                }

                @Override
                public String remoteAddress() {
                    return c.remoteAddress();
                }

                @Override
                public Optional<PeerId> attestedPeer() {
                    return c.attestedPeer();
                }

                @Override
                public X509Certificate[] remoteChain() {
                    return c.remoteChain();
                }

                @Override
                public void send(byte[] frame) throws IOException {
                    if (blockedFrame(frame)) {
                        droppedFrames++;
                        return;
                    }
                    sent(frame);
                    c.send(frame);
                }

                @Override
                public void onReceive(Consumer<byte[]> receiver) {
                    c.onReceive(frame -> {
                        spoke(frame);
                        inbound.accept(frame);
                        if (blockedFrame(frame)) {
                            droppedFrames++;
                            return;
                        }
                        synchronized (held) {
                            if (holding) {
                                heldFrames++;
                                held.add(() -> receiver.accept(frame));
                                return;
                            }
                        }
                        receiver.accept(frame);
                    });
                }

                @Override
                public void onClose(Runnable listener) {
                    c.onClose(listener);
                }

                @Override
                public void close() {
                    c.close();
                }
            };
        }

        @Override
        public String toString() {
            return "Fence[" + name + "]";
        }
    }
}
