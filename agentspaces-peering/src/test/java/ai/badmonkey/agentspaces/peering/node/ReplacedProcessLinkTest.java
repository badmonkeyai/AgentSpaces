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
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.common.time.TimeSource;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.wire.Bodies;
import ai.badmonkey.agentspaces.peering.wire.Envelope;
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
 * <p>That cause (2026-12-11, proven by {@link #aReplacedProcessTheSeedCannotDialIsTakenBackAfterTheSeedDropsItsPredecessor}):
 * on k3d the seed cannot dial the replacement back (it advertises a pod address the host cannot reach), and its links
 * are attested. The seed takes the replacement's introduction as its member's frame, answers it with a
 * {@code CHANNEL_HELLO} and no introduction, and that frame wins the replacement's seed round; the round then scheduled
 * nothing, the dead-link rule's PING was answered (by then as a non-member's), and no new introduction ever went, so
 * once the seed dropped the old member nothing admitted the replacement. Now a won round whose seed has not introduced
 * itself {@link SeedRedial#ADMIT_WAIT_MILLIS} later, with nobody in view, gives the link up and dials again on the
 * table.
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
        return node(name, name, PeerNode.ChannelAuth.SIGNED, identity, view, seeds);
    }

    /** A node listening at {@code name} that advertises {@code advertised} (null: dial-only, no listener at all). */
    private PeerNode node(String name, String advertised, PeerNode.ChannelAuth auth, PeerIdentity identity,
                          TimeSource view, String... seeds) throws IOException {
        return node(name, name, advertised, auth, identity, view, seeds);
    }

    /** A node {@code name} on the fabric, listening at {@code bind} and advertising {@code advertised}. */
    private PeerNode node(String name, String bind, String advertised, PeerNode.ChannelAuth auth, PeerIdentity identity,
                          TimeSource view, String... seeds) throws IOException {
        PeerNode node = PeerNode.builder(identity).clock(view).time(view).randomSeed(name.hashCode())
                .channelAuth(auth).build();
        if (advertised != null) {
            node.listen(network.register(name), bind, advertised);
        } else {
            node.transport(network.register(name));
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

    /** The seed's and the replacement's view versions: every entry to a view and every exit moves one. */
    private long viewVersions() {
        return runtimes.get("c").membership().viewVersion() + runtimes.get("x2").membership().viewVersion();
    }

    /** Two nodes' view versions summed. */
    private long viewVersionsOf(String a, String b) {
        return runtimes.get(a).membership().viewVersion() + runtimes.get(b).membership().viewVersion();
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
        // link), and the replacement's next introduction is taken; typical ~23 s on virtual time (2026-12-07), ~35 s
        // on 2026-12-11 (the same before and after the unadmitted-seed rule)
        assertThat(joined).as("repaired within the out-of-bounds limit").isLessThan(Duration.ofMinutes(3).toMillis());
        assertThat(sees("c", replacement)).isTrue();
        // and it stays in: the seed's traffic reaches it from now on
        time.advance(Duration.ofMinutes(3));
        assertThat(sees("x2", seed)).as("still a member 3 minutes on").isTrue();
        assertThat(replacement.membershipStatus(groupId).orElseThrow().state())
                .isEqualTo(PeerNode.MembershipState.CONNECTED);
    }

    /**
     * The k3d case (2026-12-11, /tmp/d53-*.log): the seed cannot dial the replacement (each process advertises a pod
     * address the seed's host cannot reach), the links are attested (TLS), and the links pass a forwarder that never
     * passes a close on. Before the fix the replacement stayed isolated for good: its introduction was taken as its
     * predecessor's frame and answered with a {@code CHANNEL_HELLO} alone, which won its seed round, and nothing ever
     * introduced it again (k3d: isolated after 120 s, restarted by the liveness check after 5 minutes).
     */
    @Test
    void aReplacedProcessTheSeedCannotDialIsTakenBackAfterTheSeedDropsItsPredecessor() throws Exception {
        PeerIdentity seedIdentity = PeerIdentity.generate();
        PeerIdentity host = PeerIdentity.generate();
        network.attest("c", seedIdentity.peerId());
        network.attest("x1", host.peerId());
        network.attest("x2", host.peerId());
        // "lo" is the pods' loopback: the seed advertises it (the console's tls://127.0.0.1:7700), and each pod listens
        // there too, so a pod that dials the seed's advertised endpoint reaches itself
        network.attest("lo", host.peerId());
        network.forwarder("x1", "c");
        network.forwarder("x2", "c");
        PeerNode seed = node("c", "c", "lo", PeerNode.ChannelAuth.ATTESTED, seedIdentity, time);
        VirtualTime.NodeTime oldView = time.unwatchedNode();
        PeerNode old = node("x1", "lo", "pod-x1", PeerNode.ChannelAuth.ATTESTED, host, oldView, "c");
        assertThat(until(Duration.ofSeconds(60), Duration.ofMillis(100), () -> sees("c", old) && sees("x1", seed)))
                .isNotNegative();
        time.advance(Duration.ofMinutes(2));

        // The old process stops dead (its pod is deleted); its link stays open at the seed and swallows frames.
        oldView.suspend();
        network.oneWay("x1", "c");
        network.oneWay("c", "x1");
        // Its replacement: the same identity (the same home), a new pod address the seed cannot dial either.
        PeerNode replacement = node("x2", "lo", "pod-x2", PeerNode.ChannelAuth.ATTESTED, host, time, "c");

        long joined = until(Duration.ofMinutes(8), Duration.ofMillis(250),
                () -> sees("x2", seed) && sees("c", replacement));
        PeerNode.SeedLinkStats stats = replacement.seedLinkStats();
        System.out.printf("[replaced] behind a forwarder, the seed unable to dial back: joined after %d ms (seed dials %d,"
                        + " seed links given up unadmitted %d, dead-link PINGs %d, links closed as silent %d, dials that"
                        + " reached itself %d)%n", joined, stats.seedDials(), stats.seedsUnadmitted(), stats.seedPings(),
                stats.linksSilent(), replacement.selfDials());
        assertThat(joined).as("the replacement is taken back once the seed drops its predecessor").isNotNegative();
        // a measurement, not a deadline: the seed drops the silent predecessor, then the replacement's next round's
        // introduction is taken; typical ~35 s on virtual time (2026-12-11); the isolation warning is at 120 s
        assertThat(joined).as("repaired within the out-of-bounds limit").isLessThan(Duration.ofMinutes(3).toMillis());
        assertThat(stats.seedsUnadmitted()).as("the won seed link that admitted nobody was given up").isPositive();
        long viewsBefore = viewVersions();
        time.advance(Duration.ofMinutes(3));
        assertThat(sees("x2", seed) && sees("c", replacement)).as("still members of each other 3 minutes on").isTrue();
        assertThat(viewVersions()).as("no churn: neither view moved once both held each other").isEqualTo(viewsBefore);
        assertThat(replacement.membershipStatus(groupId).orElseThrow().state())
                .isEqualTo(PeerNode.MembershipState.CONNECTED);
        assertThat(replacement.seedLinkStats().seedsUnadmitted()).as("nothing given up once admitted")
                .isEqualTo(stats.seedsUnadmitted());
    }

    /**
     * The seed advertises an address that, from the member, names the member's own listener (k3d, 2026-12-11: the
     * console advertised {@code tls://127.0.0.1:7700} and each pod listens on 7700 too). A send to the seed while the
     * member held no link to it dialled that endpoint and reached the member itself, and the link was cached as the
     * seed's channel, so everything the member sent the seed went to itself. On k3d a freshly started process hit it at
     * every admission (a send off the reader thread, before the link the introduction came on was adopted), and the
     * pair dropped each other as silent within seconds of every rejoin, for minutes. Here the member's link is cut for
     * a moment while the seed stays in its view: its next send dials the seed's advertised endpoint. Now a link whose
     * channel attests this node itself is refused, the endpoint is never dialled again, and no channel ever names it.
     */
    @Test
    void aLinkThatReachesTheNodeItselfIsNeverAMembersChannel() throws Exception {
        PeerIdentity seedIdentity = PeerIdentity.generate();
        PeerIdentity hostIdentity = PeerIdentity.generate();
        network.attest("c", seedIdentity.peerId());
        network.attest("x2", hostIdentity.peerId());
        network.attest("lo", hostIdentity.peerId()); // the member's loopback: its own listener
        PeerNode seed = node("c", "c", "lo", PeerNode.ChannelAuth.ATTESTED, seedIdentity, time);
        PeerNode member = node("x2", "lo", "pod-x2", PeerNode.ChannelAuth.ATTESTED, hostIdentity, time, "c");
        assertThat(until(Duration.ofSeconds(60), Duration.ofMillis(100), () -> sees("c", member) && sees("x2", seed)))
                .isNotNegative();
        time.advance(Duration.ofSeconds(30));
        // the member's link to the seed fails for a moment (its sends fail and drop it); the seed stays in its view
        network.partition("x2", "c");
        time.advance(Duration.ofMillis(1500));
        network.heal();
        boolean selfChannel = false;
        long views0 = viewVersions();
        for (int i = 0; i < 480; i++) { // two minutes: the pair recovers (the member drops the seed and dials it again)
            time.advance(Duration.ofMillis(250));
            selfChannel |= member.channelAttests(seedIdentity.peerId()).filter(hostIdentity.peerId()::equals).isPresent();
        }
        long views = viewVersions();
        time.advance(Duration.ofMinutes(3));
        System.out.printf("[replaced] a seed advertising the member's own loopback: a channel to itself held %s; dials that"
                        + " reached the member itself %d; view moves %d in the 2 min after the cut, %d in the 3 min after%n",
                selfChannel, member.selfDials(), views - views0, viewVersions() - views);
        assertThat(selfChannel).as("the seed's channel never reaches the member itself").isFalse();
        assertThat(member.selfDials()).as("the dial that reached the member itself was refused").isPositive();
        assertThat(sees("c", member) && sees("x2", seed)).as("held again").isTrue();
        assertThat(viewVersions()).as("settled: no churn").isEqualTo(views);
    }

    /**
     * The seed advertises an address that, from the member, names another peer's listener: a card host's group scope
     * dialling the console's {@code tls://127.0.0.1:7700} reaches the host's own peer in the same pod, and a member's
     * old pod address can belong to another pod after a restart. The dialled link was cached as the seed's channel
     * whatever peer the channel attested, so everything the member sent the seed went to that other peer and was
     * dropped there until the member dropped the seed as silent. Now a link whose channel attests another peer is never
     * the seed's channel; it stays an introduction link, so the peer there still learns the member.
     */
    @Test
    void aLinkThatAttestsAnotherPeerIsNeverTheMembersChannel() throws Exception {
        PeerIdentity seedIdentity = PeerIdentity.generate();
        PeerIdentity memberIdentity = PeerIdentity.generate();
        PeerIdentity otherIdentity = PeerIdentity.generate();
        network.attest("c", seedIdentity.peerId());
        network.attest("m", memberIdentity.peerId());
        network.attest("o", otherIdentity.peerId());
        network.attest("lo", otherIdentity.peerId()); // the member's loopback: another peer's listener in its pod
        PeerNode seed = node("c", "c", "lo", PeerNode.ChannelAuth.ATTESTED, seedIdentity, time);
        // the other peer, a member of another group (as the card host's own peer is, beside its group scopes)
        PeerNode other = PeerNode.builder(otherIdentity).clock(time).time(time).randomSeed(7)
                .channelAuth(PeerNode.ChannelAuth.ATTESTED).build();
        other.listen(network.register("o"), "lo", "lo");
        other.joinGroup(new GroupAdvertisement("aspace://zOtherGroup", PeerIdentity.generate().peerId(),
                GroupId.of("zOtherGroup"), Instant.EPOCH, Duration.ofDays(1), "other", GroupAdvertisement.MembershipPolicy.OPEN,
                ConflictStrategyType.LEASE_RACE, GroupAdvertisement.GossipParameters.defaults()),
                GroupMembership.Config.defaults(), List.of());
        other.startTicking(TICK);
        nodes.add(other);
        PeerNode member = node("m", "m", "pod-m", PeerNode.ChannelAuth.ATTESTED, memberIdentity, time, "c");
        assertThat(until(Duration.ofSeconds(60), Duration.ofMillis(100), () -> sees("c", member) && sees("m", seed)))
                .isNotNegative();
        time.advance(Duration.ofSeconds(30));
        // the member's link to the seed fails for a moment: its next send to the seed dials the seed's advertised
        // endpoint, which reaches the other peer
        network.partition("m", "c");
        time.advance(Duration.ofMillis(1500));
        network.heal();
        boolean wrongChannel = false;
        for (int i = 0; i < 480; i++) { // two minutes
            time.advance(Duration.ofMillis(250));
            wrongChannel |= member.channelAttests(seedIdentity.peerId()).filter(otherIdentity.peerId()::equals)
                    .isPresent();
        }
        System.out.printf("[replaced] a seed address that reaches another peer: the seed's channel attested that peer %s;"
                + " misdials %d%n", wrongChannel, member.misdials());
        assertThat(wrongChannel).as("the seed's channel never reaches the other peer").isFalse();
        assertThat(member.misdials()).as("the link that reached the other peer was told apart").isPositive();
        assertThat(until(Duration.ofMinutes(3), Duration.ofMillis(250), () -> sees("c", member) && sees("m", seed)))
                .as("held again (the seed is dialled again once the view is empty)").isNotNegative();
    }

    /**
     * The churn after admission on k3d (2026-12-11, /tmp/rpl-exp/run4-*, run5-*): right after each admission the pod and
     * the console dropped each other as silent, the pod after one probe timeout (about 3 s), the console after its
     * indirect round (about 6 s), three or four times before it held. The console cannot reach a pod: a dial to a pod
     * address from the host is neither accepted nor refused and waits out the 5 s connect timeout. When the console
     * dialled the pod (a send that raced ahead of the adoption of the link the pod introduced itself on), every frame
     * it sent the pod waited behind that hanging dial, although the pod's own link was held by then: the pod heard
     * nothing for 5 s, dropped the console and closed the link, and the console dropped the pod. Here the seed loses its
     * link to the member, so its next send dials the member's unreachable address while the member dials back in. Now
     * a send goes out at once on a link held for the member, a dial in flight or not.
     */
    @Test
    void aSeedsHangingDialToAMemberHoldsNoFrameWhileTheMembersOwnLinkIsLive() throws Exception {
        PeerIdentity seedIdentity = PeerIdentity.generate();
        PeerIdentity memberIdentity = PeerIdentity.generate();
        network.attest("c", seedIdentity.peerId());
        network.attest("m", memberIdentity.peerId());
        network.unreachable("pod-m", time, Duration.ofSeconds(5)); // a pod address, from the console's host
        PeerNode seed = node("c", "c", "c", PeerNode.ChannelAuth.ATTESTED, seedIdentity, time);
        PeerNode member = node("m", "m", "pod-m", PeerNode.ChannelAuth.ATTESTED, memberIdentity, time, "c");
        assertThat(until(Duration.ofSeconds(60), Duration.ofMillis(100), () -> sees("c", member) && sees("m", seed)))
                .isNotNegative();
        time.advance(Duration.ofSeconds(2)); // just admitted: both probe on the base interval, as after a k3d admission
        long views0 = viewVersionsOf("c", "m");
        long hung0 = network.unreachableDials();
        PeerId seedId = seedIdentity.peerId();
        PeerId memberId = memberIdentity.peerId();
        // the seed loses its link to the member while the two cannot reach each other for a moment, and sends to it:
        // the send dials the member's unreachable address, which hangs for the connect timeout
        network.partition("m", "c");
        seed.dropLinksTo(memberId);
        seed.send(groupId, memberId, Envelope.Kind.PING, new Bodies.Ping(7L));
        time.runDue();
        assertThat(network.unreachableDials() - hung0).as("the seed's dial to the member hangs").isEqualTo(1);
        // the member dials back in at once, as a pod does, and the seed takes its link as the member's channel
        network.heal();
        member.send(groupId, seedId, Envelope.Kind.PING, new Bodies.Ping(8L));
        time.runDue();
        assertThat(seed.connectionFor(memberId)).as("the member's own link is held").isNotNull();
        java.util.concurrent.atomic.AtomicInteger toMember = new java.util.concurrent.atomic.AtomicInteger();
        network.tap("c", "m", frame -> toMember.incrementAndGet());
        seed.send(groupId, memberId, Envelope.Kind.PING, new Bodies.Ping(9L));
        time.advance(Duration.ofSeconds(1)); // well inside the 5 s the seed's dial still hangs
        int sentWhileHanging = toMember.get();
        boolean held = true;
        for (int i = 0; i < 480; i++) { // two minutes
            time.advance(Duration.ofMillis(250));
            held &= sees("c", member) && sees("m", seed);
        }
        System.out.printf("[replaced] a seed whose dial to the member hangs: frames to the member in the first second"
                        + " %d, both held throughout %s, view moves %d%n", sentWhileHanging, held,
                viewVersionsOf("c", "m") - views0);
        assertThat(sentWhileHanging).as("the seed's frames go out on the member's link while its dial hangs")
                .isPositive();
        assertThat(held).as("neither dropped the other").isTrue();
        assertThat(viewVersionsOf("c", "m")).as("no churn").isEqualTo(views0);
    }

    /**
     * The race that started those dials (k3d, 2026-12-11): the node admitted a newcomer by its introduction, and the
     * newcomer was in the view, so other threads (the loop's newcomer round, an application) sent it frames, before the
     * reader thread adopted the link the introduction came on. Such a send found no link and dialled the newcomer's
     * advertised address: on k3d the console dialled an unreachable pod address (5 s, everything behind it), and a pod
     * dialled the console's loopback and reached itself. Now the link is the newcomer's channel before it enters the
     * view. A credential-hint listener runs at the admission, after the newcomer is in the view, as such a sender
     * does.
     */
    @Test
    void aNewcomersOwnLinkIsItsChannelBeforeItIsInTheView() throws Exception {
        PeerIdentity seedIdentity = PeerIdentity.generate();
        PeerIdentity memberIdentity = PeerIdentity.generate();
        network.attest("c", seedIdentity.peerId());
        network.attest("m", memberIdentity.peerId());
        network.unreachable("pod-m", time, Duration.ofSeconds(5));
        PeerNode seed = node("c", "c", "lo", PeerNode.ChannelAuth.ATTESTED, seedIdentity, time);
        java.util.concurrent.atomic.AtomicReference<Boolean> linkedAtAdmission = new java.util.concurrent.atomic.AtomicReference<>();
        seed.onCredentialHints((peer, hints) -> {
            if (peer.equals(memberIdentity.peerId()) && linkedAtAdmission.compareAndSet(null,
                    seed.connectionFor(peer) != null)) {
                seed.send(groupId, peer, Envelope.Kind.PING, new Bodies.Ping(42L));
            }
        });
        PeerNode member = node("m", "m", "pod-m", PeerNode.ChannelAuth.ATTESTED, memberIdentity, time, "c");
        assertThat(until(Duration.ofSeconds(60), Duration.ofMillis(100), () -> sees("c", member) && sees("m", seed)))
                .isNotNegative();
        time.advance(Duration.ofSeconds(10));
        System.out.printf("[replaced] a newcomer's link held at its admission: %s; sends that needed a dial %d; dials that"
                + " hung %d%n", linkedAtAdmission.get(), seed.sendDialStats().dials(), network.unreachableDials());
        assertThat(linkedAtAdmission.get()).as("the newcomer's own link is its channel when it enters the view").isTrue();
        assertThat(seed.sendDialStats().dials()).as("no send to the newcomer needed a dial").isZero();
        assertThat(network.unreachableDials()).as("the newcomer's unreachable address was never dialled").isZero();
    }

    /**
     * The control: a quiet, healthy seed link is never given up. A listening member and a dial-only member joined
     * through an attested seed, and nothing but the protocol's own traffic for 15 minutes: no seed dial, no link given
     * up or closed as silent, the same links held throughout.
     */
    @Test
    void aQuietHealthySeedLinkIsNeverGivenUp() throws Exception {
        PeerIdentity seedIdentity = PeerIdentity.generate();
        PeerIdentity listening = PeerIdentity.generate();
        network.attest("c", seedIdentity.peerId());
        network.attest("m", listening.peerId());
        PeerNode seed = node("c", "c", PeerNode.ChannelAuth.ATTESTED, seedIdentity, time);
        PeerNode member = node("m", "pod-m", PeerNode.ChannelAuth.ATTESTED, listening, time, "c");
        PeerNode dialOnly = node("d", null, PeerNode.ChannelAuth.ATTESTED, PeerIdentity.generate(), time, "c");
        assertThat(until(Duration.ofSeconds(60), Duration.ofMillis(100), () -> sees("c", member) && sees("m", seed)
                && sees("c", dialOnly) && sees("d", seed))).isNotNegative();
        time.advance(Duration.ofSeconds(30));
        Map<String, PeerNode> joiners = Map.of("m", member, "d", dialOnly);
        Map<String, PeerNode.SeedLinkStats> before = new HashMap<>();
        Map<String, Integer> links = new HashMap<>();
        joiners.forEach((name, node) -> {
            before.put(name, node.seedLinkStats());
            links.put(name, node.dialedLinkCount());
        });
        time.advance(Duration.ofMinutes(15));
        for (Map.Entry<String, PeerNode> entry : joiners.entrySet()) {
            String name = entry.getKey();
            PeerNode node = entry.getValue();
            PeerNode.SeedLinkStats was = before.get(name);
            PeerNode.SeedLinkStats now = node.seedLinkStats();
            System.out.printf("[replaced] quiet seed link, %s: dials %d, given up %d, silent %d, dead-link PINGs %d in 15 min%n",
                    name, now.seedDials() - was.seedDials(), now.seedsUnadmitted() - was.seedsUnadmitted(),
                    now.linksSilent() - was.linksSilent(), now.seedPings() - was.seedPings());
            assertThat(now.seedsUnadmitted()).as(name + ": a healthy seed link is never given up").isZero();
            assertThat(now.seedDials()).as(name + ": no seed dialled again").isEqualTo(was.seedDials());
            assertThat(now.linksSilent()).as(name + ": no link closed as silent").isEqualTo(was.linksSilent());
            assertThat(node.dialedLinkCount()).as(name + ": the same links held").isEqualTo(links.get(name));
            assertThat(node.membershipStatus(groupId).orElseThrow().state()).isEqualTo(PeerNode.MembershipState.CONNECTED);
        }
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
            assertThat(all.get(i).seedLinkStats().seedsUnadmitted()).as(names.get(i) + ": no seed link given up").isZero();
        }
    }
}
