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
package ai.badmonkey.agentspaces.peering.node;

import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.transport.TcpTransport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A peer that writes and closes at once keeps its last write (srad/agentspaces-gradle.md §10.4, gap E; 2026-12-18).
 * The writer batches frames for 20 ms, and its close sends the batch and closes its links.
 *
 * <p>Each run is a fresh pair on loopback TCP: a member that keeps sending to the writer (its own writes, as a busy
 * member's answers and probes do) and a writer that joins it. The member is busy with the writer's previous frame (a
 * handler that runs until the member has let the writer's link go, at most 2 s) when the writer writes its last item
 * and closes. Before the fix every such run lost the item in SESSION mode: the member's next send met the writer's
 * close, the member dropped the link and the link's session with it, and the last batch, read whole and waiting
 * behind the busy frame, then failed to decode without the session's key ({@code framesDropped} +1). Signed frames
 * need no session and always arrived.
 */
class WriteThenCloseTest {

    private static final int RUNS = 30;

    private final List<PeerNode> nodes = new ArrayList<>();

    @AfterEach
    void tearDown() {
        nodes.forEach(PeerNode::close);
    }

    private PeerNode node(PeerNode.ChannelAuth auth, int port) throws Exception {
        PeerNode node = PeerNode.builder(PeerIdentity.generate()).channelAuth(auth)
                .coalesce(Duration.ofMillis(20)).build();
        node.listen(new TcpTransport(), "127.0.0.1:" + port);
        nodes.add(node);
        return node;
    }

    private static GroupAdvertisement groupAd(int run) {
        return new GroupAdvertisement("aspace://zWriteClose" + run, PeerIdentity.generate().peerId(),
                GroupId.of("zWriteClose" + run), Instant.EPOCH, Duration.ofDays(1), "write-close",
                GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
                GroupAdvertisement.GossipParameters.defaults());
    }

    private static boolean await(BooleanSupplier condition, Duration within) throws InterruptedException {
        long deadline = System.nanoTime() + within.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Thread.sleep(5); // polls a condition under its deadline; measures nothing
        }
        return true;
    }

    private static boolean knows(GroupRuntime runtime, PeerNode other) {
        return runtime.membership().allMembers().stream().anyMatch(m -> m.id().equals(other.peerId()));
    }

    @Test
    @Timeout(300)
    void aWriterThatWritesAndClosesAtOnceKeepsItsLastWriteInSessionMode() throws Exception {
        assertEveryLastWriteArrives(PeerNode.ChannelAuth.SESSION, true, 16);
    }

    @Test
    @Timeout(300)
    void aWriterThatWritesAndClosesAtOnceKeepsItsLastWriteWithSignedFrames() throws Exception {
        assertEveryLastWriteArrives(PeerNode.ChannelAuth.SIGNED, true, 16);
    }

    private void assertEveryLastWriteArrives(PeerNode.ChannelAuth auth, boolean busyMember, int lastBytes)
            throws Exception {
        List<String> lost = new ArrayList<>();
        List<Long> closeMillis = new ArrayList<>();
        long dropped = 0;
        for (int run = 0; run < RUNS; run++) {
            GroupAdvertisement groupAd = groupAd(run);
            int memberPort = ai.badmonkey.agentspaces.test.Ports.free();
            PeerNode member = node(auth, memberPort);
            PeerNode writer = node(auth, ai.badmonkey.agentspaces.test.Ports.free());
            GroupRuntime atMember = member.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
            Map<String, CountDownLatch> arrivals = new ConcurrentHashMap<>();
            atMember.gossip().onStream("news", (from, item, payload) -> {
                if (item.startsWith("busy-")) {
                    arrivals.computeIfAbsent(item, k -> new CountDownLatch(1)).countDown();
                    try { // the member is busy with this frame until it lets the writer's link go
                        await(() -> !member.connectionSchemes().containsKey(writer.peerId()), Duration.ofSeconds(2));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                arrivals.computeIfAbsent(item, k -> new CountDownLatch(1)).countDown();
            });
            member.startTicking(Duration.ofMillis(50));
            GroupRuntime atWriter = writer.joinGroup(groupAd, GroupMembership.Config.defaults(),
                    List.of(new PeerAdvertisement.Endpoint("tcp", "127.0.0.1:" + memberPort, 0)));
            writer.startTicking(Duration.ofMillis(50));
            String warmup = "warm-" + run;
            // joined both ways and the session (when one) confirmed: a first write arrives
            assertThat(await(() -> {
                boolean arrived = arrivals.computeIfAbsent(warmup, k -> new CountDownLatch(1)).getCount() == 0;
                if (!arrived && knows(atWriter, member)) {
                    atWriter.gossip().publish("news", warmup, warmup.getBytes(StandardCharsets.UTF_8));
                }
                return arrived && knows(atMember, writer)
                        && (auth != PeerNode.ChannelAuth.SESSION || writer.sessionFramesSent() > 0);
            }, Duration.ofSeconds(20))).as("run %d: the writer joined and its first write arrived", run).isTrue();

            // The member keeps sending to the writer, so the writer's close meets frames still arriving from it.
            AtomicBoolean chatting = new AtomicBoolean(true);
            Thread chatter = Thread.ofVirtual().start(() -> {
                for (long k = 0; chatting.get(); k++) {
                    atMember.gossip().publish("chat", "chat-" + k, new byte[64]);
                    LockSupport.parkNanos(1_000_000); // paces the member's traffic at about one item a millisecond
                }
            });
            if (busyMember) {
                String busy = "busy-" + run;
                atWriter.gossip().publish("news", busy, busy.getBytes(StandardCharsets.UTF_8));
                assertThat(arrivals.computeIfAbsent(busy, k -> new CountDownLatch(1)).await(5, TimeUnit.SECONDS))
                        .isTrue();
            }
            long droppedBefore = member.framesDropped();
            String last = "last-" + run;
            atWriter.gossip().publish("news", last, new byte[lastBytes]);
            long start = System.nanoTime();
            writer.close(); // at once: the write still waits in the 20 ms batch
            closeMillis.add((System.nanoTime() - start) / 1_000_000);
            nodes.remove(writer);
            if (!arrivals.computeIfAbsent(last, k -> new CountDownLatch(1)).await(3, TimeUnit.SECONDS)) {
                lost.add(last + " (writer sent " + writer.traffic().bytesSent() + " bytes)");
            }
            dropped += member.framesDropped() - droppedBefore;
            chatting.set(false);
            chatter.join();
            member.close();
            nodes.remove(member);
        }
        System.out.printf("write-then-close %s %s %d B: lost %d of %d, member framesDropped +%d, close took %s ms%n",
                auth, busyMember ? "busy member" : "member", lastBytes, lost.size(), RUNS, dropped, closeMillis);
        assertThat(lost).as("every last write reached the member (%s)", auth).isEmpty();
        assertThat(dropped).as("the member dropped no frame as undecodable").isZero();
        assertThat(closeMillis).as("close stays bounded: the link answer window and the loop's idle wait")
                .allMatch(ms -> ms < 5_000);
    }
}
