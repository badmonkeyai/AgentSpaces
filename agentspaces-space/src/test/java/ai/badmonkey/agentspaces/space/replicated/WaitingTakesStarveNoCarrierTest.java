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
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import ai.badmonkey.agentspaces.test.SimNetwork;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The measurement hang of 2026-12-02 on a card host running many cards in one JVM: forty connector loops waiting in {@code take} on one
 * shared replica held every carrier of the virtual-thread scheduler (the JDK's pin reason: "Native or VM frame on
 * stack", on {@code Object.wait}), so no other virtual thread ran, the card host's web requests among them. Takes
 * waiting on a replica, more of them than the machine has cores, must leave the scheduler free.
 */
@Timeout(60)
class WaitingTakesStarveNoCarrierTest {

    /**
     * The methods a waiting take waits in. A pin with one of them on its stack held a carrier for the whole wait, the
     * hazard; the JDK's residual pins (a class's loading or initialization, a brief contended monitor enter on first
     * use) are reported, not failed.
     */
    private static final java.util.Set<String> WAIT_PATH = java.util.Set.of(ReplicatedSpace.class.getName() + ".awaitSignal",
            ReplicatedSpace.class.getName() + ".awaitChange", "ai.badmonkey.agentspaces.common.time.ChangeSignal.await",
            "ai.badmonkey.agentspaces.common.time.TimeSource.waitOn");

    private final SimNetwork network = new SimNetwork();
    private final GroupId groupId = GroupId.of("zWaitingTakes");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zWaitingTakes",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "waiting-takes",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private final List<PeerNode> nodes = new ArrayList<>();
    private final List<Thread> takers = new ArrayList<>();

    @AfterEach
    void tearDown() {
        takers.forEach(Thread::interrupt);
        nodes.forEach(PeerNode::close);
    }

    @Test
    void takesWaitingOnAReplicaLeaveTheVirtualThreadSchedulerFree() throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        PeerNode node = PeerNode.builder(identity).randomSeed(7).build();
        node.listen(network.register("solo"), "solo");
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.<PeerAdvertisement.Endpoint>of());
        node.startTicking(Duration.ofMillis(100));
        nodes.add(node);
        ReplicatedSpace space = ReplicatedSpace.builder(runtime, "data", identity, "connector").settleWindow(Duration.ofMillis(100)).build();

        // the JDK records every pinned wait; a parked one is never pinned (only the pin event: the monitor-wait event
        // would itself keep a waiting thread mounted)
        java.nio.file.Path recorded = java.nio.file.Files.createTempFile("pinned", ".jfr");
        jdk.jfr.Recording recording = new jdk.jfr.Recording();
        recording.enable("jdk.VirtualThreadPinned").withThreshold(Duration.ZERO).withStackTrace();
        recording.start();
        int count = 4 * Runtime.getRuntime().availableProcessors();
        for (int i = 0; i < count; i++) {
            takers.add(Thread.ofVirtual().name("taker-" + i).start(() -> {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        space.take(Template.of(TaskEntry.class), Lease.of(Duration.ofSeconds(10)), Duration.ofSeconds(1));
                    } catch (RuntimeException e) {
                        return;
                    }
                }
            }));
        }
        Thread.sleep(3000);   // every taker waiting
        // the mechanism, deterministically: a waiting taker parks under the change signal, never in Object.wait (whose
        // pin the JDK takes only sometimes, so a pin count alone cannot tell the two apart)
        int parked = 0;
        for (Thread taker : takers) {
            List<String> stack = java.util.Arrays.stream(taker.getStackTrace()).map(f -> f.getClassName() + "." + f.getMethodName()).toList();
            assertThat(stack).as("%s waits in %s", taker.getName(), stack).noneMatch(f -> f.startsWith("java.lang.Object.wait"));
            if (stack.contains("ai.badmonkey.agentspaces.common.time.ChangeSignal.await")) {
                parked++;
            }
        }
        assertThat(parked).as("takers parked on the change signal").isGreaterThan(count / 2);
        for (int round = 0; round < 3; round++) {
            long t0 = System.nanoTime();
            CompletableFuture<Long> ran = new CompletableFuture<>();
            Thread.ofVirtual().start(() -> ran.complete(System.nanoTime()));
            long millis;
            try {
                millis = (ran.get(10, TimeUnit.SECONDS) - t0) / 1_000_000;
            } catch (TimeoutException e) {
                millis = Long.MAX_VALUE;
            }
            System.out.println(count + " waiting takes: a new virtual thread ran after " + (millis == Long.MAX_VALUE ? "more than 10 s" : millis + " ms"));
            assertThat(millis).as("a virtual thread runs while %d takes wait on one replica", count).isLessThan(500);
            Thread.sleep(700);
        }
        recording.stop();
        recording.dump(recorded);
        recording.close();
        List<String> pinnedHere = new ArrayList<>();
        int pinned = 0;
        for (jdk.jfr.consumer.RecordedEvent e : jdk.jfr.consumer.RecordingFile.readAllEvents(recorded)) {
            pinned++;
            List<jdk.jfr.consumer.RecordedFrame> frames = e.getStackTrace() == null ? List.of() : e.getStackTrace().getFrames();
            if (frames.stream().anyMatch(f -> WAIT_PATH.contains(f.getMethod().getType().getName() + "." + f.getMethod().getName()))
                    && !jdkLinkageResidual(e, frames)) {
                pinnedHere.add(e.getString("blockingOperation") + " for " + e.getDuration().toMillis() + " ms (" + e.getString("pinnedReason") + ") at "
                        + e.getStackTrace().getFrames().stream().limit(6).map(f -> f.getMethod().getType().getName() + "." + f.getMethod().getName()).toList());
            }
        }
        java.nio.file.Files.deleteIfExists(recorded);
        System.out.println(count + " waiting takes: " + pinned + " pinned event(s) in the JVM (the JDK's residual cases), " + pinnedHere.size() + " in the space's waits");
        assertThat(pinnedHere).as("a take waiting on a replica parks; its wait never pins a carrier").isEmpty();
    }

    /**
     * A JDK residual pin on the wait path that holds no carrier for the wait: a contended monitor enter inside the JDK's
     * own method-type interning (its weak-reference queue's lock, which the reference handler takes during a
     * collection), hit when a park on the wait path links a method handle for the first time. Root-caused on
     * 2026-12-10: the full core gate failed once with two such 0 ms events ({@code ReferenceQueue.poll} under
     * {@code ReferencedKeyMap} under {@code MethodType.makeImpl}) on a loaded parallel build; run alone the test never
     * meets them. The pin this test guards against blocks in the space's own wait ({@code Object.wait} or a monitor of
     * ours), whose top frame is never in these JDK packages, so it still fails the test.
     */
    private static boolean jdkLinkageResidual(jdk.jfr.consumer.RecordedEvent e, List<jdk.jfr.consumer.RecordedFrame> frames) {
        String operation = e.getString("blockingOperation");
        if (operation == null || !operation.startsWith("Contended monitor enter") || frames.isEmpty()) {
            return false;
        }
        String top = frames.get(0).getMethod().getType().getName();
        boolean linking = frames.stream().limit(8).anyMatch(f -> f.getMethod().getType().getName()
                .startsWith("java.lang.invoke."));
        return linking && (top.startsWith("java.lang.ref.") || top.startsWith("jdk.internal.util."));
    }

    /**
     * Wakes by entry type (the herd of 2026-12-02): a take waiting for one type sleeps through writes of another, and
     * a write of its own type wakes it at once, not at the 30 s backstop.
     */
    @Test
    void aWaitingTakeWakesForItsOwnTypeAndSleepsThroughOthers() throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        PeerNode node = PeerNode.builder(identity).randomSeed(8).build();
        node.listen(network.register("typed"), "typed");
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.<PeerAdvertisement.Endpoint>of());
        node.startTicking(Duration.ofMillis(100));
        nodes.add(node);
        ReplicatedSpace space = ReplicatedSpace.builder(runtime, "data", identity, "connector").settleWindow(Duration.ofMillis(50)).build();
        space.write(new ai.badmonkey.agentspaces.test.Fixtures.FindingEntry("warm", "up"), Lease.of(Duration.ofMinutes(5)));   // registers the other type

        CompletableFuture<Long> took = new CompletableFuture<>();
        takers.add(Thread.ofVirtual().start(() -> {
            java.util.Optional<?> t = space.take(Template.of(TaskEntry.class), Lease.of(Duration.ofSeconds(10)), Duration.ofSeconds(20));
            took.complete(t.isPresent() ? System.nanoTime() : -1L);
        }));
        Thread.sleep(500);   // waiting
        long before = space.waitingPolls();
        for (int i = 0; i < 50; i++) {
            space.write(new ai.badmonkey.agentspaces.test.Fixtures.FindingEntry("t" + i, "other type"), Lease.of(Duration.ofMinutes(5)));
        }
        Thread.sleep(300);
        long polledByOthers = space.waitingPolls() - before;
        long t0 = System.nanoTime();
        space.write(new TaskEntry("mine", 1), Lease.of(Duration.ofMinutes(5)));
        long ran = took.get(5, TimeUnit.SECONDS);
        System.out.println("typed wakes: " + polledByOthers + " poll(s) for 50 writes of another type; woken " + (ran - t0) / 1_000_000 + " ms after its own");
        assertThat(polledByOthers).as("writes of another type wake no waiter of this one").isLessThanOrEqualTo(1);
        assertThat(ran).as("the take succeeded").isPositive();
        assertThat((ran - t0) / 1_000_000).as("woken by its own type's write, not the backstop").isLessThan(2000);
    }
}
