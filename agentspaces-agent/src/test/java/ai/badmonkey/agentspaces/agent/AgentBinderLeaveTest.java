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

package ai.badmonkey.agentspaces.agent;

import ai.badmonkey.agentspaces.agent.annotation.AgentSpec;
import ai.badmonkey.agentspaces.agent.annotation.SpaceTake;
import ai.badmonkey.agentspaces.api.ad.AgentCard;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.discovery.AdCache;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.space.local.LocalSpace;
import ai.badmonkey.agentspaces.test.Fixtures.FindingEntry;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import ai.badmonkey.agentspaces.test.SimNetwork;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * srad/springai-callback-updates.md SCU-C-01, C-04 at the binder: {@code Bound.drain} stops new takes while the work in
 * hand finishes with its take renewed, and {@code AgentBinder.withdraw} publishes a newer card that offers nothing,
 * unless another running binding holds the same card.
 */
class AgentBinderLeaveTest {

    private final SimNetwork network = new SimNetwork();
    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zLeave");
    private PeerNode node;
    private DiscoveryService discovery;
    private LocalSpace tasks;
    private AgentBinder binder;

    @AgentSpec(name = "researcher", description = "Researches topics")
    public static class SlowResearcher {
        /** Per instance: a static latch let one test's run count down another test's wait. */
        final CountDownLatch started = new CountDownLatch(1);

        @SpaceTake(space = "tasks", pollTimeout = "PT0.2S")
        public FindingEntry research(TaskEntry task) throws InterruptedException {
            started.countDown();
            Thread.sleep(400);
            return new FindingEntry(task.topic(), "done");
        }
    }

    @BeforeEach
    void setUp() throws IOException {
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).randomSeed(1).build();
        node.listen(network.register("a"), "a");
        GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zLeave", PeerIdentity.generate().peerId(), groupId,
                Instant.EPOCH, Duration.ofDays(1), "leave", GroupAdvertisement.MembershipPolicy.OPEN,
                ConflictStrategyType.LEASE_RACE, GroupAdvertisement.GossipParameters.defaults());
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        discovery = new DiscoveryService(runtime, new AdCache(codec, InstantSource.system()), codec, identity.peerId());
        tasks = LocalSpace.builder("tasks", identity.agent("host")).build();
        binder = new AgentBinder(identity, groupId, discovery, InstantSource.system());
        binder.space("tasks", tasks);
    }

    @AfterEach
    void tearDown() {
        binder.close();
        tasks.close();
        node.close();
    }

    @Test
    @Timeout(30)
    void aDrainFinishesTheWorkInHandTakesNothingNewAndTheWithdrawnCardOffersNothing() throws Exception {
        SlowResearcher researcher = new SlowResearcher();
        AgentBinder.Bound bound = binder.bind(researcher);
        AgentCard live = discovery.find(AgentCard.class, c -> true).get(0);
        assertThat(live.actions()).isNotEmpty();
        assertThat(live.consumes()).isNotEmpty();

        tasks.write(new TaskEntry("first", 1), Lease.of(Duration.ofMinutes(5)));
        assertThat(researcher.started.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(bound.drain(Duration.ofSeconds(10))).as("the work in hand finished").isTrue();
        assertThat(bound.isAccepting()).isFalse();
        assertThat(bound.isRunning()).as("drained, still bound").isTrue();
        assertThat(tasks.readAll(Template.of(FindingEntry.class), 10)).singleElement()
                .satisfies(f -> assertThat(f.topic()).isEqualTo("first"));

        tasks.write(new TaskEntry("second", 2), Lease.of(Duration.ofMinutes(5)));
        Thread.sleep(700);
        assertThat(tasks.readAll(Template.of(TaskEntry.class), 10)).as("a drained binding takes nothing new").hasSize(1);

        binder.withdraw(bound);
        assertThat(bound.isRunning()).isFalse();
        assertThat(discovery.find(AgentCard.class, c -> true)).singleElement().satisfies(c -> {
            assertThat(c.id()).isEqualTo(live.id());
            assertThat(c.issued()).isAfter(live.issued());
            assertThat(c.actions()).isEmpty();
            assertThat(c.consumes()).isEmpty();
            assertThat(c.produces()).isEmpty();
            assertThat(c.goals()).isEmpty();
        });

        // binding again supersedes the withdrawal with a full card, and takes the waiting task
        binder.bind(new SlowResearcher());
        assertThat(discovery.find(AgentCard.class, c -> true)).singleElement()
                .satisfies(c -> assertThat(c.actions()).isNotEmpty());
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!tasks.readAll(Template.of(TaskEntry.class), 10).isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
        assertThat(tasks.readAll(Template.of(TaskEntry.class), 10)).isEmpty();
    }

    /** Review finding 2 (2026-12-10): a required book keeps claims judged while no rule book is loaded at all. */
    @Test
    @Timeout(30)
    void aRequiredBookThatNeverLoadedStopsClaimsOfItsTypes() throws Exception {
        LocalSpace rules = LocalSpace.builder("constraints", PeerIdentity.generate().agent("rules")).build();
        try (ai.badmonkey.agentspaces.constraints.ConstraintGate gate = ai.badmonkey.agentspaces.constraints.ConstraintGate.attach(
                rules, null, "constraints", InstantSource.system(), "g")) {
            gate.require("tasks-book", List.of("TaskEntry"));
            binder.constraintGate(gate);
            binder.bind(new SlowResearcher());
            tasks.write(new TaskEntry("held", 1), Lease.of(Duration.ofMinutes(5)));
            Thread.sleep(1000);
            assertThat(tasks.readAll(Template.of(TaskEntry.class), 10)).as("not claimed: its book is required and missing").hasSize(1);
            assertThat(gate.refusalCounts()).containsKey("tasks-book/" + ai.badmonkey.agentspaces.constraints.ConstraintGate.Decision.BOOK_MISSING);
            gate.require("tasks-book", List.of());
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (!tasks.readAll(Template.of(TaskEntry.class), 10).isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
            assertThat(tasks.readAll(Template.of(TaskEntry.class), 10)).as("no longer required: claimed").isEmpty();
        } finally {
            rules.close();
        }
    }

    @Test
    @Timeout(30)
    void aCardAnotherRunningBindingHoldsIsNotWithdrawn() {
        AgentBinder.Bound first = binder.bind(new SlowResearcher());
        AgentBinder.Bound second = binder.bind(new SlowResearcher());
        assertThat(second.card().id()).isEqualTo(first.card().id());
        binder.withdraw(first);
        assertThat(discovery.find(AgentCard.class, c -> true)).singleElement()
                .satisfies(c -> assertThat(c.actions()).as("the other binding still offers it").isNotEmpty());
        binder.withdraw(second);
        assertThat(discovery.find(AgentCard.class, c -> true)).singleElement()
                .satisfies(c -> assertThat(c.actions()).isEmpty());
    }
}
