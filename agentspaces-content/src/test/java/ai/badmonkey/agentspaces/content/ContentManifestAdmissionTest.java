/*
 * Copyright 2027 Bad Monkey, Inc.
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
package ai.badmonkey.agentspaces.content;

import ai.badmonkey.agentspaces.agent.content.Manifest;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.space.EntryHandle;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.SpaceListener;
import ai.badmonkey.agentspaces.api.space.Subscription;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.capabilities.runtime.CapabilityPipes;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.SpaceId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.blocks.BlockExchange;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.space.SpaceAdmissionException;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.VirtualTime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * OMS stability walk 2027-01-02 (owner-approved core change 2): restarted in the same home, the swarm's first manifest
 * repair pass runs before the group's role book arrives, and every space is closed until it does, so the replica read
 * of a manifest is refused with {@link SpaceAdmissionException}. The pass defers, as a refused rewrite already did: the
 * participant does not throw, and once the space admits the peer the next scan rewrites the lost manifest.
 */
@Timeout(120)
class ContentManifestAdmissionTest {

    private final SimNetwork network = new SimNetwork();
    private final VirtualTime time = VirtualTime.startingAt(Instant.parse("2027-01-02T00:00:00Z"));
    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zContentAdmission");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zContentAdmission",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "content-admission",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private PeerNode node;
    private Content content;
    private ReplicatedSpace replica;
    private ClosedUntilBook space;

    @AfterEach
    void tearDown() {
        if (content != null) {
            content.close();
        }
        if (node != null) {
            node.close();
        }
    }

    @Test
    void aManifestReadRefusedBeforeTheRoleBookDefersTheRepair() throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).clock(time).time(time).randomSeed(5).build();
        node.listen(network.register("a"), "a");
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        BlockExchange blocks = new BlockExchange(runtime, codec, time, 0, BlockExchange.DEFAULT_MAX_BLOCK_BYTES);
        replica = ReplicatedSpace.builder(runtime, "content", identity, "content").clock(time)
                .settleWindow(Duration.ZERO).blocks(blocks).build();
        space = new ClosedUntilBook(replica);
        content = Content.builder(new CapabilityPipes(runtime, codec), runtime, space, identity.peerId())
                .codec(codec).clock(time).store(new MemoryPieceStore(time, 0)).blocks(blocks).random(new Random(5))
                .build();
        content.joinLoop(runtime);
        content.start();
        node.startTicking(Duration.ofMillis(250));
        time.advance(Duration.ofSeconds(1));

        byte[] bytes = new byte[600 * 1024];
        new Random(13).nextBytes(bytes);
        Manifest manifest = content.publish(bytes, PublishOptions.defaults().withPieceSize(256 * 1024));
        time.advance(Duration.ofMinutes(1));

        // the restart: every space closed until the role book arrives; the manifest leaves the replica meanwhile
        space.closed = true;
        Optional<TakenEntry<Manifest>> taken = replica.take(Template.of(Manifest.class),
                Lease.of(Duration.ofMinutes(1)), Duration.ZERO);
        assertThat(taken).isPresent();
        replica.complete(taken.get());
        time.advance(Duration.ofSeconds(30));

        assertThat(space.refused.get()).as("the repair pass read the replica while it was closed").isPositive();
        assertThat(node.loopStats().participantThrows().keySet()).as("a refused read defers the repair; the swarm's"
                + " run does not throw (keys are <group>/<participant>)").noneMatch(k -> k.endsWith("/content"));
        assertThat(content.manifestsRepaired()).isZero();

        // the role book arrives: the space admits the peer, and the pending repair runs at the next scan
        space.closed = false;
        time.advance(Duration.ofMillis(Content.MANIFEST_REPAIR_SCAN_MILLIS));

        assertThat(content.manifestsRepaired()).as("the deferred repair rewrote the lost manifest").isEqualTo(1);
        assertThat(replica.readAll(Template.of(Manifest.class), 8)).extracting(Manifest::root)
                .containsExactly(manifest.root());
        assertThat(node.loopStats().participantThrows().keySet()).noneMatch(k -> k.endsWith("/content"));
    }

    /**
     * The content space as a peer restarted in its home sees it before the group's role book arrives: a manifest read
     * is refused, as a closed space of a warranted group refuses it. Everything else passes through to the replica.
     */
    private static final class ClosedUntilBook implements Space {
        private final Space delegate;
        volatile boolean closed;
        final AtomicInteger refused = new AtomicInteger();

        ClosedUntilBook(Space delegate) {
            this.delegate = delegate;
        }

        @Override
        public String name() {
            return delegate.name();
        }

        @Override
        public SpaceId id() {
            return delegate.id();
        }

        @Override
        public Optional<AgentId> writer() {
            return delegate.writer();
        }

        @Override
        public <T> EntryHandle write(T entry, Lease lease) {
            return delegate.write(entry, lease);
        }

        @Override
        public <T> EntryHandle write(T entry, Lease lease, Map<String, String> tags) {
            return delegate.write(entry, lease, tags);
        }

        @Override
        public <T> Optional<T> read(Template<T> template) {
            return delegate.read(template);
        }

        @Override
        public <T> Optional<T> read(Template<T> template, Duration timeout) {
            return delegate.read(template, timeout);
        }

        @Override
        public <T> List<T> readAll(Template<T> template, int limit) {
            if (closed && template.type() == Manifest.class) {
                refused.incrementAndGet();
                throw new SpaceAdmissionException("agent is not admitted to read on space '" + name()
                        + "': the group's role book has not arrived");
            }
            return delegate.readAll(template, limit);
        }

        @Override
        public <T> List<Issued<T>> readAllIssued(Template<T> template, int limit) {
            return delegate.readAllIssued(template, limit);
        }

        @Override
        public <T> Optional<TakenEntry<T>> take(Template<T> template, Lease takeLease, Duration timeout) {
            return delegate.take(template, takeLease, timeout);
        }

        @Override
        public void complete(TakenEntry<?> taken) {
            delegate.complete(taken);
        }

        @Override
        public <R> EntryHandle complete(TakenEntry<?> taken, R result, Lease resultLease) {
            return delegate.complete(taken, result, resultLease);
        }

        @Override
        public <T> Subscription notify(Template<T> template, SpaceListener<T> listener, Lease lease) {
            return delegate.notify(template, listener, lease);
        }

        @Override
        public long changeSignals() {
            return delegate.changeSignals();
        }

        @Override
        public void awaitChange(long seen, Duration max) throws InterruptedException {
            delegate.awaitChange(seen, max);
        }

        @Override
        public AutoCloseable onChangeSignal(Runnable listener) {
            return delegate.onChangeSignal(listener);
        }
    }
}
