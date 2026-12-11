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

package ai.badmonkey.agentspaces.discovery;

import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.ModelCard;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.test.SimNetwork;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * srad/springai-callback-updates.md SCU-C-01: a withdrawal is a strictly newer version of the card that serves nothing,
 * and a rejoin is newer still, even when the clock does not move between them.
 */
class ModelCardPublisherTest {

    @Test
    void withdrawAndRejoinSupersedeEachOtherOnAFrozenClock() throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        GroupId group = GroupId.of("zModels");
        // frozen at now (the cache judges expiry on the real clock), with sub-millisecond digits
        Instant frozen = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS).plusNanos(456_789);
        InstantSource clock = () -> frozen;
        CborCodec codec = CborCodec.defaultCodec();
        SimNetwork network = new SimNetwork();
        try (PeerNode node = PeerNode.builder(identity).randomSeed(1).build()) {
            node.listen(network.register("a"), "a");
            GroupRuntime runtime = node.joinGroup(new GroupAdvertisement("aspace://zModels", PeerIdentity.generate().peerId(), group,
                    Instant.EPOCH, Duration.ofDays(1), "models", GroupAdvertisement.MembershipPolicy.OPEN,
                    ConflictStrategyType.LEASE_RACE, GroupAdvertisement.GossipParameters.defaults()),
                    GroupMembership.Config.defaults(), List.of());
            DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, InstantSource.system()), codec,
                    identity.peerId());
            try (ModelCardPublisher publisher = new ModelCardPublisher(identity, group, discovery, List.of("desk-model"),
                    ModelCardPublisher.Details.of("chat"), Duration.ofMinutes(15), clock)) {
                ModelCard live = publisher.publish().get(0);
                assertThat(live.issued()).as("whole milliseconds").isEqualTo(frozen.truncatedTo(java.time.temporal.ChronoUnit.MILLIS));
                assertThat(live.id()).isEqualTo("aspace://zModels/model/desk-model/" + identity.peerId().value());
                assertThat(live.servers()).containsExactly(identity.peerId());
                assertThat(publisher.active()).isTrue();

                ModelCard gone = publisher.withdraw().get(0);
                assertThat(ModelCardPublisher.isWithdrawn(gone)).isTrue();
                assertThat(gone.issued()).isEqualTo(live.issued().plusMillis(1));
                assertThat(publisher.active()).isFalse();
                assertThat(publisher.cards()).isEmpty();
                assertThat(discovery.find(ModelCard.class, c -> true)).singleElement()
                        .satisfies(c -> assertThat(ModelCardPublisher.isWithdrawn(c)).isTrue());

                // review finding 5: a refresh that runs after the withdrawal publishes nothing
                publisher.refresh();
                assertThat(discovery.find(ModelCard.class, c -> c.serves("chat"))).as("still withdrawn").isEmpty();

                ModelCard back = publisher.publish().get(0);
                assertThat(back.issued()).as("after the withdrawal").isAfter(gone.issued());
                assertThat(discovery.find(ModelCard.class, c -> c.serves("chat"))).singleElement()
                        .satisfies(c -> assertThat(c.issued()).isEqualTo(back.issued()));
                assertThat(ModelCardPublisher.isWithdrawn(back)).isFalse();
            }
        }
        assertThat(ModelCardPublisher.after(null, Instant.parse("2026-12-10T12:00:00.999999Z")))
                .isEqualTo(Instant.parse("2026-12-10T12:00:00.999Z"));
    }
}
