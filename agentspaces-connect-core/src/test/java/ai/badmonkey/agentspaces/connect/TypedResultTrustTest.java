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
package ai.badmonkey.agentspaces.connect;

import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataResult;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.Item;
import ai.badmonkey.agentspaces.discovery.AdCache;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.blocks.BlockExchange;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.TestClock;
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
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The reader's trust in a typed result (SPEC §6.1a), through the space: a
 * result forged under the typed hash by another admitted peer is ignored by an asker that reads
 * through the card, the honest result's digest matches the data card the reader resolves from the
 * group (published on the fake swarm), and an item that fails its schema is reported by key while
 * the other items stand.
 */
class TypedResultTrustTest {

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zTrust");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zTrust",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "trust",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private ConnectorRuntime connector;

    private record Wired(PeerIdentity identity, GroupRuntime runtime, DiscoveryService discovery, ReplicatedSpace data) {
    }

    @AfterEach
    void tearDown() {
        if (connector != null) {
            connector.close();
        }
        nodes.forEach(PeerNode::close);
    }

    private Wired newPeer(String address, long seed, String... seedAddresses) throws IOException {
        PeerIdentity identity = PeerIdentity.generate();
        PeerNode node = PeerNode.builder(identity).clock(clock).randomSeed(seed).build();
        node.listen(network.register(address), address);
        List<PeerAdvertisement.Endpoint> seeds = new ArrayList<>();
        for (String s : seedAddresses) {
            seeds.add(new PeerAdvertisement.Endpoint("mem", s, 0));
        }
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), seeds);
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, clock), codec, identity.peerId());
        ReplicatedSpace data = DataSpaces.builder(runtime, DataSpaces.DEFAULT_NAME, identity, address,
                new BlockExchange(runtime, codec)).clock(clock).settleWindow(Duration.ZERO).build();
        nodes.add(node);
        return new Wired(identity, runtime, discovery, data);
    }

    private void tickAll(int rounds) {
        for (int i = 0; i < rounds; i++) {
            nodes.forEach(PeerNode::tick);
        }
    }

    @Test
    @Timeout(60)
    void aForgedTypedResultIsIgnoredAndTheHonestOneIsCheckedAgainstItsDataCard() throws Exception {
        Wired conn = newPeer("conn", 1);
        Wired agent = newPeer("agent", 2, "conn");
        Wired evil = newPeer("evil", 3, "conn");
        tickAll(4);
        connector = new ConnectorRuntime(conn.data(), conn.discovery(), conn.identity(), "pg-connector",
                new TypedOrders(true), groupId, clock, Duration.ofMinutes(1));
        connector.start();
        // the connector also publishes the schema card of its schema, its bundle on the (fake) swarm
        Map<String, byte[]> swarm = new HashMap<>();
        SchemaCards.Bundle bundle = SchemaCards.bundle(TypedOrders.IRI, TypedOrders.VERSION, TypedOrders.SCHEMA, Map.of());
        swarm.put("zBundle", bundle.toBytes());
        AssetCard dataCard = SchemaCard.card(groupId, conn.identity().peerId(), clock.instant(), Duration.ofHours(1),
                "Order", "An order", TypedOrders.REF, "zBundle", bundle.toBytes().length, List.of(), List.of("id"), Map.of());
        conn.discovery().publish(new ai.badmonkey.agentspaces.identity.AdvertisementSigner().sign(dataCard, conn.identity()));
        tickAll(4);

        // another admitted peer writes a forged typed result under the hash the asker computes
        Map<String, String> parameters = Map.of("where.region", "eu");
        String hash = DataQueryEntries.canonicalHash("orders", parameters, List.of(DataQueryEntries.ITEMS));
        evil.data().write(new DataResult(hash, "orders", List.of(), null, "pg-connector", TypedOrders.REF,
                List.of(Item.of("666", Map.of("id", "666", "region", "eu", "amount", "0.00"))), null, null, ""),
                Lease.of(Duration.ofMinutes(5)));
        tickAll(4);

        AssetCard card = new TypedOrders(true).describeAssets(groupId, conn.identity().peerId(), clock.instant()).get(0);
        DataQueryClient client = new DataQueryClient(agent.data(), "analyst");
        Optional<DataQueryClient.Fetched> fetched = client.items(card, parameters, Duration.ofSeconds(10));
        assertThat(fetched).isPresent();
        assertThat(fetched.get().fromCache()).as("the forgery is not a cache hit").isFalse();
        assertThat(fetched.get().items()).extracting(Item::key).containsExactly("1", "3");
        // srad/a2ui-remix.md §10.35 (T4): the answer names the writer of its entry as the space verified it, the card's issuer
        assertThat(fetched.get().writer()).isNotNull();
        assertThat(fetched.get().writer().peer()).isEqualTo(conn.identity().peerId());

        // the reader resolves the schema card from the group, local first, and checks the result against it
        SchemaCards cards = new SchemaCards(agent.discovery(), root -> Optional.ofNullable(swarm.get(root)));
        assertThat(cards.check(fetched.get().result(), card, conn.identity().peerId())).isEmpty();
        assertThat(cards.resolve(TypedOrders.REF)).isPresent();
        // the forged result, read raw from the space, fails the issuer check
        assertThat(cards.check(fetched.get().result(), card, evil.identity().peerId()))
                .extracting(SchemaCards.Finding::kind).containsExactly("issuer");
    }
}
