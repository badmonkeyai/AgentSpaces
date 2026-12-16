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
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.Item;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;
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
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The default check of typed results (srad/a2ui-remix.md §6.8, Phase C decision 2): {@link DataQueryClient#items} applies
 * {@link SchemaCards#checked} unless the read or the client opts out. The schema card is served by query by a second
 * connector runtime ({@link SchemaCards.Server}), as a connector host serves it, and resolved through
 * {@link DataQueryClient#schemaCards(DiscoveryService)}, whose reads of the schema card itself are unchecked.
 */
class DataQueryClientDefaultCheckTest {

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final List<ConnectorRuntime> runtimes = new ArrayList<>();
    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zDefaultCheck");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zDefaultCheck",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "check",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());

    private record Wired(PeerIdentity identity, GroupRuntime runtime, DiscoveryService discovery, ReplicatedSpace data) {
    }

    @AfterEach
    void tearDown() {
        runtimes.forEach(ConnectorRuntime::close);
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

    /** Orders whose typed answer names {@code ref} and holds {@code items}, under the order data card. */
    private static final class Answering extends AssetProviderWrapper {
        private final SchemaRef ref;
        private final List<Item> items;

        Answering(SchemaRef ref, List<Item> items) {
            this.ref = ref;
            this.items = items;
        }

        @Override
        public ItemsResult queryItems(String asset, Map<String, String> parameters) {
            return ItemsResult.of(ref, items, null, Instant.parse("2026-12-16T00:00:00Z"));
        }
    }

    /** The order provider's card and text answers, with the typed answer left to a subclass. */
    private abstract static class AssetProviderWrapper implements AssetProvider {
        private final TypedOrders orders = new TypedOrders(true);

        @Override
        public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
            return orders.describeAssets(group, issuer, now);
        }

        @Override
        public QueryResult query(String asset, Map<String, String> parameters) {
            return orders.query(asset, parameters);
        }
    }

    private Wired conn;
    private Wired agent;

    /** A connector host: the provider's runtime and its schema runtime, which serves the order schema card by query. */
    private AssetCard host(AssetProvider provider) throws Exception {
        conn = newPeer("conn", 1);
        agent = newPeer("agent", 2, "conn");
        tickAll(4);
        ConnectorRuntime data = new ConnectorRuntime(conn.data(), conn.discovery(), conn.identity(), "orders-connector",
                provider, groupId, clock, Duration.ofMinutes(1));
        SchemaCards.Server server = new SchemaCards.Server(() -> List.of(new SchemaCards.Schema("Order", TypedOrders.REF,
                TypedOrders.SCHEMA, List.of("id"), "An order")), Duration.ofHours(1), SchemaRenderings.standard());
        ConnectorRuntime schemas = new ConnectorRuntime(conn.data(), conn.discovery(), conn.identity(),
                "orders-connector-schemas", server, groupId, clock, Duration.ofMinutes(1));
        runtimes.add(data);
        runtimes.add(schemas);
        data.start();
        schemas.start();
        tickAll(6);
        return provider.describeAssets(groupId, conn.identity().peerId(), clock.instant()).get(0);
    }

    @Test
    @Timeout(60)
    void aForgedDigestIsRefusedByDefaultAndTheOptOutLetsItThrough() throws Exception {
        SchemaRef forged = new SchemaRef(TypedOrders.IRI, TypedOrders.VERSION, "sha256:" + "0".repeat(64));
        AssetCard card = host(new Answering(forged, List.of(TypedOrders.item(new TypedOrders.Order("1", "eu",
                new java.math.BigDecimal("120.00"), java.time.LocalDate.parse("2026-12-01"), 2, true)))));
        Map<String, String> parameters = Map.of("where.region", "eu");

        DataQueryClient client = new DataQueryClient(agent.data(), "analyst").schemaCards(agent.discovery());
        Optional<DataQueryClient.Fetched> checked = client.items(card, parameters, Duration.ofSeconds(10));
        assertThat(checked).isPresent();
        assertThat(checked.get().result().errorCode()).isEqualTo(SchemaCards.UNTRUSTED_RESULT);
        assertThat(checked.get().items()).as("a refused result holds no items").isEmpty();
        assertThat(checked.get().result().error()).contains("does not hold");
        assertThat(checked.get().findings()).extracting(SchemaCards.Finding::kind).containsExactly("digest");

        // the read's opt-out: the result as it came, the forged digest and all
        Optional<DataQueryClient.Fetched> raw = client.items(card, parameters, Duration.ofSeconds(10), false);
        assertThat(raw).isPresent();
        assertThat(raw.get().result().schema()).isEqualTo(forged);
        assertThat(raw.get().items()).extracting(Item::key).containsExactly("1");
        assertThat(raw.get().findings()).isEmpty();

        // the client's opt-out
        DataQueryClient unchecked = new DataQueryClient(agent.data(), "analyst-2").schemaCards(agent.discovery())
                .checkSchemas(false);
        assertThat(unchecked.items(card, parameters, Duration.ofSeconds(10)))
                .hasValueSatisfying(f -> assertThat(f.items()).extracting(Item::key).containsExactly("1"));
    }

    @Test
    @Timeout(60)
    void anItemThatFailsItsSchemaIsLeftOutWithAFindingAndAnAggregateIsNotCheckedAsRecords() throws Exception {
        Item good = TypedOrders.item(new TypedOrders.Order("1", "eu", new java.math.BigDecimal("120.00"),
                java.time.LocalDate.parse("2026-12-01"), 2, true));
        Item bad = Item.of("9", Map.of("id", "9", "region", "eu"));   // no amount, which the schema requires
        AssetCard card = host(new Answering(TypedOrders.REF, List.of(good, bad)));

        DataQueryClient client = new DataQueryClient(agent.data(), "analyst").schemaCards(agent.discovery());
        Optional<DataQueryClient.Fetched> fetched = client.items(card, Map.of("where.region", "eu"), Duration.ofSeconds(10));
        assertThat(fetched).isPresent();
        assertThat(fetched.get().result().errorCode()).isEmpty();
        assertThat(fetched.get().items()).extracting(Item::key).containsExactly("1");
        assertThat(fetched.get().findings()).extracting(SchemaCards.Finding::kind, SchemaCards.Finding::key)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("schema", "9"));

        // an aggregate's items are groups and metrics: its issuer, declaration and digest hold, its items are not records
        Optional<DataQueryClient.Fetched> groups = client.items(card, Map.of("groupBy", "region"), Duration.ofSeconds(10));
        assertThat(groups).isPresent();
        assertThat(groups.get().items()).extracting(Item::key).containsExactly("1", "9");
        assertThat(groups.get().findings()).isEmpty();
    }

    @Test
    @Timeout(60)
    void aResultNamingASchemaItsDataCardDoesNotDeclareIsRefusedEvenWithNoResolver() throws Exception {
        SchemaRef other = new SchemaRef("https://example.com/schemas/Other", "1", TypedOrders.REF.digest());
        AssetCard card = host(new Answering(other, List.of(Item.of("1", Map.of("id", "1")))));

        // no resolver given: the issuer and the declaration are still checked
        DataQueryClient client = new DataQueryClient(agent.data(), "analyst");
        Optional<DataQueryClient.Fetched> fetched = client.items(card, Map.of(), Duration.ofSeconds(10));
        assertThat(fetched).isPresent();
        assertThat(fetched.get().result().errorCode()).isEqualTo(SchemaCards.UNTRUSTED_RESULT);
        assertThat(fetched.get().findings()).extracting(SchemaCards.Finding::kind).containsExactly("not-declared");
    }
}
