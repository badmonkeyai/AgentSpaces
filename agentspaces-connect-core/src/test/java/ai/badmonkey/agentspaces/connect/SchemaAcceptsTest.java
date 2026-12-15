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
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataQuery;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataResult;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Choosing a schema with {@code accepts} (SPEC §6.1a, srad/a2ui-remix.md §6.3.6 L4): an asker names one of a data card's
 * schemas as {@code schema:<iri>@<version>}, and the provider answers in it or refuses with {@code unknown-schema}; with no
 * such entry it answers in the first schema of its {@code conformsTo}. The entry is part of the query hash, so it needs no
 * wire change. A provider of several schemas overrides {@link AssetProvider#queryItems(String, Map, SchemaRef)}; the default
 * serves a provider of one.
 */
class SchemaAcceptsTest {

    private static final GroupId GROUP = GroupId.of("zSchemaAccepts");

    /** The order as integer cents, version 2: the provider's first schema. */
    static final Map<String, Object> V2 = SchemaCards.parse("""
            {"$id":"https://example.com/schemas/Order","type":"object","required":["id","cents"],
             "properties":{"id":{"type":"string"},"cents":{"type":"integer"}}}""");
    static final SchemaRef REF2 = new SchemaRef(TypedOrders.IRI, "2", SchemaCards.digest(V2));

    /** One asset whose data card conforms to two schemas: Order@2 first, then Order@1 ({@link TypedOrders}). */
    static final class TwoSchemaOrders implements AssetProvider {
        private final String asset;
        private final boolean several;
        final AtomicInteger runs = new AtomicInteger();

        /** @param several whether it answers in both schemas (else only in its first, through the default) */
        TwoSchemaOrders(String asset, boolean several) {
            this.asset = asset;
            this.several = several;
        }

        @Override
        public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
            Map<String, String> access = new LinkedHashMap<>();
            access.put("mode", "read-only");
            access.put("query", "aspace:cap/data-query");
            DataCard.declare(access, new SchemaRef(REF2.iri(), REF2.version(), ""), new SchemaRef(TypedOrders.IRI, "1", ""));
            return List.of(new AssetCard("aspace://" + group.value() + "/asset/" + asset, issuer, group, now, Duration.ofMinutes(5),
                    asset, "test://orders", "Orders", "table:orders", "PT1M", Map.of(), access));
        }

        @Override
        public QueryResult query(String name, Map<String, String> parameters) {
            return QueryResult.of(List.of(Map.of("id", "1", "cents", "12000")));
        }

        @Override
        public ItemsResult queryItems(String name, Map<String, String> parameters) {
            runs.incrementAndGet();
            return ItemsResult.of(REF2, List.of(Item.of("1", Map.of("id", "1", "cents", 12000L))), null, null);
        }

        @Override
        public ItemsResult queryItems(String name, Map<String, String> parameters, SchemaRef schema) {
            if (!several) {
                return AssetProvider.super.queryItems(name, parameters, schema);
            }
            if (schema.iri().equals(TypedOrders.IRI) && schema.version().equals("1")) {
                runs.incrementAndGet();
                return ItemsResult.of(TypedOrders.REF, List.of(Item.of("1", Map.of("id", "1", "region", "eu", "amount", "120.00"))), null, null);
            }
            if (schema.iri().equals(REF2.iri()) && schema.version().equals(REF2.version())) {
                return queryItems(name, parameters);
            }
            return ItemsResult.failed(schema, DataQueryEntries.UNKNOWN_SCHEMA, "no " + schema.iri() + "@" + schema.version());
        }
    }

    @Test
    void anAcceptsEntryNamesOneSchemaAndIsCoveredByTheHash() {
        DataQuery query = new DataQuery("h", "orders", Map.of(), "r", List.of("items", "schema:urn:a@b:c@2"));
        assertThat(query.acceptedSchema()).contains(new SchemaRef("urn:a@b:c", "2", ""));
        assertThat(new DataQuery("h", "orders", Map.of(), "r", List.of("items")).acceptedSchema()).isEmpty();
        assertThat(DataQueryEntries.acceptSchema(REF2)).isEqualTo("schema:" + TypedOrders.IRI + "@2");
        assertThatThrownBy(() -> new DataQuery("h", "o", Map.of(), "r", List.of("schema:urn:x")).acceptedSchema())
                .hasMessageContaining("schema:<iri>@<version>");
        assertThatThrownBy(() -> new DataQuery("h", "o", Map.of(), "r", List.of("schema:urn:x@1", "schema:urn:y@1")).acceptedSchema())
                .hasMessageContaining("two schemas");
        assertThat(DataQueryEntries.canonicalHash("orders", Map.of(), List.of("items", DataQueryEntries.acceptSchema(REF2))))
                .as("askers of different schemas never share a result")
                .isNotEqualTo(DataQueryEntries.canonicalHash("orders", Map.of(), List.of("items")))
                .isNotEqualTo(DataQueryEntries.canonicalHash("orders", Map.of(), List.of("items", "schema:" + TypedOrders.IRI + "@1")));
    }

    @Test
    void theDefaultAnswersAProviderOfOneSchemaOrRefusesWithUnknownSchema() {
        TypedOrders one = new TypedOrders(true);
        AssetProvider.ItemsResult own = one.queryItems("orders", Map.of(), new SchemaRef(TypedOrders.IRI, "1", ""));
        assertThat(own.schema()).isEqualTo(TypedOrders.REF);
        assertThat(own.items()).isNotEmpty();
        AssetProvider.ItemsResult other = one.queryItems("orders", Map.of(), REF2);
        assertThat(other.errorCode()).isEqualTo("unknown-schema");
        assertThat(other.error()).contains(TypedOrders.IRI + "@1").contains("@2");
        assertThat(new TypedOrders(false).queryItems("orders", Map.of(), TypedOrders.REF).errorCode())
                .as("a provider of text rows answers no schema").isEqualTo("unknown-schema");
    }

    // ------------------------------------------------------------------ through the space

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final List<ConnectorRuntime> runtimes = new ArrayList<>();
    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zSchemaAccepts",
            PeerIdentity.generate().peerId(), GROUP, Instant.EPOCH, Duration.ofDays(1), "schema-accepts",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());

    private record Wired(PeerIdentity identity, DiscoveryService discovery, ReplicatedSpace data) {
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
        return new Wired(identity, discovery, data);
    }

    private void tickAll(int rounds) {
        for (int i = 0; i < rounds; i++) {
            nodes.forEach(PeerNode::tick);
        }
    }

    private AssetCard serve(Wired conn, String name, AssetProvider provider) {
        ConnectorRuntime runtime = new ConnectorRuntime(conn.data(), conn.discovery(), conn.identity(), name, provider, GROUP,
                clock, Duration.ofMinutes(1));
        runtime.start();
        runtimes.add(runtime);
        return provider.describeAssets(GROUP, conn.identity().peerId(), clock.instant()).get(0);
    }

    @Test
    @Timeout(60)
    void anAskerChoosesASchemaAndTheProviderAnswersInItOrRefuses() throws Exception {
        Wired conn = newPeer("conn", 1);
        Wired agent = newPeer("agent", 2, "conn");
        tickAll(4);
        TwoSchemaOrders several = new TwoSchemaOrders("orders", true);
        TwoSchemaOrders first = new TwoSchemaOrders("orders.first", false);
        AssetCard card = serve(conn, "orders", several);
        AssetCard firstCard = serve(conn, "orders-first", first);
        tickAll(4);
        DataQueryClient client = new DataQueryClient(agent.data(), "analyst");
        Duration wait = Duration.ofSeconds(10);

        // no schema named: the first of conformsTo
        DataResult plain = client.items(card, Map.of(), wait).orElseThrow().result();
        assertThat(plain.schema()).isEqualTo(REF2);
        assertThat(plain.items().get(0).value()).containsKey("cents");

        // the second schema, named in accepts
        DataResult v1 = client.items(card, Map.of(), new SchemaRef(TypedOrders.IRI, "1", ""), wait).orElseThrow().result();
        assertThat(v1.errorCode()).isEmpty();
        assertThat(v1.schema()).isEqualTo(TypedOrders.REF);
        assertThat(v1.items().get(0).value()).containsEntry("amount", "120.00");
        SchemaCards cards = new SchemaCards(agent.discovery(), SchemaCards.Fetcher.none());
        assertThat(cards.check(v1, card, conn.identity().peerId())).extracting(SchemaCards.Finding::kind)
                .as("a schema the data card lists is declared").doesNotContain("not-declared", "issuer");

        // a schema the data card does not list: refused before the provider runs
        int runs = several.runs.get();
        DataResult unknown = client.items(card, Map.of(), new SchemaRef(TypedOrders.IRI, "9", ""), wait).orElseThrow().result();
        assertThat(unknown.errorCode()).isEqualTo("unknown-schema");
        assertThat(unknown.items()).isEmpty();
        assertThat(unknown.error()).contains(TypedOrders.IRI + "@9");
        assertThat(several.runs.get()).isEqualTo(runs);

        // a schema the card lists but the provider cannot answer in (the default of a provider of one schema)
        DataResult refused = client.items(firstCard, Map.of(), new SchemaRef(TypedOrders.IRI, "1", ""), wait).orElseThrow().result();
        assertThat(refused.errorCode()).isEqualTo("unknown-schema");
        assertThat(client.items(firstCard, Map.of(), REF2, wait).orElseThrow().result().schema()).isEqualTo(REF2);
    }
}
