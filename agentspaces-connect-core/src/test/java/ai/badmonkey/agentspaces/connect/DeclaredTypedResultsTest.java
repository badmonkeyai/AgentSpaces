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
import ai.badmonkey.agentspaces.connect.annotation.AssetDescriptor;
import ai.badmonkey.agentspaces.connect.annotation.AssetQuery;
import ai.badmonkey.agentspaces.connect.annotation.AssetSource;
import ai.badmonkey.agentspaces.connect.annotation.Assets;
import ai.badmonkey.agentspaces.connect.annotation.Limit;
import ai.badmonkey.agentspaces.connect.annotation.Param;
import ai.badmonkey.agentspaces.connect.spi.AnnotationAssetReader;
import ai.badmonkey.agentspaces.connect.spi.AssetDeclaration;
import ai.badmonkey.agentspaces.discovery.AdCache;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.AdvertisementSigner;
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
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Review drift D2 of srad/a2ui-remix.md §10.11: a declared connector ({@code @AssetSource}) has a typed path (SPEC
 * §6.1a). A typed {@code @AssetQuery} lists {@code results=items} and its schema on its card and answers typed items
 * under a schema the binder derives from the element type; a method that returns an {@code ItemsResult} names its own;
 * a text asker gets the same rows as before; an untyped query and the old declaration constructor are unchanged.
 */
class DeclaredTypedResultsTest {

    private static final GroupId GROUP = GroupId.of("zDeclaredTyped");
    private static final PeerId PEER = PeerId.of("12D3KooWDeclaredTyped");
    private static final Instant NOW = Instant.parse("2026-12-14T12:00:00Z");
    private static final String CLAIM_IRI = "https://example.org/schema/claim";

    public enum Status { OPEN, CLOSED }

    public record Address(String city, String country) {
    }

    public record Claim(String id, BigDecimal amount, Status status, LocalDate filed, Instant updated, int priority,
                        boolean urgent, List<String> tags, Address address, String note) {
    }

    @AssetSource(name = "claims", description = "Insurance claims")
    public static class ClaimsSource {
        final List<Claim> claims = List.of(
                new Claim("c-1", new BigDecimal("1200.50"), Status.OPEN, LocalDate.parse("2026-11-02"),
                        Instant.parse("2026-12-01T09:30:00Z"), 2, true, List.of("water", "kitchen"), new Address("Lyon", "FR"), null),
                new Claim("c-2", new BigDecimal("80"), Status.CLOSED, LocalDate.parse("2026-10-20"),
                        Instant.parse("2026-11-15T16:00:00Z"), 5, false, List.of(), new Address("Porto", "PT"), "paid"));

        @AssetQuery(name = "claims.typed", description = "Claims, typed", typed = true)
        public List<Claim> typed(@Param(value = "status", required = false) Optional<Status> status, @Limit int limit) {
            return claims.stream().filter(c -> status.map(s -> s == c.status()).orElse(true)).toList();
        }

        @AssetQuery(name = "claims.named", schema = CLAIM_IRI + "@3", key = "note")
        public Claim[] named() {
            return claims.toArray(Claim[]::new);
        }

        @AssetQuery(name = "claims.own", schema = CLAIM_IRI + "@7")
        public AssetProvider.ItemsResult own(@Limit int limit) {
            return AssetProvider.ItemsResult.of(new SchemaRef(CLAIM_IRI, "7", "sha256:feed"),
                    List.of(Item.of("k-1", Map.of("amount", "1.00")), Item.of("k-2", Map.of("amount", "2.00")),
                            Item.of("k-3", Map.of("amount", "3.00"))), new DataQueryEntries.Page("k-3", false, 3L), NOW);
        }

        @AssetQuery(name = "claims.text")
        public List<Claim> text() {
            return claims;
        }

        @Assets
        public List<AssetDescriptor> dynamic() {
            return List.of(AssetDescriptor.named("claims.dynamic")
                    .query((params, limit) -> AssetProvider.ItemsResult.of(new SchemaRef(CLAIM_IRI, "9", "sha256:beef"),
                            List.of(Item.of("d-1", Map.of("amount", 4L))), null, null))
                    .access(DataQueryEntries.RESULTS, DataQueryEntries.ITEMS)
                    .access(DataQueryEntries.CONFORMS_TO, CLAIM_IRI + "@9")
                    .build());
        }
    }

    private static Map<String, AssetCard> cards(AssetProvider provider) {
        Map<String, AssetCard> out = new HashMap<>();
        provider.describeAssets(GROUP, PEER, NOW).forEach(c -> out.put(c.asset(), c));
        return out;
    }

    @Test
    void aTypedQueryListsItsResultsAndSchemaOnItsCardAndAnUntypedOneDoesNot() {
        Map<String, AssetCard> cards = cards(ConnectorBinder.bind(new ClaimsSource()));

        AssetCard typed = cards.get("claims.typed");
        assertThat(typed.access()).containsEntry(DataQueryEntries.RESULTS, DataQueryEntries.ITEMS);
        assertThat(typed.access().get(DataQueryEntries.CONFORMS_TO)).matches("claims#claims\\.typed@[0-9a-f]{12}#sha256:[0-9a-f]{64}");
        assertThat(typed.shape()).isEqualTo("query:typed");   // the card keeps its own shape
        assertThat(cards.get("claims.named").access()).containsEntry(DataQueryEntries.CONFORMS_TO, CLAIM_IRI + "@3#" + DataCard.of(cards.get("claims.named")).conformsTo().get(0).digest());
        assertThat(cards.get("claims.own").access()).containsEntry(DataQueryEntries.RESULTS, DataQueryEntries.ITEMS)
                .containsEntry(DataQueryEntries.CONFORMS_TO, CLAIM_IRI + "@7");
        assertThat(cards.get("claims.dynamic").access()).containsEntry(DataQueryEntries.RESULTS, DataQueryEntries.ITEMS);
        assertThat(cards.get("claims.text").access()).doesNotContainKeys(DataQueryEntries.RESULTS, DataQueryEntries.CONFORMS_TO);
    }

    @Test
    void aTypedQueryAnswersItemsWhoseValuesKeepTheirTypes() {
        AssetProvider provider = ConnectorBinder.bind(new ClaimsSource());
        AssetCard card = cards(provider).get("claims.typed");

        AssetProvider.ItemsResult answer = provider.queryItems("claims.typed", Map.of("status", "open"));

        assertThat(answer.error()).isNull();
        assertThat(DataCard.of(card).declared(answer.schema())).as("the answer names the schema its data card declares").isPresent();
        assertThat(answer.schema().digest()).startsWith("sha256:" + answer.schema().version());   // the version: 12 hex digits
        assertThat(answer.items()).hasSize(1);
        Item item = answer.items().get(0);
        assertThat(item.key()).isEqualTo("c-1");
        assertThat(item.value()).containsEntry("amount", "1200.50").containsEntry("status", "OPEN")
                .containsEntry("filed", "2026-11-02").containsEntry("updated", "2026-12-01T09:30:00Z")
                .containsEntry("priority", 2L).containsEntry("urgent", true)
                .containsEntry("tags", List.of("water", "kitchen"))
                .containsEntry("address", Map.of("city", "Lyon", "country", "FR"))
                .doesNotContainKey("note");
        assertThat(item.as(Claim.class).amount()).isEqualByComparingTo("1200.50");
        assertThat(item.as(Claim.class).filed()).isEqualTo(LocalDate.parse("2026-11-02"));
    }

    @Test
    void aTextAskerGetsTheSameRowsFromATypedQueryAsFromAnUntypedOne() {
        AssetProvider provider = ConnectorBinder.bind(new ClaimsSource());

        AssetProvider.QueryResult typed = provider.query("claims.typed", Map.of());
        AssetProvider.QueryResult text = provider.query("claims.text", Map.of());

        assertThat(typed.error()).isNull();
        assertThat(typed.rows()).isEqualTo(text.rows());
        assertThat(typed.rows().get(0)).containsEntry("amount", "1200.50").containsEntry("priority", "2");
        assertThat(provider.queryItems("claims.text", Map.of())).as("an untyped asset answers text rows").isNull();
    }

    @Test
    void aNamedSchemaAndKeyAndAMethodsOwnItemsResultAreKept() {
        AssetProvider provider = ConnectorBinder.bind(new ClaimsSource());

        AssetProvider.ItemsResult named = provider.queryItems("claims.named", Map.of());
        assertThat(named.schema().iri()).isEqualTo(CLAIM_IRI);
        assertThat(named.schema().version()).isEqualTo("3");
        assertThat(named.items()).extracting(Item::key).containsExactly("1", "paid");   // no note: its position

        AssetProvider.ItemsResult own = provider.queryItems("claims.own", Map.of("limit", "2"));
        assertThat(own.schema()).isEqualTo(new SchemaRef(CLAIM_IRI, "7", "sha256:feed"));
        assertThat(own.items()).extracting(Item::key).containsExactly("k-1", "k-2");
        assertThat(own.asOf()).isEqualTo(NOW);
        assertThat(provider.query("claims.own", Map.of()).rows()).extracting(r -> r.get("amount"))
                .containsExactly("1.00", "2.00", "3.00");

        AssetProvider.ItemsResult dynamic = provider.queryItems("claims.dynamic", Map.of());
        assertThat(dynamic.schema().version()).isEqualTo("9");
        assertThat(dynamic.items()).extracting(Item::key).containsExactly("d-1");
    }

    @Test
    void aTypedRefusalCarriesItsCodeAndNamesNoValue() {
        AssetProvider provider = ConnectorBinder.bind(new ClaimsSource());

        AssetProvider.ItemsResult unknown = provider.queryItems("claims.typed", Map.of("region", "secret-region"));
        assertThat(unknown.errorCode()).isEqualTo("unknown-parameter");
        assertThat(unknown.error()).contains("region").doesNotContain("secret-region");
        assertThat(unknown.schema().iri()).isEqualTo("claims#claims.typed");

        AssetProvider.ItemsResult invalid = provider.queryItems("claims.typed", Map.of("status", "lost"));
        assertThat(invalid.errorCode()).isEqualTo("invalid");
        assertThat(invalid.items()).isEmpty();
    }

    @Test
    void theOldDeclarationConstructorStillAnswersTextOnly() throws Exception {
        AssetDeclaration read = new AnnotationAssetReader().read(ClaimsSource.class).orElseThrow();
        AssetDeclaration.Query typed = read.queries().stream().filter(q -> q.name().equals("claims.typed")).findFirst().orElseThrow();
        assertThat(typed.typed()).isTrue();
        AssetDeclaration.Query old = new AssetDeclaration.Query(typed.method(), typed.name(), typed.description(), typed.shape(),
                typed.uri(), typed.freshness(), typed.maxRows(), typed.parameters());
        assertThat(old.typed()).isFalse();
        assertThat(old.schema()).isEmpty();
        AssetProvider provider = ConnectorBinder.bind(new ClaimsSource(), new AssetDeclaration(read.source(), List.of(old),
                List.of(), null, null));
        assertThat(cards(provider).get("claims.typed").access()).doesNotContainKey(DataQueryEntries.RESULTS);
        assertThat(provider.queryItems("claims.typed", Map.of())).isNull();
    }

    // ------------------------------------------------------------------ through the space

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zDeclaredTyped",
            PeerIdentity.generate().peerId(), GROUP, Instant.EPOCH, Duration.ofDays(1), "declared-typed",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private ConnectorRuntime connector;
    private ConnectorRuntime schemaRuntime;

    private record Wired(PeerIdentity identity, DiscoveryService discovery, ReplicatedSpace data) {
    }

    @AfterEach
    void tearDown() {
        if (connector != null) {
            connector.close();
        }
        if (schemaRuntime != null) {
            schemaRuntime.close();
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
        return new Wired(identity, discovery, data);
    }

    private void tickAll(int rounds) {
        for (int i = 0; i < rounds; i++) {
            nodes.forEach(PeerNode::tick);
        }
    }

    @Test
    @Timeout(60)
    void anAskerReadsTypedItemsThroughTheRuntimeAndTheyHoldAgainstTheDerivedDataCard() throws Exception {
        Wired conn = newPeer("conn", 1);
        Wired agent = newPeer("agent", 2, "conn");
        tickAll(4);
        DeclaredAssetProvider provider = (DeclaredAssetProvider) ConnectorBinder.bind(new ClaimsSource());
        connector = new ConnectorRuntime(conn.data(), conn.discovery(), conn.identity(), "claims",
                provider, GROUP, clock, Duration.ofMinutes(1));
        connector.start();
        // the provider's typing documents served as schema cards by a runtime of their own, as a connector host runs it (D23)
        assertThat(provider.schemas()).extracting(SchemaCards.Schema::name).containsExactlyInAnyOrder("claims.typed", "claims.named");
        schemaRuntime = new ConnectorRuntime(conn.data(), conn.discovery(), conn.identity(), "claims-schemas",
                SchemaCards.Server.of(provider, Duration.ofHours(1)), GROUP, clock, Duration.ofMinutes(1));
        schemaRuntime.start();
        tickAll(4);

        AssetCard card = provider.describeAssets(GROUP, conn.identity().peerId(), clock.instant()).stream()
                .filter(c -> c.asset().equals("claims.typed")).findFirst().orElseThrow();
        DataQueryClient client = new DataQueryClient(agent.data(), "analyst");
        Optional<DataQueryClient.Fetched> fetched = client.items(card, Map.of(), Duration.ofSeconds(10));

        assertThat(fetched).isPresent();
        assertThat(fetched.get().result().typed()).isTrue();
        assertThat(fetched.get().result().rows()).as("a typed answer carries no rows").isEmpty();
        assertThat(fetched.get().as(Claim.class)).extracting(Claim::id).containsExactly("c-1", "c-2");
        assertThat(connector.typedAnswers()).isEqualTo(1);
        // the reader resolves the schema by query to its schema card, with no content swarm anywhere
        SchemaCards cards = new SchemaCards(agent.discovery(), SchemaCards.Fetcher.none(),
                SchemaCards.Querier.of(new DataQueryClient(agent.data(), "schema-reader"), Duration.ofSeconds(10)));
        assertThat(cards.check(fetched.get().result(), card, conn.identity().peerId())).isEmpty();
        SchemaCards.Resolved resolved = cards.resolve(fetched.get().result().schema()).orElseThrow();
        assertThat(resolved.card().servedByQuery()).isTrue();
        assertThat(resolved.card().card().issuer()).isEqualTo(conn.identity().peerId());
        assertThat(cards.rendering(resolved, SchemaCard.MALLI)).hasValueSatisfying(m -> assertThat(m).startsWith("[:map"));

        // a text asker of the same asset still gets text rows
        Optional<DataQueryClient.Fetched> rows = client.fetch("claims.typed", Map.of(), Duration.ofSeconds(10));
        assertThat(rows).isPresent();
        assertThat(rows.get().result().typed()).isFalse();
        assertThat(rows.get().result().rows()).extracting(r -> r.get("id")).containsExactly("c-1", "c-2");
    }
}
