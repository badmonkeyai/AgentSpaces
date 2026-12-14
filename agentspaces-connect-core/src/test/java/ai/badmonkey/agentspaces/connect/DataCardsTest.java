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
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataResult;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.Item;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Data cards (srad/a2ui-remix.md §6.3.5, RMX-T-08) and the reader's trust checks on typed results
 * (RMX-Q-SEC-09, {@link TypedResultTrustTest} covers the space path): canonical JSON and the digest,
 * local-first resolution, the digest check, the cache by digest, and the conflict finding.
 */
class DataCardsTest {

    private final GroupId group = GroupId.of("zCards");
    private final PeerId publisher = PeerIdentity.generate().peerId();
    private final Instant now = Instant.parse("2026-12-14T00:00:00Z");

    /** A fake swarm and a fake cache. */
    private final Map<String, byte[]> swarm = new HashMap<>();
    private final AtomicInteger fetches = new AtomicInteger();
    private final List<AssetCard> local = new ArrayList<>();
    private final List<AssetCard> remote = new ArrayList<>();
    private final AtomicInteger remoteAsks = new AtomicInteger();

    private DataCards resolver() {
        return new DataCards(new DataCards.Cards() {
            @Override
            public List<AssetCard> local(String shape) {
                return local.stream().filter(c -> c.shape().equals(shape)).toList();
            }

            @Override
            public List<AssetCard> remote(String shape) {
                remoteAsks.incrementAndGet();
                return remote.stream().filter(c -> c.shape().equals(shape)).toList();
            }
        }, root -> {
            fetches.incrementAndGet();
            return Optional.ofNullable(swarm.get(root));
        }, null, peer -> true);
    }

    private AssetCard publish(Map<String, Object> schema, String version, PeerId issuer, Map<String, String> renderings) {
        DataCards.Bundle bundle = DataCards.bundle(TypedOrders.IRI, version, schema, renderings);
        byte[] bytes = bundle.toBytes();
        String root = "zRoot" + swarm.size();
        swarm.put(root, bytes);
        SchemaRef ref = new SchemaRef(TypedOrders.IRI, version, DataCards.digest(schema));
        return DataCards.card(group, issuer, now, Duration.ofHours(1), "Order", "An order", ref, root, bytes.length,
                List.copyOf(renderings.keySet()), List.of("id"), Map.of());
    }

    @Test
    void canonicalJsonSortsMembersEscapesTextAndPrintsNumbersAsJcsDoes() {
        Map<String, Object> doc = new java.util.LinkedHashMap<>();
        doc.put("b", List.of(1, 2.5, -0.5, 1.0, 1e21, 1e-7, 0.000001, 123.456, 100.0));
        doc.put("a", "line\nquote\" back\\ tab\t ctl\u0001 é €");
        doc.put("", true);
        doc.put("é", null);
        assertThat(DataCards.canonicalJson(doc)).isEqualTo(
                "{\"\":true,\"a\":\"line\\nquote\\\" back\\\\ tab\\t ctl\\u0001 é €\","
                        + "\"b\":[1,2.5,-0.5,1,1e+21,1e-7,0.000001,123.456,100],\"é\":null}");
        assertThat(DataCards.digest(DataCards.parse("{ \"b\" : 1, \"a\" : [ true ] }")))
                .isEqualTo(DataCards.textDigest("{\"a\":[true],\"b\":1}"))
                .startsWith("sha256:");
        assertThat(DataCards.versionOf("sha256:0123456789abcdef")).isEqualTo("0123456789ab");
    }

    @Test
    void aCardResolvesLocalFirstVerifiesItsBundleAndIsCachedByDigest() {
        AssetCard card = publish(TypedOrders.SCHEMA, "1", publisher,
                Map.of(DataCards.JSON_LD, "{\"@context\":{}}"));
        local.add(card);
        assertThat(card.shape()).isEqualTo("schema:" + TypedOrders.IRI + "@1");
        assertThat(card.asset()).isEqualTo("schema.Order");
        assertThat(card.access()).containsEntry("kind", "schema").containsEntry("digest", TypedOrders.REF.digest())
                .containsEntry("renderings", "application/schema+json,application/ld+json")
                .containsEntry("identity", "id").containsEntry("mode", "read-only");
        DataCards cards = resolver();
        Optional<DataCards.Resolved> resolved = cards.resolve(TypedOrders.REF);
        assertThat(resolved).isPresent();
        assertThat(resolved.get().schema()).isEqualTo(TypedOrders.SCHEMA);
        assertThat(resolved.get().renderings()).containsKeys(DataCards.CANONICAL, DataCards.JSON_LD);
        assertThat(remoteAsks).as("found in the local cache, no query").hasValue(0);
        // a second card of the same IRI, version and digest is interchangeable: no second fetch
        AssetCard twin = publish(TypedOrders.SCHEMA, "1", PeerIdentity.generate().peerId(), Map.of());
        assertThat(cards.verify(twin)).isPresent();
        assertThat(cards.resolve(TypedOrders.IRI, "1")).isPresent();
        assertThat(fetches).as("cached by digest").hasValue(1);
        assertThat(cards.findings()).isEmpty();
    }

    @Test
    void aCardMissingLocallyIsFoundByAScopedQuery() {
        remote.add(publish(TypedOrders.SCHEMA, "1", publisher, Map.of()));
        DataCards cards = resolver();
        assertThat(cards.resolve(TypedOrders.REF)).isPresent();
        assertThat(remoteAsks).hasValue(1);
        assertThat(resolver().resolve(new SchemaRef(TypedOrders.IRI, "2", TypedOrders.REF.digest()))).isEmpty();
    }

    @Test
    void oneIriAndVersionWithTwoDigestsRaisesAConflict() {
        local.add(publish(TypedOrders.SCHEMA, "1", publisher, Map.of()));
        Map<String, Object> other = DataCards.parse("{\"type\":\"object\",\"title\":\"Order, edited\"}");
        local.add(publish(other, "1", PeerIdentity.generate().peerId(), Map.of()));
        List<DataCards.Finding> raised = new ArrayList<>();
        DataCards cards = new DataCards(new DataCards.Cards() {
            @Override
            public List<AssetCard> local(String shape) {
                return local;
            }

            @Override
            public List<AssetCard> remote(String shape) {
                return List.of();
            }
        }, root -> Optional.ofNullable(swarm.get(root)), raised::add, null);
        assertThat(cards.resolve(TypedOrders.IRI, "1")).as("no pick between two digests").isEmpty();
        assertThat(raised).hasSize(1);
        assertThat(raised.get(0).kind()).isEqualTo("conflict");
        assertThat(raised.get(0).digests()).containsExactlyInAnyOrder(TypedOrders.REF.digest(), DataCards.digest(other));
        // a reference that names its digest still resolves to the card that carries it
        assertThat(cards.resolve(TypedOrders.REF)).isPresent();
        assertThat(cards.findings()).hasSize(1);
    }

    @Test
    void aBundleThatFailsItsDigestIsRefusedAndABadRenderingIsDropped() {
        AssetCard card = publish(TypedOrders.SCHEMA, "1", publisher, Map.of(DataCards.JSON_LD, "{}"));
        String root = card.access().get("root");
        // the swarm serves a schema someone edited after the card was signed
        Map<String, Object> edited = new HashMap<>(TypedOrders.SCHEMA);
        edited.put("title", "Something else");
        swarm.put(root, DataCards.bundle(TypedOrders.IRI, "1", edited, Map.of()).toBytes());
        DataCards cards = resolver();
        assertThat(cards.verify(card)).isEmpty();
        assertThat(cards.findings()).extracting(DataCards.Finding::kind).containsExactly("digest");

        // a rendering whose text no longer matches its manifest digest is left out
        DataCards.Bundle honest = DataCards.bundle(TypedOrders.IRI, "1", TypedOrders.SCHEMA, Map.of(DataCards.JSON_LD, "{}"));
        Map<String, DataCards.Bundle.Rendering> tampered = new HashMap<>(honest.renderings());
        tampered.put(DataCards.JSON_LD, new DataCards.Bundle.Rendering(tampered.get(DataCards.JSON_LD).digest(), "{\"x\":1}"));
        swarm.put(root, new DataCards.Bundle(TypedOrders.IRI, "1", TypedOrders.SCHEMA, tampered).toBytes());
        DataCards fresh = resolver();
        Optional<DataCards.Resolved> resolved = fresh.verify(card);
        assertThat(resolved).isPresent();
        assertThat(resolved.get().renderings()).containsOnlyKeys(DataCards.CANONICAL);
        assertThat(fresh.findings()).extracting(DataCards.Finding::kind).containsExactly("digest");
        swarm.put(root, "not json".getBytes(StandardCharsets.UTF_8));
        assertThat(resolver().verify(card)).isEmpty();
    }

    @Test
    void aReaderChecksAResultsIssuerDigestAndItemsWithoutGuessing() {
        local.add(publish(TypedOrders.SCHEMA, "1", publisher, Map.of()));
        DataCards cards = resolver();
        PeerId connector = PeerIdentity.generate().peerId();
        AssetCard asset = new TypedOrders(true).describeAssets(group, connector, now).get(0);
        DataResult result = TypedResultsRecordsTest.typedResult();
        assertThat(cards.check(result, asset, connector)).isEmpty();

        // from another peer than the card's issuer
        assertThat(cards.check(result, asset, PeerIdentity.generate().peerId()))
                .extracting(DataCards.Finding::kind).containsExactly("issuer");

        // a digest no verified card carries
        DataResult forged = new DataResult("h", "orders", List.of(), null, "x",
                new SchemaRef(TypedOrders.IRI, "1", "sha256:00"), result.items(), null, null, "");
        assertThat(cards.check(forged, asset, connector)).extracting(DataCards.Finding::kind).contains("digest");

        // one item breaks the schema: it is reported by key, the others stand, no type is guessed
        List<Item> items = new ArrayList<>(result.items());
        items.add(new Item("9", "r1", null, false, Map.of("id", "9", "region", "eu", "amount", 12.5, "qty", "two")));
        items.add(new Item("10", "r1", null, false, Map.of("id", "10", "region", "eu", "amount", "1.5", "placed", "14/12/2026")));
        items.add(new Item("11", "r1", null, false, Map.of("id", "11")));
        items.add(Item.tombstone("12", "r2", null));
        DataResult mixed = new DataResult("h", "orders", List.of(), null, "x", TypedOrders.REF, items, null, null, "");
        List<DataCards.Finding> findings = cards.check(mixed, asset, connector);
        assertThat(findings).extracting(DataCards.Finding::key).containsExactly("9", "10", "11");
        assertThat(findings).allMatch(f -> f.kind().equals("schema"));
        assertThat(findings.get(0).detail()).contains("amount is not string").contains("qty is not integer");
        assertThat(findings.get(1).detail()).contains("placed is not a date");
        assertThat(findings.get(2).detail()).contains("region is required").contains("amount is required");
    }
}
