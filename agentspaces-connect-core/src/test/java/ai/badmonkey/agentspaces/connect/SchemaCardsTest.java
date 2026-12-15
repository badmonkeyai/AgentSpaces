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
 * Schema cards and data cards (SPEC §6.1a, D23) and the reader's trust checks on typed results
 * ({@link TypedResultTrustTest} covers the space path): canonical JSON and the digest, local-first
 * resolution by bundle and by query, the digest check, the cache by digest, the conflict finding,
 * a data card's conformsTo, and the served schema cards with their renderings.
 */
class SchemaCardsTest {

    private final GroupId group = GroupId.of("zCards");
    private final PeerId publisher = PeerIdentity.generate().peerId();
    private final Instant now = Instant.parse("2026-12-14T00:00:00Z");

    /** A fake swarm and a fake cache. */
    private final Map<String, byte[]> swarm = new HashMap<>();
    private final AtomicInteger fetches = new AtomicInteger();
    private final List<AssetCard> local = new ArrayList<>();
    private final List<AssetCard> remote = new ArrayList<>();
    private final AtomicInteger remoteAsks = new AtomicInteger();

    private SchemaCards resolver() {
        return new SchemaCards(new SchemaCards.Cards() {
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
        SchemaCards.Bundle bundle = SchemaCards.bundle(TypedOrders.IRI, version, schema, renderings);
        byte[] bytes = bundle.toBytes();
        String root = "zRoot" + swarm.size();
        swarm.put(root, bytes);
        SchemaRef ref = new SchemaRef(TypedOrders.IRI, version, SchemaCards.digest(schema));
        return SchemaCard.card(group, issuer, now, Duration.ofHours(1), "Order", "An order", ref, root, bytes.length,
                List.copyOf(renderings.keySet()), List.of("id"), Map.of());
    }

    @Test
    void canonicalJsonSortsMembersEscapesTextAndPrintsNumbersAsJcsDoes() {
        Map<String, Object> doc = new java.util.LinkedHashMap<>();
        doc.put("b", List.of(1, 2.5, -0.5, 1.0, 1e21, 1e-7, 0.000001, 123.456, 100.0));
        doc.put("a", "line\nquote\" back\\ tab\t ctl\u0001 é €");
        doc.put("", true);
        doc.put("é", null);
        assertThat(SchemaCards.canonicalJson(doc)).isEqualTo(
                "{\"\":true,\"a\":\"line\\nquote\\\" back\\\\ tab\\t ctl\\u0001 é €\","
                        + "\"b\":[1,2.5,-0.5,1,1e+21,1e-7,0.000001,123.456,100],\"é\":null}");
        assertThat(SchemaCards.digest(SchemaCards.parse("{ \"b\" : 1, \"a\" : [ true ] }")))
                .isEqualTo(SchemaCards.textDigest("{\"a\":[true],\"b\":1}"))
                .startsWith("sha256:");
        assertThat(SchemaCards.versionOf("sha256:0123456789abcdef")).isEqualTo("0123456789ab");
    }

    @Test
    void aCardResolvesLocalFirstVerifiesItsBundleAndIsCachedByDigest() {
        AssetCard card = publish(TypedOrders.SCHEMA, "1", publisher,
                Map.of(SchemaCard.JSON_LD, "{\"@context\":{}}"));
        local.add(card);
        assertThat(card.shape()).isEqualTo("schema:" + TypedOrders.IRI + "@1");
        assertThat(card.asset()).isEqualTo("schema.Order@1~" + publisher.value());
        assertThat(card.id()).as("the issuer is part of the id").endsWith("/asset/schema.Order@1~" + publisher.value());
        assertThat(card.access()).containsEntry("kind", "schema").containsEntry("digest", TypedOrders.REF.digest())
                .containsEntry("renderings", "application/schema+json,application/ld+json")
                .containsEntry("identity", "id").containsEntry("mode", "read-only");
        SchemaCards cards = resolver();
        Optional<SchemaCards.Resolved> resolved = cards.resolve(TypedOrders.REF);
        assertThat(resolved).isPresent();
        assertThat(resolved.get().schema()).isEqualTo(TypedOrders.SCHEMA);
        assertThat(resolved.get().renderings()).containsKeys(SchemaCard.CANONICAL, SchemaCard.JSON_LD);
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
        SchemaCards cards = resolver();
        assertThat(cards.resolve(TypedOrders.REF)).isPresent();
        assertThat(remoteAsks).hasValue(1);
        assertThat(resolver().resolve(new SchemaRef(TypedOrders.IRI, "2", TypedOrders.REF.digest()))).isEmpty();
    }

    @Test
    void oneIriAndVersionWithTwoDigestsRaisesAConflict() {
        local.add(publish(TypedOrders.SCHEMA, "1", publisher, Map.of()));
        Map<String, Object> other = SchemaCards.parse("{\"type\":\"object\",\"title\":\"Order, edited\"}");
        local.add(publish(other, "1", PeerIdentity.generate().peerId(), Map.of()));
        List<SchemaCards.Finding> raised = new ArrayList<>();
        SchemaCards cards = new SchemaCards(new SchemaCards.Cards() {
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
        assertThat(raised.get(0).digests()).containsExactlyInAnyOrder(TypedOrders.REF.digest(), SchemaCards.digest(other));
        // a reference that names its digest still resolves to the card that carries it
        assertThat(cards.resolve(TypedOrders.REF)).isPresent();
        assertThat(cards.findings()).hasSize(1);
    }

    @Test
    void aBundleThatFailsItsDigestIsRefusedAndABadRenderingIsDropped() {
        AssetCard card = publish(TypedOrders.SCHEMA, "1", publisher, Map.of(SchemaCard.JSON_LD, "{}"));
        String root = card.access().get("root");
        // the swarm serves a schema someone edited after the card was signed
        Map<String, Object> edited = new HashMap<>(TypedOrders.SCHEMA);
        edited.put("title", "Something else");
        swarm.put(root, SchemaCards.bundle(TypedOrders.IRI, "1", edited, Map.of()).toBytes());
        SchemaCards cards = resolver();
        assertThat(cards.verify(card)).isEmpty();
        assertThat(cards.findings()).extracting(SchemaCards.Finding::kind).containsExactly("digest");

        // a rendering whose text no longer matches its manifest digest is left out
        SchemaCards.Bundle honest = SchemaCards.bundle(TypedOrders.IRI, "1", TypedOrders.SCHEMA, Map.of(SchemaCard.JSON_LD, "{}"));
        Map<String, SchemaCards.Bundle.Rendering> tampered = new HashMap<>(honest.renderings());
        tampered.put(SchemaCard.JSON_LD, new SchemaCards.Bundle.Rendering(tampered.get(SchemaCard.JSON_LD).digest(), "{\"x\":1}"));
        swarm.put(root, new SchemaCards.Bundle(TypedOrders.IRI, "1", TypedOrders.SCHEMA, tampered).toBytes());
        SchemaCards fresh = resolver();
        Optional<SchemaCards.Resolved> resolved = fresh.verify(card);
        assertThat(resolved).isPresent();
        assertThat(resolved.get().renderings()).containsOnlyKeys(SchemaCard.CANONICAL);
        assertThat(fresh.findings()).extracting(SchemaCards.Finding::kind).containsExactly("digest");
        swarm.put(root, "not json".getBytes(StandardCharsets.UTF_8));
        assertThat(resolver().verify(card)).isEmpty();
    }

    @Test
    void aReaderChecksAResultsIssuerDigestAndItemsWithoutGuessing() {
        local.add(publish(TypedOrders.SCHEMA, "1", publisher, Map.of()));
        SchemaCards cards = resolver();
        PeerId connector = PeerIdentity.generate().peerId();
        AssetCard asset = new TypedOrders(true).describeAssets(group, connector, now).get(0);
        DataResult result = TypedResultsRecordsTest.typedResult();
        assertThat(cards.check(result, asset, connector)).isEmpty();

        // from another peer than the card's issuer
        assertThat(cards.check(result, asset, PeerIdentity.generate().peerId()))
                .extracting(SchemaCards.Finding::kind).containsExactly("issuer");

        // a digest no verified card carries
        DataResult forged = new DataResult("h", "orders", List.of(), null, "x",
                new SchemaRef(TypedOrders.IRI, "1", "sha256:00"), result.items(), null, null, "");
        assertThat(cards.check(forged, asset, connector)).extracting(SchemaCards.Finding::kind).contains("digest");

        // a data card that pins the digest refuses another one as not declared, before any schema card is read
        Map<String, String> pinnedAccess = new java.util.LinkedHashMap<>(asset.access());
        DataCard.declare(pinnedAccess, TypedOrders.REF);
        AssetCard pinned = new AssetCard(asset.id(), asset.issuer(), asset.group(), asset.issued(), asset.ttl(), asset.asset(),
                asset.uri(), asset.description(), asset.shape(), asset.freshness(), asset.costHints(), pinnedAccess);
        assertThat(cards.check(result, pinned, connector)).isEmpty();
        assertThat(cards.check(forged, pinned, connector)).extracting(SchemaCards.Finding::kind).containsExactly("not-declared");

        // no schema card published for the schema at all: nothing contradicts the result, which stands unchecked
        local.clear();
        SchemaCards none = resolver();
        assertThat(none.check(result, asset, connector)).extracting(SchemaCards.Finding::kind).containsExactly("unresolved");
        assertThat(none.check(result, asset, connector)).as("the reader is told each time")
                .extracting(SchemaCards.Finding::kind).containsExactly("unresolved");
        assertThat(none.findings()).as("the finding is raised once").hasSize(1);

        // a card of the result's digest is published, but its bundle cannot be fetched now: unresolved, not forged
        local.add(publish(TypedOrders.SCHEMA, "1", publisher, Map.of()));
        Map<String, byte[]> held = new HashMap<>(swarm);
        swarm.clear();
        assertThat(resolver().check(result, asset, connector)).extracting(SchemaCards.Finding::kind)
                .containsExactly("unresolved");
        swarm.putAll(held);

        // one item breaks the schema: it is reported by key, the others stand, no type is guessed
        List<Item> items = new ArrayList<>(result.items());
        items.add(new Item("9", "r1", null, false, Map.of("id", "9", "region", "eu", "amount", 12.5, "qty", "two")));
        items.add(new Item("10", "r1", null, false, Map.of("id", "10", "region", "eu", "amount", "1.5", "placed", "14/12/2026")));
        items.add(new Item("11", "r1", null, false, Map.of("id", "11")));
        items.add(Item.tombstone("12", "r2", null));
        DataResult mixed = new DataResult("h", "orders", List.of(), null, "x", TypedOrders.REF, items, null, null, "");
        List<SchemaCards.Finding> findings = cards.check(mixed, asset, connector);
        assertThat(findings).extracting(SchemaCards.Finding::key).containsExactly("9", "10", "11");
        assertThat(findings).allMatch(f -> f.kind().equals("schema"));
        assertThat(findings.get(0).detail()).contains("amount is not string").contains("qty is not integer");
        assertThat(findings.get(1).detail()).contains("placed is not a date");
        assertThat(findings.get(2).detail()).contains("region is required").contains("amount is required");
    }

    @Test
    void aDataCardNamesZeroOrMoreSchemasInConformsTo() {
        List<SchemaRef> refs = DataCard.parse(" urn:a@1, jdbc:pg://h/db#orders@0123456789ab#sha256:abcd , https://x/s/Claim ,,urn:b@2#sha256:ff");
        assertThat(refs).containsExactly(new SchemaRef("urn:a", "1", ""),
                new SchemaRef("jdbc:pg://h/db#orders", "0123456789ab", "sha256:abcd"),
                new SchemaRef("https://x/s/Claim", "", ""), new SchemaRef("urn:b", "2", "sha256:ff"));
        assertThat(DataCard.parse(DataCard.format(refs))).isEqualTo(refs);
        assertThat(DataCard.parse("")).isEmpty();

        Map<String, String> access = new java.util.LinkedHashMap<>();
        DataCard.declare(access, List.of());
        assertThat(access).containsExactly(Map.entry(DataQueryEntries.RESULTS, DataQueryEntries.ITEMS));
        DataCard.declare(access, TypedOrders.REF, new SchemaRef("urn:b", "2", ""));
        assertThat(access).containsEntry(DataQueryEntries.CONFORMS_TO, TypedOrders.IRI + "@1#" + TypedOrders.REF.digest() + ",urn:b@2");

        AssetCard typed = new TypedOrders(true).describeAssets(group, publisher, now).get(0);
        DataCard data = DataCard.of(typed);
        assertThat(data.typed()).isTrue();
        assertThat(data.conformsTo()).containsExactly(new SchemaRef(TypedOrders.IRI, "1", ""));
        assertThat(data.conformsTo(TypedOrders.IRI + "@1")).isTrue();
        assertThat(data.declared(TypedOrders.REF)).as("an unpinned reference takes any digest").isPresent();
        assertThat(data.declared(new SchemaRef(TypedOrders.IRI, "2", TypedOrders.REF.digest()))).isEmpty();
        DataCard untyped = DataCard.of(new TypedOrders(false).describeAssets(group, publisher, now).get(0));
        assertThat(untyped.typed()).isFalse();
        assertThat(untyped.conformsTo()).as("zero schemas is a valid data card").isEmpty();

        assertThat(SchemaCard.of(typed)).as("a data card is no schema card").isEmpty();
        AssetCard schemaCard = publish(TypedOrders.SCHEMA, "1", publisher, Map.of());
        SchemaCard view = SchemaCard.of(schemaCard).orElseThrow();
        assertThat(view.ref()).isEqualTo(TypedOrders.REF);
        assertThat(view.form()).isEqualTo(SchemaCard.CANONICAL);
        assertThat(view.bundled()).isTrue();
        assertThat(view.servedByQuery()).isFalse();
        assertThat(view.identity()).containsExactly("id");
    }

    @Test
    void aResultNamingASchemaItsDataCardDoesNotListIsNotDeclared() {
        local.add(publish(TypedOrders.SCHEMA, "1", publisher, Map.of()));
        PeerId connector = PeerIdentity.generate().peerId();
        AssetCard asset = new TypedOrders(true).describeAssets(group, connector, now).get(0);
        DataResult result = TypedResultsRecordsTest.typedResult();
        // the same items under a schema the card does not name, even one a trusted schema card publishes
        Map<String, Object> other = SchemaCards.parse("{\"$id\":\"urn:other\",\"type\":\"object\"}");
        SchemaRef otherRef = new SchemaRef("urn:other", "1", SchemaCards.digest(other));
        local.add(publish(other, "1", publisher, Map.of()));
        DataResult elsewhere = new DataResult("h", "orders", List.of(), null, "x", otherRef, result.items(), null, null, "");
        SchemaCards cards = resolver();
        List<SchemaCards.Finding> found = cards.check(elsewhere, asset, connector);
        assertThat(found).extracting(SchemaCards.Finding::kind).containsExactly("not-declared");
        assertThat(found.get(0).detail()).contains("urn:other@1").contains("conformsTo");
        assertThat(fetches).as("no schema card is read for an undeclared schema").hasValue(0);
        // a card that names no schema at all declares none: any typed result is undeclared
        AssetCard bare = new TypedOrders(false).describeAssets(group, connector, now).get(0);
        assertThat(cards.check(result, bare, connector)).extracting(SchemaCards.Finding::kind).containsExactly("not-declared");
        assertThat(cards.check(result, asset, connector)).isEmpty();
    }

    /** A query path in memory: the card's issuer answers through a server, as a runtime would. */
    private SchemaCards.Querier through(SchemaCards.Server server, AtomicInteger asks) {
        return (card, format) -> {
            asks.incrementAndGet();
            Map<String, String> parameters = format == null || format.equals(SchemaCard.CANONICAL) ? Map.of() : Map.of(SchemaCard.FORMAT, format);
            AssetProvider.ItemsResult answer = server.queryItems(card.asset(), parameters);
            return answer == null || answer.error() != null ? Optional.empty() : SchemaCards.documentOf(answer.items(), format);
        };
    }

    private SchemaCards byQuery(SchemaCards.Querier querier) {
        return new SchemaCards(new SchemaCards.Cards() {
            @Override
            public List<AssetCard> local(String shape) {
                return local.stream().filter(c -> c.shape().equals(shape)).toList();
            }

            @Override
            public List<AssetCard> remote(String shape) {
                return List.of();
            }
        }, root -> {
            fetches.incrementAndGet();
            return Optional.ofNullable(swarm.get(root));
        }, querier, null, peer -> true);
    }

    @Test
    void aSchemaCardServedByQueryResolvesThroughItsIssuerAndHoldsToItsDigest() {
        SchemaCards.Server server = new SchemaCards.Server(() -> List.of(new SchemaCards.Schema("Order", TypedOrders.REF,
                TypedOrders.SCHEMA, List.of("id"), "An order")), Duration.ofHours(1), SchemaRenderings.standard());
        List<AssetCard> published = server.describeAssets(group, publisher, now);
        assertThat(published).hasSize(1);
        AssetCard card = published.get(0);
        assertThat(card.asset()).isEqualTo("schema.Order@1~" + publisher.value());
        assertThat(card.shape()).isEqualTo(TypedOrders.REF.shape());
        assertThat(card.access()).containsEntry("query", "aspace:cap/data-query").containsEntry("parameters", "format")
                .containsEntry("form", SchemaCard.CANONICAL).containsEntry("results", "items")
                .containsEntry("renderings", SchemaCard.CANONICAL + "," + SchemaCard.JSON_LD + "," + SchemaCard.MALLI)
                .doesNotContainKey("root");
        local.add(card);
        AtomicInteger asks = new AtomicInteger();
        SchemaCards cards = byQuery(through(server, asks));
        Optional<SchemaCards.Resolved> resolved = cards.resolve(TypedOrders.REF);
        assertThat(resolved).isPresent();
        assertThat(resolved.get().schema()).isEqualTo(TypedOrders.SCHEMA);
        assertThat(resolved.get().card().servedByQuery()).isTrue();
        assertThat(fetches).as("no bundle, no swarm").hasValue(0);
        assertThat(cards.rendering(resolved.get(), SchemaCard.MALLI)).hasValueSatisfying(m -> assertThat(m).startsWith("[:map"));
        assertThat(cards.rendering(resolved.get(), SchemaCard.MALLI)).as("kept by digest").isPresent();
        assertThat(asks).as("one query for the canonical form, one for Malli").hasValue(2);
        assertThat(cards.rendering(resolved.get(), "text/turtle")).as("a form the card does not list").isEmpty();
        assertThat(cards.resolve(TypedOrders.REF)).isPresent();
        assertThat(asks).as("the verified document is cached by digest").hasValue(2);

        // an issuer whose answer is not the document its card names: refused as a digest finding
        Map<String, Object> edited = new HashMap<>(TypedOrders.SCHEMA);
        edited.put("title", "Something else");
        SchemaCards lied = byQuery((c, f) -> Optional.of(SchemaCards.canonicalJson(edited)));
        assertThat(lied.verify(card)).isEmpty();
        assertThat(lied.findings()).extracting(SchemaCards.Finding::kind).containsExactly("digest");

        // an issuer that does not answer: unresolved, and a result naming the schema stands unchecked
        SchemaCards silent = byQuery(SchemaCards.Querier.none());
        assertThat(silent.verify(card)).isEmpty();
        assertThat(silent.check(TypedResultsRecordsTest.typedResult(), new TypedOrders(true).describeAssets(group, publisher, now).get(0),
                publisher)).extracting(SchemaCards.Finding::kind).containsExactly("unresolved");
    }

    @Test
    void theServerAnswersOneItemPerFormatAndRefusesWhatItCannotServe() {
        Map<String, Object> unmappable = SchemaCards.parse("{\"$id\":\"urn:x:Any\",\"type\":\"object\","
                + "\"properties\":{\"v\":{\"oneOf\":[{\"type\":\"string\"},{\"type\":\"integer\"}]}}}");
        SchemaCards.Server server = new SchemaCards.Server(() -> List.of(
                new SchemaCards.Schema("Order", TypedOrders.REF, TypedOrders.SCHEMA, List.of("id"), ""),
                new SchemaCards.Schema("Order", new SchemaRef(TypedOrders.IRI, "1", ""), TypedOrders.SCHEMA, List.of(), ""),
                new SchemaCards.Schema("Any", new SchemaRef("urn:x:Any", "", ""), unmappable, List.of(), "")),
                Duration.ofHours(1), SchemaRenderings.standard());
        List<AssetCard> published = server.describeAssets(group, publisher, now);
        assertThat(published).as("one card per distinct schema").hasSize(2);
        AssetCard any = published.get(1);
        assertThat(any.access().get("version")).as("a version from the digest").hasSize(12);
        assertThat(any.access().get("renderings")).as("Malli cannot map oneOf, so it is not offered")
                .isEqualTo(SchemaCard.CANONICAL + "," + SchemaCard.JSON_LD);

        String order = published.get(0).asset();
        AssetProvider.ItemsResult canonical = server.queryItems(order, Map.of());
        assertThat(canonical.schema()).isEqualTo(TypedOrders.REF);
        assertThat(canonical.items()).singleElement().satisfies(item -> {
            assertThat(item.key()).isEqualTo(SchemaCard.CANONICAL);
            assertThat(item.value()).containsEntry("text", SchemaCards.canonicalJson(TypedOrders.SCHEMA))
                    .containsEntry("digest", TypedOrders.REF.digest());
        });
        AssetProvider.ItemsResult malli = server.queryItems(order, Map.of(SchemaCard.FORMAT, SchemaCard.MALLI));
        assertThat(malli.items().get(0).value().get("digest")).isEqualTo(SchemaCards.textDigest((String) malli.items().get(0).value().get("text")));
        assertThat(server.queryItems(order, Map.of("limit", "1")).errorCode()).isEqualTo("unknown-parameter");
        assertThat(server.queryItems(any.asset(), Map.of(SchemaCard.FORMAT, SchemaCard.MALLI)).errorCode()).isEqualTo("invalid");
        assertThat(server.queryItems("schema.nothing", Map.of())).isNull();
        assertThat(server.query(order, Map.of()).rows()).singleElement()
                .satisfies(row -> assertThat(row).containsEntry("format", SchemaCard.CANONICAL));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new SchemaCards.Schema("Order",
                new SchemaRef(TypedOrders.IRI, "1", "sha256:00"), TypedOrders.SCHEMA, List.of(), ""))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("digest");
    }

    /** A card of the reference's IRI, version and digest that no one can read: it names neither a query nor a root. */
    private AssetCard unreadable(PeerId issuer) {
        Map<String, String> access = new java.util.LinkedHashMap<>();
        access.put("mode", "read-only");
        access.put("kind", "schema");
        access.put("iri", TypedOrders.IRI);
        access.put("version", "1");
        access.put("digest", TypedOrders.REF.digest());
        access.put("renderings", SchemaCard.CANONICAL);
        String asset = SchemaCard.asset("Order", "1", issuer);
        return new AssetCard("aspace://" + group.value() + "/asset/" + asset, issuer, group, now, Duration.ofHours(1), asset, TypedOrders.IRI,
                "", TypedOrders.REF.shape(), SchemaCard.FRESHNESS, Map.of(), access);
    }

    /**
     * §10.17, the survey-suite FIT after it: the reader's cache held only a card of the digest that cannot be read (a
     * bridge with no swarm), so it never asked the group, and gave up. Now it asks the group for the cards it has not tried.
     */
    @Test
    void aCachedCardThatCannotBeReadFallsBackToTheGroupsOtherCards() {
        PeerId bridge = PeerIdentity.generate().peerId();
        local.add(unreadable(bridge));
        remote.add(unreadable(bridge));                                  // the same card again: skipped, not tried twice
        remote.add(publish(TypedOrders.SCHEMA, "1", publisher, Map.of()));  // the host's card, readable
        SchemaCards cards = resolver();
        Optional<SchemaCards.Resolved> resolved = cards.resolve(TypedOrders.REF);
        assertThat(resolved).isPresent();
        assertThat(resolved.get().card().card().issuer()).isEqualTo(publisher);
        assertThat(remoteAsks).hasValue(1);
        assertThat(cards.findings()).extracting(SchemaCards.Finding::kind).containsExactly("unresolved");   // the bridge's card alone

        // nothing readable anywhere: one unresolved finding names what was tried and the cards left out as untrusted
        local.clear();
        remote.clear();
        local.add(unreadable(bridge));
        remote.add(unreadable(bridge));
        PeerId stranger = PeerIdentity.generate().peerId();
        remote.add(publish(TypedOrders.SCHEMA, "1", stranger, Map.of()));
        SchemaCards picky = new SchemaCards(new SchemaCards.Cards() {
            @Override
            public List<AssetCard> local(String shape) {
                return local;
            }

            @Override
            public List<AssetCard> remote(String shape) {
                return remote;
            }
        }, root -> Optional.ofNullable(swarm.get(root)), null, peer -> !peer.equals(stranger));
        assertThat(picky.resolve(TypedOrders.REF)).isEmpty();
        assertThat(picky.findings()).last().satisfies(f -> assertThat(f.detail()).contains("tried 1 (" + bridge.value() + ")")
                .contains("1 card(s) from issuers this reader does not trust"));
    }

    @Test
    void aSchemaCardThatNamesNeitherAQueryNorARootIsNotBuilt() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> SchemaCard.card(group, publisher, now, Duration.ofHours(1), "Order", "",
                        TypedOrders.REF, "", 0, List.of(), List.of(), Map.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("neither a query nor a bundle root");
        assertThat(SchemaCard.card(group, publisher, now, Duration.ofHours(1), "Order", "", TypedOrders.REF, "", 0, List.of(), List.of(), true, Map.of())
                .access()).containsEntry("query", SchemaCard.QUERY_CAPABILITY);
    }

    /** §10.17: an aggregate's items are groups and metrics; they name the record schema but are not checked as records. */
    @Test
    void anAggregatesItemsAreNotCheckedAsRecords() {
        local.add(publish(TypedOrders.SCHEMA, "1", publisher, Map.of()));
        SchemaCards cards = resolver();
        PeerId connector = PeerIdentity.generate().peerId();
        AssetCard asset = new TypedOrders(true).describeAssets(group, connector, now).get(0);
        DataResult grouped = new DataResult("h", "orders", List.of(), null, "x", TypedOrders.REF,
                List.of(Item.of("eu", Map.of("region", "eu", "count", 2L))), null, null, "");
        assertThat(SchemaCards.aggregate(Map.of("groupBy", "region"))).isTrue();
        assertThat(SchemaCards.aggregate(Map.of("metrics", "count"))).isTrue();
        assertThat(SchemaCards.aggregate(Map.of("where.region", "eu"))).isFalse();
        assertThat(cards.check(grouped, DataCard.of(asset), connector, true)).isEmpty();
        assertThat(cards.check(grouped, DataCard.of(asset), connector, false)).extracting(SchemaCards.Finding::kind).containsExactly("schema");
        // the issuer and the declaration still hold for an aggregate
        assertThat(cards.check(grouped, DataCard.of(asset), PeerIdentity.generate().peerId(), true))
                .extracting(SchemaCards.Finding::kind).containsExactly("issuer");
    }
}
