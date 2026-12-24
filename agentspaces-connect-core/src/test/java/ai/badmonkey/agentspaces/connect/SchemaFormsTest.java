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
import ai.badmonkey.agentspaces.common.crypto.Digests;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataResult;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.Item;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;
import ai.badmonkey.agentspaces.connect.spi.SchemaForm;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Schema card forms in the connector SDK (SPEC §6.1a, canonical forms; {@code REGISTRY.md} §5): the {@link SchemaForm} registry, the
 * per-form digest rule, Malli as a canonical form (its digest over canonical EDN, its items checked through the JSON Schema
 * it maps to), and a schema card of any canonical form built, served by query and verified.
 */
class SchemaFormsTest {

    private static final String IRI = "urn:example:schema:claim";

    private final GroupId group = GroupId.of("zForms");
    private final PeerId publisher = PeerIdentity.generate().peerId();
    private final Instant now = Instant.parse("2026-12-14T00:00:00Z");
    private final List<AssetCard> local = new ArrayList<>();

    private static String sha256(String text) {
        return "sha256:" + HexFormat.of().formatHex(Digests.sha256(text.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void theSdkHoldsJsonSchemaJsonLdAndMalliAndOnlyCanonicalFormsMakeADigest() {
        assertThat(SchemaForms.all()).extracting(SchemaForm::mediaType)
                .startsWith(SchemaCard.CANONICAL, SchemaCard.JSON_LD, SchemaCard.MALLI);
        assertThat(SchemaForms.find(SchemaCard.MALLI)).containsSame(SchemaForms.MALLI);
        assertThat(SchemaForms.find("application/x-nothing")).isEmpty();
        assertThat(SchemaRenderings.standard()).as("every form but JSON Schema is a rendering a host serves")
                .containsKeys(SchemaCard.JSON_LD, SchemaCard.MALLI).doesNotContainKey(SchemaCard.CANONICAL);
        assertThatThrownBy(() -> SchemaForms.digest(SchemaCard.JSON_LD, "{}")).hasMessageContaining("rendering only");
        assertThatThrownBy(() -> SchemaForms.digest("application/x-nothing", "{}")).hasMessageContaining("classpath");

        // JSON Schema: the digest of release 1, whatever the layout of the text
        String text = "{ \"type\" : \"object\",\n \"$id\":\"" + IRI + "\" }";
        assertThat(SchemaForms.digest(SchemaCard.CANONICAL, text)).isEqualTo(SchemaCards.digest(SchemaCards.parse(text)));
    }

    @Test
    void aMalliDigestIsTheSha256OfItsCanonicalEdnFixture() {
        String written = EdnTest.fixture("claim.malli.edn");
        String canonical = EdnTest.fixture("claim.malli.canonical.edn");
        assertThat(SchemaForms.canonicalText(SchemaCard.MALLI, written)).isEqualTo(canonical);
        assertThat(SchemaForms.digest(SchemaCard.MALLI, written)).isEqualTo(sha256(canonical))
                .isEqualTo(SchemaForms.digest(SchemaCard.MALLI, canonical));
        assertThat(SchemaForms.digest(SchemaCard.MALLI, canonical.replace("[:int {:max 10 :min 0}]", "[:int {:max 11 :min 0}]")))
                .as("a changed bound is another schema").isNotEqualTo(sha256(canonical));
    }

    @Test
    void aMalliSchemaMapsToTheJsonSchemaItsItemsAreCheckedThrough() {
        Map<String, Object> derived = SchemaForms.MALLI.jsonSchema(EdnTest.fixture("claim.malli.edn")).orElseThrow();
        assertThat(SchemaCards.canonicalJson(derived)).isEqualTo(SchemaCards.canonicalJson(SchemaCards.parse("""
                {"type":"object","additionalProperties":false,"required":["claimId","amount"],
                 "properties":{
                   "claimId":{"type":"string","pattern":"^C-[0-9]+$"},
                   "amount":{"type":"string","format":"decimal"},
                   "reported":{"type":"string","format":"date"},
                   "qty":{"type":"integer","minimum":0,"maximum":10},
                   "score":{"type":"number"},
                   "status":{"enum":["Intake","Closed"]},
                   "tags":{"type":"array","minItems":1,"maxItems":5,"items":{"type":"string","minLength":1}},
                   "note":{"type":["string","null"]}}}""")));
    }

    @Test
    void jsonSchemaToMalliAndBackKeepsTheType() {
        Map<String, Object> schema = SchemaCards.parse("""
                {"type":"object","required":["id","amount"],"additionalProperties":false,
                 "properties":{
                   "id":{"type":"string","pattern":"^[a-z]+$","minLength":2},
                   "amount":{"type":"string","format":"decimal"},
                   "n":{"type":"integer","minimum":1},
                   "x":{"type":"number","maximum":2.5},
                   "ok":{"type":"boolean"},
                   "kind":{"const":"Point"},
                   "status":{"enum":["a","b"]},
                   "list":{"type":"array","maxItems":3,"items":{"type":"integer"}},
                   "maybe":{"type":["integer","null"]},
                   "nested":{"type":"object","required":["lat"],"properties":{"lat":{"type":"number"}}},
                   "anything":{}}}""");
        String malli = SchemaRenderings.malli(schema);
        Map<String, Object> back = SchemaRenderings.jsonSchemaOfMalli(Edn.read(malli));
        assertThat(SchemaCards.canonicalJson(back)).isEqualTo(SchemaCards.canonicalJson(schema));
        // and Malli to JSON Schema to Malli is the canonical EDN it started from
        assertThat(Edn.canonical(Edn.read(SchemaRenderings.malli(back)))).isEqualTo(Edn.canonical(Edn.read(malli)));
    }

    @Test
    void aMalliSchemaJsonSchemaCannotSayIsRefusedNamingItsPath() {
        for (String unmappable : List.of("[:or :string :int]", "[:map [:a [:multi {:dispatch :t}]]]", ":keyword",
                "[:map [:a [:string {:gen/elements [\"x\"]}]]]", "[:map {:registry {}} [:a :int]]", "[:enum :a :b]",
                "[:map [:a {:doc \"x\"} :int]]", "uuid?")) {
            assertThatThrownBy(() -> SchemaForms.MALLI.jsonSchema(unmappable)).as(unmappable)
                    .isInstanceOf(IllegalArgumentException.class).hasMessageStartingWith("Malli: #");
        }
        assertThatThrownBy(() -> SchemaForms.MALLI.jsonSchema("[:map [:outer [:map [:inner [:or :int :string]]]]]"))
                .hasMessageContaining("#/properties/outer/properties/inner");
    }

    // ------------------------------------------------------------------ a Malli schema card

    /** A query path in memory: the card's issuer answers through a server, as a runtime would (no format: canonical). */
    private SchemaCards.Querier through(SchemaCards.Server server, List<String> asked) {
        return (card, format) -> {
            String canonical = card.access().getOrDefault(SchemaCard.ACCESS_FORM, SchemaCard.CANONICAL);
            Map<String, String> parameters = format == null || format.equals(canonical) ? Map.of() : Map.of(SchemaCard.FORMAT, format);
            asked.add(parameters.getOrDefault(SchemaCard.FORMAT, "(canonical)"));
            AssetProvider.ItemsResult answer = server.queryItems(card.asset(), parameters);
            return answer == null || answer.error() != null ? Optional.empty() : SchemaCards.documentOf(answer.items(), format);
        };
    }

    private SchemaCards reader(SchemaCards.Querier querier) {
        return new SchemaCards(new SchemaCards.Cards() {
            @Override
            public List<AssetCard> local(String shape) {
                return local.stream().filter(c -> c.shape().equals(shape)).toList();
            }

            @Override
            public List<AssetCard> remote(String shape) {
                return List.of();
            }
        }, SchemaCards.Fetcher.none(), querier, null, peer -> true);
    }

    @Test
    void aSchemaCardWhoseCanonicalFormIsMalliIsServedVerifiedAndChecksItems() {
        String written = EdnTest.fixture("claim.malli.edn");
        SchemaCards.Schema schema = SchemaCards.Schema.of("Claim", IRI, "1", SchemaCard.MALLI, written, List.of("claimId"), "A claim");
        assertThat(schema.ref().digest()).isEqualTo(sha256(EdnTest.fixture("claim.malli.canonical.edn")));
        SchemaCards.Server server = SchemaCards.Server.of(() -> List.of(schema), Duration.ofHours(1));
        AssetCard card = server.describeAssets(group, publisher, now).get(0);
        assertThat(card.access()).containsEntry("form", SchemaCard.MALLI).containsEntry("digest", schema.ref().digest())
                .containsEntry("renderings", SchemaCard.MALLI + "," + SchemaCard.CANONICAL);   // no $id, so no JSON-LD
        // the card the builder makes from the same document names the same digest
        AssetCard built = SchemaCard.card(group, publisher, now, Duration.ofHours(1), "Claim", "A claim", IRI, "1",
                SchemaCard.MALLI, written, "", 0, List.of(), List.of("claimId"), true, Map.of());
        assertThat(built.access()).containsEntry("form", SchemaCard.MALLI).containsEntry("digest", schema.ref().digest());

        // the canonical document is the publisher's text; a reader checks it over its canonical EDN
        AssetProvider.ItemsResult canonical = server.queryItems(card.asset(), Map.of());
        assertThat(canonical.items()).singleElement().satisfies(item -> {
            assertThat(item.key()).isEqualTo(SchemaCard.MALLI);
            assertThat(item.value()).containsEntry("text", written).containsEntry("digest", schema.ref().digest());
        });
        assertThat(server.queryItems(card.asset(), Map.of(SchemaCard.FORMAT, SchemaCard.CANONICAL)).items().get(0).value().get("text"))
                .as("the JSON Schema it maps to, as a rendering").isEqualTo(SchemaCards.canonicalJson(schema.document()));

        local.add(card);
        List<String> asked = new ArrayList<>();
        SchemaCards cards = reader(through(server, asked));
        SchemaCards.Resolved resolved = cards.resolve(new SchemaRef(IRI, "1", schema.ref().digest())).orElseThrow();
        assertThat(asked).containsExactly("(canonical)");
        assertThat(resolved.checks()).isTrue();
        assertThat(resolved.schema()).isEqualTo(schema.document());
        assertThat(cards.rendering(resolved, null)).as("the canonical form by default").contains(written);
        assertThat(cards.rendering(resolved, SchemaCard.CANONICAL)).hasValueSatisfying(t -> assertThat(t).contains("\"pattern\""));

        Map<String, Object> good = new LinkedHashMap<>(Map.of("claimId", "C-1", "amount", "10.50", "qty", 3L));
        Map<String, Object> bad = new LinkedHashMap<>(Map.of("claimId", "C-2", "qty", "three"));
        DataResult result = new DataResult("h", "claims", List.of(), null, "claims", schema.ref(),
                List.of(Item.of("C-1", good), Item.of("C-2", bad)), null, null, "");
        assertThat(cards.check(result, (DataCard) null, null)).singleElement().satisfies(f -> {
            assertThat(f.kind()).isEqualTo("schema");
            assertThat(f.key()).isEqualTo("C-2");
            assertThat(f.detail()).contains("amount is required").contains("qty is not integer");
        });
    }

    @Test
    void aMalliCardWhoseAnswerIsAnotherSchemaFailsItsDigest() {
        SchemaCards.Schema schema = SchemaCards.Schema.of("Claim", IRI, "1", SchemaCard.MALLI,
                EdnTest.fixture("claim.malli.edn"), List.of(), "");
        AssetCard card = SchemaCards.Server.of(() -> List.of(schema), Duration.ofHours(1)).describeAssets(group, publisher, now).get(0);
        local.add(card);
        SchemaCards lied = reader((c, f) -> Optional.of("[:map [:claimId :string]]"));
        assertThat(lied.verify(card)).isEmpty();
        assertThat(lied.findings()).extracting(SchemaCards.Finding::kind).containsExactly("digest");
        SchemaCards garbled = reader((c, f) -> Optional.of("[:map [:claimId"));
        assertThat(garbled.verify(card)).isEmpty();
        assertThat(garbled.findings()).singleElement().satisfies(f -> assertThat(f.detail()).contains("not a application/edn;profile=malli document"));
    }

    /**
     * A hostile document: a Malli card whose answer nests 10,000 deep is a finding, never a
     * {@link StackOverflowError} out of {@code verify}.
     */
    @Test
    void aMalliCardWhoseAnswerNestsTooDeepIsAFindingNotAStackOverflow() {
        SchemaCards.Schema schema = SchemaCards.Schema.of("Claim", IRI, "1", SchemaCard.MALLI,
                EdnTest.fixture("claim.malli.edn"), List.of(), "");
        AssetCard card = SchemaCards.Server.of(() -> List.of(schema), Duration.ofHours(1)).describeAssets(group, publisher, now).get(0);
        local.add(card);
        String deep = "[:vector ".repeat(10_000) + ":int" + "]".repeat(10_000);
        SchemaCards cards = reader((c, f) -> Optional.of(deep));
        assertThat(cards.verify(card)).isEmpty();
        assertThat(cards.findings()).singleElement().satisfies(f -> {
            assertThat(f.kind()).isEqualTo("digest");
            assertThat(f.detail()).contains("not a application/edn;profile=malli document").contains("nesting deeper than 64 levels");
        });
    }

    @Test
    void aCardOfAFormTheReaderDoesNotHoldOrABundledOtherFormStandsUnresolved() {
        Map<String, String> access = new LinkedHashMap<>(SchemaCard.card(group, publisher, now, Duration.ofHours(1), "Claim", "", IRI, "1",
                SchemaCard.MALLI, EdnTest.fixture("claim.malli.edn"), "", 0, List.of(), List.of(), true, Map.of()).access());
        access.put("form", "application/x-unknown");
        AssetCard unknown = new AssetCard("aspace://zForms/asset/x", publisher, group, now, Duration.ofHours(1), "x", IRI, "",
                "schema:" + IRI + "@1", SchemaCard.FRESHNESS, Map.of(), access);
        SchemaCards cards = reader((c, f) -> Optional.of("[:map]"));
        assertThat(cards.verify(unknown)).isEmpty();
        assertThat(cards.findings()).singleElement().satisfies(f -> {
            assertThat(f.kind()).isEqualTo("unresolved");
            assertThat(f.detail()).contains("application/x-unknown");
        });

        AssetCard bundled = SchemaCard.card(group, publisher, now, Duration.ofHours(1), "Claim", "", IRI, "1",
                SchemaCard.MALLI, EdnTest.fixture("claim.malli.edn"), "zRoot", 10, List.of(), List.of(), false, Map.of());
        SchemaCards bundles = reader(SchemaCards.Querier.none());
        assertThat(bundles.verify(bundled)).isEmpty();
        assertThat(bundles.findings()).singleElement().satisfies(f -> assertThat(f.detail()).contains("read by query"));

        assertThatThrownBy(() -> SchemaCard.card(group, publisher, now, Duration.ofHours(1), "Claim", "", IRI, "1",
                SchemaCard.JSON_LD, "{}", "", 0, List.of(), List.of(), true, Map.of())).hasMessageContaining("rendering only");
        assertThatThrownBy(() -> SchemaCards.Schema.of("Claim", IRI, "1", SchemaCard.MALLI, "[:or :int :string]", List.of(), ""))
                .as("a publisher refuses a Malli schema its readers could not check").hasMessageStartingWith("Malli: #");
    }
}
