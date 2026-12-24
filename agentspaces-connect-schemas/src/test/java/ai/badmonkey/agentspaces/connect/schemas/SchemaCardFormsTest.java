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
package ai.badmonkey.agentspaces.connect.schemas;

import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.AssetProvider;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataResult;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.Item;
import ai.badmonkey.agentspaces.connect.SchemaCard;
import ai.badmonkey.agentspaces.connect.SchemaCards;
import ai.badmonkey.agentspaces.connect.SchemaForms;
import ai.badmonkey.agentspaces.connect.SchemaRenderings;
import ai.badmonkey.agentspaces.connect.spi.SchemaForm;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Schema cards of every form on the classpath (SPEC §6.1a, canonical forms; {@code REGISTRY.md} §5): the SDK finds this module's forms
 * through ServiceLoader; a server of a JSON Schema serves each of them through {@code format}; a card whose canonical form
 * is Avro, Iceberg, CSVW or Parquet is verified over that form's canonical bytes and checks items through the JSON Schema it
 * maps to; a Turtle card verifies and checks nothing.
 */
class SchemaCardFormsTest {

    private final GroupId group = GroupId.of("zSchemaForms");
    private final PeerId publisher = PeerIdentity.generate().peerId();
    private final Instant now = Instant.parse("2026-12-14T00:00:00Z");
    private final List<AssetCard> local = new ArrayList<>();

    private static final List<String> MODULE_FORMS = List.of(SchemaCard.AVRO, SchemaCard.ICEBERG, SchemaCard.CSVW,
            SchemaCard.PARQUET, SchemaCard.TURTLE, SchemaCard.XSD);

    @Test
    void theSdkFindsThisModulesFormsThroughServiceLoader() {
        assertThat(SchemaForms.all()).extracting(SchemaForm::mediaType).containsExactly(SchemaCard.CANONICAL, SchemaCard.JSON_LD,
                SchemaCard.MALLI, SchemaCard.AVRO, SchemaCard.ICEBERG, SchemaCard.CSVW, SchemaCard.PARQUET, SchemaCard.TURTLE, SchemaCard.XSD);
        assertThat(SchemaForms.all()).filteredOn(SchemaForm::canonical).extracting(SchemaForm::mediaType)
                .as("every form of the table but JSON-LD and XSD can be canonical")
                .containsExactly(SchemaCard.CANONICAL, SchemaCard.MALLI, SchemaCard.AVRO, SchemaCard.ICEBERG, SchemaCard.CSVW,
                        SchemaCard.PARQUET, SchemaCard.TURTLE);
        assertThat(SchemaRenderings.standard()).containsKeys(MODULE_FORMS.toArray(String[]::new));
    }

    @Test
    void aHostServesEveryFormItsClasspathHoldsThroughFormat() {
        Map<String, Object> claim = Fixtures.schema("claim.schema.json");
        SchemaCards.Schema schema = new SchemaCards.Schema("Claim", new ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef(
                "urn:example:schema:Claim", "1", ""), claim, List.of("claimId"), "A claim");
        SchemaCards.Server server = SchemaCards.Server.of(() -> List.of(schema), Duration.ofHours(1));
        AssetCard card = server.describeAssets(group, publisher, now).get(0);
        List<String> expected = new ArrayList<>(List.of(SchemaCard.CANONICAL, SchemaCard.JSON_LD, SchemaCard.MALLI));
        expected.addAll(MODULE_FORMS);
        assertThat(card.access().get("renderings")).isEqualTo(String.join(",", expected));
        for (String form : MODULE_FORMS) {
            AssetProvider.ItemsResult answer = server.queryItems(card.asset(), Map.of(SchemaCard.FORMAT, form));
            assertThat(answer.error()).as(form).isNull();
            String text = (String) answer.items().get(0).value().get("text");
            assertThat(text).as(form).isEqualTo(SchemaForms.find(form).orElseThrow().render(claim));
            assertThat(answer.items().get(0).value()).containsEntry("digest", SchemaCards.textDigest(text)).containsEntry("format", form);
        }
        // a form that cannot carry the schema is left off its card: CSVW has no nested objects
        SchemaCards.Schema nested = new SchemaCards.Schema("Survey", new ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef(
                "urn:example:schema:Survey", "1", ""), Fixtures.schema("claim-nested.schema.json"), List.of(), "");
        AssetCard survey = SchemaCards.Server.of(() -> List.of(nested), Duration.ofHours(1)).describeAssets(group, publisher, now).get(0);
        assertThat(survey.access().get("renderings")).doesNotContain(SchemaCard.CSVW).contains(SchemaCard.PARQUET);
    }

    /** A query path in memory, as {@code SchemaCards.Querier.of} asks a runtime: no format for the card's canonical form. */
    private SchemaCards.Querier through(SchemaCards.Server server) {
        return (card, format) -> {
            String canonical = card.access().getOrDefault(SchemaCard.ACCESS_FORM, SchemaCard.CANONICAL);
            Map<String, String> parameters = format == null || format.equals(canonical) ? Map.of() : Map.of(SchemaCard.FORMAT, format);
            AssetProvider.ItemsResult answer = server.queryItems(card.asset(), parameters);
            if (answer == null || answer.error() != null) {
                return Optional.empty();
            }
            return answer.items().stream().filter(i -> i.key().equals(format)).map(i -> (String) i.value().get("text")).findFirst();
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

    private static Map<String, Object> item(Object... pairs) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            out.put((String) pairs[i], pairs[i + 1]);
        }
        return out;
    }

    /** Publishes a card of one canonical form, resolves it by query, and checks a good and a bad item. */
    private List<SchemaCards.Finding> publishResolveAndCheck(String form, String fixture, Map<String, Object> good, Map<String, Object> bad) {
        SchemaCards.Schema schema = SchemaCards.Schema.of("Order", "urn:example:schema:Order", "", form, Fixtures.text(fixture), List.of(), "");
        String canonical = SchemaForms.canonicalText(form, Fixtures.text(fixture));
        assertThat(schema.ref().digest()).as(form).isEqualTo(Fixtures.sha256(canonical));
        assertThat(schema.ref().version()).as("a version from the digest").isEqualTo(schema.ref().digest().substring(7, 19));
        SchemaCards.Server server = SchemaCards.Server.of(() -> List.of(schema), Duration.ofHours(1));
        AssetCard card = server.describeAssets(group, publisher, now).get(0);
        assertThat(card.access()).as(form).containsEntry("form", form).containsEntry("digest", schema.ref().digest());
        assertThat(card.access().get("renderings")).as(form).startsWith(form);
        local.clear();
        local.add(card);
        SchemaCards cards = reader(through(server));
        SchemaCards.Resolved resolved = cards.resolve(schema.ref()).orElseThrow(() -> new AssertionError(form + ": " + cards_findings(cards)));
        assertThat(cards.rendering(resolved, null)).as(form).contains(Fixtures.text(fixture));
        DataResult result = new DataResult("h", "orders", List.of(), null, "orders", schema.ref(),
                List.of(Item.of("good", good), Item.of("bad", bad)), null, null, "");
        List<SchemaCards.Finding> findings = cards.check(result, (ai.badmonkey.agentspaces.connect.DataCard) null, null);

        // an issuer whose answer is another document: a digest finding
        SchemaCards lied = reader((c, f) -> Optional.of(f.equals(SchemaCard.TURTLE) ? "<http://x/a> <http://x/b> <http://x/c> ."
                : Fixtures.text(fixture).replace("amount", "amount2")));
        assertThat(lied.verify(card)).as(form).isEmpty();
        assertThat(lied.findings()).as(form).extracting(SchemaCards.Finding::kind).containsExactly("digest");
        return findings;
    }

    private static String cards_findings(SchemaCards cards) {
        return String.valueOf(cards.findings());
    }

    @Test
    void cardsOfEachLosslessFormCheckItemsThroughTheJsonSchemaTheyMapTo() {
        List<SchemaCards.Finding> avro = publishResolveAndCheck(SchemaCard.AVRO, "order.avsc",
                item("id", "o-1", "placed", "2026-12-01", "amount", "12.50", "status", "OPEN",
                        "lines", List.of(item("sku", "a", "qty", 1L)), "attrs", Map.of(), "hash", new byte[16]),
                item("id", "o-2", "placed", "soon", "status", "LOST", "lines", List.of(), "attrs", Map.of(), "hash", new byte[16]));
        assertThat(avro).singleElement().satisfies(f -> {
            assertThat(f.key()).isEqualTo("bad");
            assertThat(f.detail()).contains("placed is not a date").contains("amount is required").contains("status is not one of");
        });
        List<SchemaCards.Finding> iceberg = publishResolveAndCheck(SchemaCard.ICEBERG, "order.iceberg.json",
                item("id", 1L, "amount", "9.99", "at", "2026-12-14T00:00:00Z", "tags", List.of("x")),
                item("id", "one", "at", "never"));
        assertThat(iceberg).singleElement().satisfies(f -> assertThat(f.detail())
                .contains("id is not integer").contains("amount is required").contains("at is not a date-time"));
        List<SchemaCards.Finding> csvw = publishResolveAndCheck(SchemaCard.CSVW, "orders.csvm.json",
                item("id", 7L, "status", "OPEN", "placed", "2026-12-01"), item("status", "LOST"));
        assertThat(csvw).singleElement().satisfies(f -> assertThat(f.detail()).contains("id is required").contains("status is not one of"));
        List<SchemaCards.Finding> parquet = publishResolveAndCheck(SchemaCard.PARQUET, "order.parquet.txt",
                item("id", 1L, "amount", "1.00", "at", "2026-12-14T00:00:00Z", "tag", List.of("a")),
                item("id", 1L, "at", "never", "tag", "not-a-list"));
        assertThat(parquet).singleElement().satisfies(f -> assertThat(f.detail())
                .contains("amount is required").contains("at is not a date-time").contains("tag is not array"));
    }

    @Test
    void aTurtleCardVerifiesAndChecksNothing() {
        List<SchemaCards.Finding> turtle = publishResolveAndCheck(SchemaCard.TURTLE, "claim.ttl", item("anything", 1L), item("x", "y"));
        assertThat(turtle).as("descriptive: no checks, no finding").isEmpty();
        SchemaCards.Schema schema = SchemaCards.Schema.of("Claim", "urn:example:schema:Claim", "1", SchemaCard.TURTLE,
                Fixtures.text("claim.ttl"), List.of(), "");
        assertThat(schema.document()).isEmpty();
        AssetCard card = SchemaCards.Server.of(() -> List.of(schema), Duration.ofHours(1)).describeAssets(group, publisher, now).get(0);
        assertThat(card.access().get("renderings")).as("no JSON Schema, so nothing derived").isEqualTo(SchemaCard.TURTLE);
    }
}
