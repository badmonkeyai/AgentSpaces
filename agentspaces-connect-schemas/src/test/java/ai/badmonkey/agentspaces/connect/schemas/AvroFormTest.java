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

import ai.badmonkey.agentspaces.connect.SchemaCard;
import ai.badmonkey.agentspaces.connect.SchemaCards;
import ai.badmonkey.agentspaces.connect.SchemaForms;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The Avro form (srad/a2ui-remix.md §6.3.6 L2, L3, §6.8 L10): its canonical bytes are the Avro Parsing Canonical Form
 * with logical types kept (golden fixtures {@code order.avsc.canonical} and {@code policy.avsc.canonical}, written by hand
 * from the Avro specification's rules and L10's), its items are checked through
 * the JSON Schema of the document, and its rendering from JSON Schema reads back to the same structure.
 */
class AvroFormTest {

    private final AvroForm avro = new AvroForm();

    @Test
    void theCanonicalBytesAreTheParsingCanonicalForm() {
        String canonical = Fixtures.text("order.avsc.canonical");
        assertThat(new String(avro.canonicalBytes(Fixtures.text("order.avsc")), StandardCharsets.UTF_8)).isEqualTo(canonical);
        assertThat(new String(avro.canonicalBytes(canonical), StandardCharsets.UTF_8)).as("a fixed point").isEqualTo(canonical);
        assertThat(SchemaForms.digest(SchemaCard.AVRO, Fixtures.text("order.avsc"))).isEqualTo(Fixtures.sha256(canonical));
        // docs, aliases, defaults and layout are not part of it; a field's type is
        String restyled = Fixtures.text("order.avsc").replace("\"doc\": \"the key\"", "\"doc\": \"another doc\"")
                .replace("\"aliases\": [\"Purchase\"],", "").replace("\n", " ");
        assertThat(SchemaForms.digest(SchemaCard.AVRO, restyled)).isEqualTo(Fixtures.sha256(canonical));
        assertThat(SchemaForms.digest(SchemaCard.AVRO, Fixtures.text("order.avsc").replace("\"name\": \"qty\", \"type\": \"int\"",
                "\"name\": \"qty\", \"type\": \"long\""))).isNotEqualTo(Fixtures.sha256(canonical));
    }

    @Test
    void theCanonicalBytesKeepLogicalTypesSoTheyReachTheDigest() {
        // L10: the Parsing Canonical Form keeps logicalType, and a decimal's precision and scale (0 when absent)
        String canonical = Fixtures.text("policy.avsc.canonical");
        assertThat(new String(avro.canonicalBytes(Fixtures.text("policy.avsc")), StandardCharsets.UTF_8)).isEqualTo(canonical);
        // not a fixed point, as in the Avro specification's own form: the record Plain, of no namespace, is written
        // "Plain" inside org.acme.Policy, which a parser reads as org.acme.Plain
        assertThat(new String(avro.canonicalBytes(canonical), StandardCharsets.UTF_8)).contains("\"name\":\"org.acme.Plain\"");
        String order = Fixtures.text("order.avsc");
        String digest = SchemaForms.digest(SchemaCard.AVRO, order);
        // two schemas that differ only in a logical type, or a decimal's precision or scale, have different digests
        for (String other : List.of(
                order.replace("\"logicalType\": \"date\"", "\"logicalType\": \"time-millis\""),
                order.replace("{\"type\": \"int\", \"logicalType\": \"date\"}", "\"int\""),
                order.replace("\"precision\": 9", "\"precision\": 10"),
                order.replace("\"scale\": 2", "\"scale\": 3"))) {
            assertThat(other).isNotEqualTo(order);
            assertThat(SchemaForms.digest(SchemaCard.AVRO, other)).as(other).isNotEqualTo(digest);
        }
        // an absent scale is scale 0
        assertThat(SchemaForms.digest(SchemaCard.AVRO, order.replace(", \"scale\": 2", "")))
                .isEqualTo(SchemaForms.digest(SchemaCard.AVRO, order.replace("\"scale\": 2", "\"scale\": 0")));
        // a decimal whose precision or scale cannot be read is refused, not digested without them
        for (String bad : List.of(order.replace("\"precision\": 9", "\"precision\": 0"),
                order.replace("\"precision\": 9", "\"precision\": \"9\""),
                order.replace("\"scale\": 2", "\"scale\": 10"),
                order.replace("\"precision\": 9, ", ""))) {
            assertThatThrownBy(() -> avro.canonicalBytes(bad)).as(bad).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void itemsAreCheckedThroughTheJsonSchemaOfTheDocument() {
        assertThat(Fixtures.json(avro.jsonSchema(Fixtures.text("order.avsc")).orElseThrow())).isEqualTo(Fixtures.json(SchemaCards.parse("""
                {"title":"Order","type":"object","required":["id","placed","amount","status","lines","attrs","hash"],
                 "properties":{"id":{"type":"string"},"placed":{"type":"string","format":"date"},
                   "amount":{"type":"string","format":"decimal","x-precision":9,"x-scale":2},
                   "status":{"enum":["OPEN","CLOSED"]},
                   "lines":{"type":"array","items":{"type":"object","required":["sku","qty"],
                     "properties":{"sku":{"type":"string"},"qty":{"type":"integer"}}}},
                   "note":{"type":"string"},"attrs":{"type":"object"},"hash":{"contentEncoding":"base64"}}}""")));
    }

    @Test
    void aRenderingFromJsonSchemaReadsBackToTheSameStructure() {
        String rendered = avro.render(Fixtures.schema("claim.schema.json"));
        assertThat(rendered).contains("\"name\":\"Claim\"").contains("\"logicalType\":\"decimal\",\"precision\":12,\"scale\":2")
                .contains("\"symbols\":[\"Intake\",\"Closed\"]").contains("\"doc\":\"An insurance claim.\"");
        Map<String, Object> back = avro.jsonSchema(rendered).orElseThrow();
        assertThat(Fixtures.json(back)).isEqualTo(Fixtures.json(SchemaCards.parse("""
                {"title":"Claim","type":"object","required":["claimId","amount","reported"],
                 "properties":{"claimId":{"type":"string"},
                   "amount":{"type":"string","format":"decimal","x-precision":12,"x-scale":2},
                   "reported":{"type":"string","format":"date"},"updated":{"type":"string","format":"date-time"},
                   "qty":{"type":"integer"},"score":{"type":"number"},"open":{"type":"boolean"},
                   "status":{"enum":["Intake","Closed"]},"note":{"type":"string"}}}""")));
        assertThat(avro.canonicalBytes(avro.render(back))).as("the structure is a fixed point").isEqualTo(avro.canonicalBytes(rendered));
        String nested = avro.render(Fixtures.schema("claim-nested.schema.json"));
        assertThat(nested).contains("\"name\":\"Survey_location\"").contains("\"items\":\"string\"").contains("\"bytes\"");
    }

    @Test
    void whatAvroCannotSayIsRefused() {
        for (String bad : List.of(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\",\"format\":\"decimal\"}}}",
                "{\"type\":\"object\",\"properties\":{\"a\":{\"enum\":[\"in progress\"]}}}",
                "{\"type\":\"object\",\"properties\":{\"a\":{}}}",
                "{\"type\":\"object\",\"properties\":{\"claim-id\":{\"type\":\"string\"}}}",
                "{\"type\":\"object\",\"properties\":{\"a\":{\"oneOf\":[{\"type\":\"string\"}]}}}",
                "{\"type\":\"string\"}")) {
            assertThatThrownBy(() -> avro.render(SchemaCards.parse(bad))).as(bad).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageStartingWith("Avro: #");
        }
        assertThatThrownBy(() -> avro.canonicalBytes("{\"type\":\"record\"}")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> avro.jsonSchema("\"string\"")).hasMessageContaining("not a record");
    }
}
