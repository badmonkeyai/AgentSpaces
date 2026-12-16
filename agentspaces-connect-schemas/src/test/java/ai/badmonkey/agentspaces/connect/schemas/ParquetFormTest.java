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
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The Parquet message type form (srad/a2ui-remix.md §6.3.6 L2, L3): the canonical bytes are the message type as Parquet
 * parses and prints it (golden {@code order.parquet.txt.canonical}: layout gone, the legacy {@code UTF8} printed as
 * {@code STRING}), the JSON Schema of its fields, and the rendering (golden {@code claim.parquet.expected}).
 */
class ParquetFormTest {

    private final ParquetForm parquet = new ParquetForm();

    @Test
    void theCanonicalBytesAreTheReprintedMessageType() {
        String canonical = Fixtures.text("order.parquet.txt.canonical");
        assertThat(new String(parquet.canonicalBytes(Fixtures.text("order.parquet.txt")), StandardCharsets.UTF_8)).isEqualTo(canonical);
        assertThat(new String(parquet.canonicalBytes(canonical), StandardCharsets.UTF_8)).as("a fixed point").isEqualTo(canonical);
        assertThat(SchemaForms.digest(SchemaCard.PARQUET, Fixtures.text("order.parquet.txt"))).isEqualTo(Fixtures.sha256(canonical));
        assertThatThrownBy(() -> parquet.canonicalBytes("message m { required int64 }")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void itemsAreCheckedThroughTheJsonSchemaOfTheMessage() {
        assertThat(Fixtures.json(parquet.jsonSchema(Fixtures.text("order.parquet.txt")).orElseThrow())).isEqualTo(Fixtures.json(SchemaCards.parse("""
                {"title":"Order","type":"object","required":["id","amount","at"],
                 "properties":{"id":{"type":"integer"},"placed":{"type":"string","format":"date"},
                   "amount":{"type":"string","format":"decimal","x-precision":9,"x-scale":2},
                   "tag":{"type":"array","items":{"type":"string"}},
                   "lines":{"type":"array","items":{"type":["object","null"],"required":["sku","qty"],
                     "properties":{"sku":{"type":"string"},"qty":{"type":"integer"}}}},
                   "legacy_ts":{"type":"string","format":"date-time"},
                   "at":{"type":"string","format":"date-time"}}}""")));
    }

    @Test
    void aRenderingIsTheGoldenMessageTypeAndReadsBack() {
        String rendered = parquet.render(Fixtures.schema("claim.schema.json"));
        assertThat(rendered).isEqualTo(Fixtures.text("claim.parquet.expected"));
        Map<String, Object> back = parquet.jsonSchema(rendered).orElseThrow();
        // an ENUM column reads back as text (Parquet keeps no symbols), so the second rendering is the fixed point
        String again = parquet.render(back);
        assertThat(again).isEqualTo(rendered.replace("binary status (ENUM)", "binary status (STRING)"));
        assertThat(parquet.render(parquet.jsonSchema(again).orElseThrow())).as("the structure is a fixed point").isEqualTo(again);
        assertThat(parquet.render(Fixtures.schema("claim-nested.schema.json")))
                .contains("optional group tags (LIST) {").contains("required group location {").contains("optional binary photo;");
        assertThatThrownBy(() -> parquet.render(SchemaCards.parse("{\"type\":\"object\",\"properties\":{\"a b\":{\"type\":\"string\"}}}")))
                .hasMessageContaining("Parquet: #/properties/a b");
    }

    /** S5 (srad/a2ui-remix.md §10.37): groups nested 10,000 deep are refused before Parquet's parser recurses. */
    @Test
    void aMessageNestedTooDeepIsRefusedCleanly() {
        String deep = "message m { " + "required group g { ".repeat(10_000) + "required int32 x; " + "} ".repeat(10_000) + "}";
        assertThatThrownBy(() -> parquet.canonicalBytes(deep)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("groups nested deeper than 64 levels");
        assertThatThrownBy(() -> parquet.jsonSchema(deep)).isInstanceOf(IllegalArgumentException.class);
        String fine = "message m { " + "required group g { ".repeat(63) + "required int32 x; " + "} ".repeat(63) + "}";
        assertThat(parquet.canonicalBytes(fine)).isNotEmpty();
    }
}
