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
 * The Iceberg schema form (srad/a2ui-remix.md §6.3.6 L2, L3): canonical JSON (golden {@code order.iceberg.json.canonical}),
 * the JSON Schema its items are checked through, and the rendering's field ids and round trip.
 */
class IcebergFormTest {

    private final IcebergForm iceberg = new IcebergForm();

    @Test
    void theCanonicalBytesAreCanonicalJson() {
        String canonical = Fixtures.text("order.iceberg.json.canonical");
        assertThat(new String(iceberg.canonicalBytes(Fixtures.text("order.iceberg.json")), StandardCharsets.UTF_8)).isEqualTo(canonical);
        assertThat(SchemaForms.digest(SchemaCard.ICEBERG, canonical)).isEqualTo(Fixtures.sha256(canonical));
        assertThatThrownBy(() -> iceberg.canonicalBytes("{\"type\":\"record\"}")).hasMessageContaining("struct");
    }

    @Test
    void itemsAreCheckedThroughTheJsonSchemaOfTheStruct() {
        assertThat(Fixtures.json(iceberg.jsonSchema(Fixtures.text("order.iceberg.json")).orElseThrow())).isEqualTo(Fixtures.json(SchemaCards.parse("""
                {"type":"object","required":["id","amount","at"],
                 "properties":{"id":{"type":"integer"},"placed":{"type":"string","format":"date"},
                   "amount":{"type":"string","format":"decimal","x-precision":9,"x-scale":2},
                   "tags":{"type":"array","items":{"type":["string","null"]}},
                   "at":{"type":"string","format":"date-time"}}}""")));
    }

    @Test
    void aRenderingNumbersItsFieldsAndReadsBack() {
        String rendered = iceberg.render(Fixtures.schema("claim-nested.schema.json"));
        assertThat(rendered).isEqualTo("{\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"string\"},"
                + "{\"id\":2,\"name\":\"tags\",\"required\":false,\"type\":{\"element\":\"string\",\"element-id\":3,\"element-required\":true,\"type\":\"list\"}},"
                + "{\"id\":4,\"name\":\"location\",\"required\":true,\"type\":{\"fields\":[{\"id\":5,\"name\":\"lat\",\"required\":true,\"type\":\"double\"},"
                + "{\"id\":6,\"name\":\"lon\",\"required\":false,\"type\":\"double\"}],\"type\":\"struct\"}},"
                + "{\"id\":7,\"name\":\"photo\",\"required\":false,\"type\":\"binary\"}],\"schema-id\":0,\"type\":\"struct\"}");
        Map<String, Object> back = iceberg.jsonSchema(iceberg.render(Fixtures.schema("claim.schema.json"))).orElseThrow();
        assertThat(Fixtures.json(back)).isEqualTo(Fixtures.json(SchemaCards.parse("""
                {"type":"object","required":["claimId","amount","reported"],
                 "properties":{"claimId":{"type":"string"},
                   "amount":{"type":"string","format":"decimal","x-precision":12,"x-scale":2},
                   "reported":{"type":"string","format":"date"},"updated":{"type":"string","format":"date-time"},
                   "qty":{"type":"integer"},"score":{"type":"number"},"open":{"type":"boolean"},
                   "status":{"type":"string"},"note":{"type":"string"}}}""")));
        assertThat(iceberg.render(back)).as("the structure is a fixed point")
                .isEqualTo(iceberg.render(Fixtures.schema("claim.schema.json")));
        assertThatThrownBy(() -> iceberg.render(SchemaCards.parse("{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\",\"format\":\"decimal\"}}}")))
                .hasMessageContaining("x-precision");
    }
}
