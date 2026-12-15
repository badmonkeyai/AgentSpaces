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
 * The CSVW metadata form (srad/a2ui-remix.md §6.3.6 L2, L3): canonical JSON (golden {@code orders.csvm.json.canonical}), the
 * JSON Schema of its columns, and a rendering that keeps facets and enums and refuses what is not a cell.
 */
class CsvwFormTest {

    private final CsvwForm csvw = new CsvwForm();

    @Test
    void theCanonicalBytesAreCanonicalJson() {
        String canonical = Fixtures.text("orders.csvm.json.canonical");
        assertThat(new String(csvw.canonicalBytes(Fixtures.text("orders.csvm.json")), StandardCharsets.UTF_8)).isEqualTo(canonical);
        assertThat(SchemaForms.digest(SchemaCard.CSVW, Fixtures.text("orders.csvm.json"))).isEqualTo(Fixtures.sha256(canonical));
        assertThatThrownBy(() -> csvw.canonicalBytes("{\"url\":\"x.csv\"}")).hasMessageContaining("CSVW context");
    }

    @Test
    void itemsAreCheckedThroughTheJsonSchemaOfTheColumns() {
        assertThat(Fixtures.json(csvw.jsonSchema(Fixtures.text("orders.csvm.json")).orElseThrow())).isEqualTo(Fixtures.json(SchemaCards.parse("""
                {"type":"object","required":["id"],
                 "properties":{"id":{"type":"integer"},"placed":{"type":"string","format":"date"},
                   "amount":{"type":"string","format":"decimal"},"status":{"enum":["OPEN","CLOSED"]}}}""")));
    }

    @Test
    void aRenderingKeepsFacetsAndEnumsAndReadsBack() {
        Map<String, Object> schema = Fixtures.schema("claim.schema.json");
        String rendered = csvw.render(schema);
        assertThat(rendered).contains("\"@id\":\"urn:example:schema:Claim\"").contains("\"url\":\"Claim.csv\"")
                .contains("{\"base\":\"string\",\"format\":\"^C-[0-9]+$\",\"minLength\":3}")
                .contains("{\"base\":\"string\",\"format\":\"^(?:Intake|Closed)$\"}");
        Map<String, Object> back = csvw.jsonSchema(rendered).orElseThrow();
        assertThat(Fixtures.json(back)).isEqualTo(Fixtures.json(SchemaCards.parse("""
                {"$id":"urn:example:schema:Claim","type":"object","required":["claimId","amount","reported"],
                 "properties":{"claimId":{"type":"string","pattern":"^C-[0-9]+$","minLength":3},
                   "amount":{"type":"string","format":"decimal"},
                   "reported":{"type":"string","format":"date"},"updated":{"type":"string","format":"date-time"},
                   "qty":{"type":"integer","minimum":0,"maximum":10},"score":{"type":"number"},"open":{"type":"boolean"},
                   "status":{"enum":["Intake","Closed"]},"note":{"type":"string"}}}""")));
        assertThat(Model.enumOfPattern(Model.enumPattern(List.of("a.b", "c|d", "(x)")))).containsExactly("a.b", "c|d", "(x)");
        assertThat(Model.enumOfPattern("^(?:a|b+)$")).as("a real pattern stays a pattern").isNull();
        assertThatThrownBy(() -> csvw.render(Fixtures.schema("claim-nested.schema.json"))).hasMessageContaining("not a CSV cell");
    }
}
