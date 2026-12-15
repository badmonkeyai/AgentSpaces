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

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The renderings a schema card serves (D24): the Malli rendering of the JSON Schema subset it maps, its refusals, the EDN
 * writer and the JSON-LD rendering.
 */
class SchemaRenderingsTest {

    @Test
    void malliMapsObjectsRequiredAndOptionalKeysScalarsFormatsEnumsArraysAndNestedObjects() {
        Map<String, Object> schema = SchemaCards.parse("""
                {"$schema":"https://json-schema.org/draft/2020-12/schema","$id":"urn:example:Claim","title":"Claim",
                 "type":"object","required":["claimId","amount"],"additionalProperties":false,"x-remix":{"board":{}},
                 "properties":{
                   "claimId":{"type":"string","pattern":"^C-[0-9]+$","title":"Claim id"},
                   "amount":{"type":"string","format":"decimal"},
                   "reported":{"type":"string","format":"date"},
                   "at":{"type":"string","format":"date-time","readOnly":true},
                   "qty":{"type":"integer","minimum":0,"maximum":10},
                   "score":{"type":"number"},
                   "open":{"type":"boolean","default":true},
                   "status":{"enum":["Intake","Closed"]},
                   "kind":{"const":"Point"},
                   "tags":{"type":"array","items":{"type":"string","minLength":1},"maxItems":5},
                   "note":{"type":["string","null"]},
                   "location":{"type":"object","required":["lat"],"properties":{"lat":{"type":"number"},"lon":{"type":"number"}}},
                   "anything":{}
                 }}""");
        String malli = SchemaRenderings.malli(schema);
        assertThat(malli).isEqualTo("[:map {:closed true} "
                + "[:claimId [:and :string [:re \"^C-[0-9]+$\"]]] "
                + "[:amount [:string {:json-schema/format \"decimal\"}]] "
                + "[:reported {:optional true} [:string {:json-schema/format \"date\"}]] "
                + "[:at {:optional true} [:string {:json-schema/format \"date-time\"}]] "
                + "[:qty {:optional true} [:int {:min 0, :max 10}]] "
                + "[:score {:optional true} number?] "
                + "[:open {:optional true} :boolean] "
                + "[:status {:optional true} [:enum \"Intake\" \"Closed\"]] "
                + "[:kind {:optional true} [:= \"Point\"]] "
                + "[:tags {:optional true} [:vector {:max 5} [:string {:min 1}]]] "
                + "[:note {:optional true} [:maybe :string]] "
                + "[:location {:optional true} [:map [:lat number?] [:lon {:optional true} number?]]] "
                + "[:anything {:optional true} :any]]");
        assertThat(SchemaRenderings.standard()).containsKeys(SchemaCard.MALLI, SchemaCard.JSON_LD);
    }

    @Test
    void malliRefusesWhatItCannotMapAndNamesThePath() {
        for (String unmappable : List.of(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"$ref\":\"urn:x\"}}}",
                "{\"type\":\"object\",\"properties\":{\"a\":{\"oneOf\":[{\"type\":\"string\"}]}}}",
                "{\"anyOf\":[{\"type\":\"string\"}]}",
                "{\"type\":\"object\",\"patternProperties\":{\"^x\":{\"type\":\"string\"}}}",
                "{\"type\":\"object\",\"additionalProperties\":{\"type\":\"string\"}}",
                "{\"type\":[\"string\",\"integer\"]}")) {
            assertThatThrownBy(() -> SchemaRenderings.malli(SchemaCards.parse(unmappable)))
                    .as(unmappable).isInstanceOf(IllegalArgumentException.class).hasMessageStartingWith("Malli: #");
        }
        assertThatThrownBy(() -> SchemaRenderings.malli(SchemaCards.parse(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"object\",\"properties\":{\"b\":{\"not\":{}}}}}}")))
                .hasMessageContaining("#/properties/a/properties/b").hasMessageContaining("not");
    }

    @Test
    void ednWritesMapsWithKeywordKeysTextNumbersAndNil() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("claimId", "C-1");
        row.put("amount", "1200.50");
        row.put("qty", 3L);
        row.put("ratio", 0.5);
        row.put("exact", new BigDecimal("1.10"));
        row.put("open", true);
        row.put("gone", null);
        row.put("two words", "quote \" back \\ line\n tab\t ctl\u0001");
        row.put("tags", List.of("a", "b"));
        row.put("loc", Map.of("lat", 1));
        assertThat(SchemaRenderings.edn(row)).isEqualTo("{:claimId \"C-1\", :amount \"1200.50\", :qty 3, :ratio 0.5, :exact 1.10M, "
                + ":open true, :gone nil, \"two words\" \"quote \\\" back \\\\ line\\n tab\\t ctl\\u0001\", :tags [\"a\" \"b\"], "
                + ":loc {:lat 1}}");
        assertThat(SchemaRenderings.edn(Arrays.asList(1e21, Double.NaN))).isEqualTo("[1.0e21 ##NaN]");
        assertThat(SchemaRenderings.Keyword.valid("1abc")).isFalse();
        assertThat(SchemaRenderings.Keyword.valid("ns/name")).isTrue();
    }

    @Test
    void jsonLdNamesTheClassItsPropertiesAndARequiredShape() {
        Map<String, Object> schema = SchemaCards.parse("""
                {"$id":"urn:example:Claim","title":"Claim","type":"object","required":["claimId"],
                 "properties":{"claimId":{"type":"string"},"reported":{"type":"string","format":"date"},
                   "qty":{"type":"integer"},"location":{"type":"object"}}}""");
        Map<String, Object> doc = SchemaCards.parse(SchemaRenderings.jsonLd(schema));
        assertThat(doc).containsKeys("@context", "@graph");
        String text = SchemaRenderings.jsonLd(schema);
        assertThat(text).contains("\"@id\":\"urn:example:Claim\",\"@type\":\"owl:Class\"")
                .contains("\"@id\":\"urn:example:Claim#reported\"").contains("xsd:date")
                .contains("\"@type\":\"owl:ObjectProperty\"").contains("\"sh:minCount\":1");
        assertThat(SchemaRenderings.jsonLd(schema)).as("derived, so stable").isEqualTo(text);
        assertThatThrownBy(() -> SchemaRenderings.jsonLd(Map.of("type", "object"))).isInstanceOf(IllegalArgumentException.class);
    }
}
