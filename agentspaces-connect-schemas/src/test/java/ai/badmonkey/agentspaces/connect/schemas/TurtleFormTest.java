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

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * RDF/OWL with SHACL in Turtle (srad/a2ui-remix.md §6.3.6 L2, L3): the canonical bytes are RDFC-1.0 canonical N-Quads
 * (golden {@code claim.ttl.canonical}, written by hand: every directive form, relative IRIs, literals of each kind, sorted
 * lines); blank nodes are relabelled canonically, so a graph's labels and order never reach its digest (golden
 * {@code blank.ttl.canonical}); the rendering has no blank nodes; and the form is descriptive, with no JSON Schema.
 */
class TurtleFormTest {

    private final TurtleForm turtle = new TurtleForm();

    @Test
    void theCanonicalBytesAreSortedCanonicalNQuads() {
        String canonical = Fixtures.text("claim.ttl.canonical");
        assertThat(TurtleForm.canonicalNQuads(Fixtures.text("claim.ttl"))).isEqualTo(canonical);
        assertThat(SchemaForms.digest(SchemaCard.TURTLE, Fixtures.text("claim.ttl"))).isEqualTo(Fixtures.sha256(canonical));
    }

    @Test
    void blankNodesAreRelabelledSoLabelsAndOrderNeverReachTheDigest() {
        String canonical = Fixtures.text("blank.ttl.canonical");
        assertThat(TurtleForm.canonicalNQuads(Fixtures.text("blank-a.ttl"))).isEqualTo(canonical);
        assertThat(TurtleForm.canonicalNQuads(Fixtures.text("blank-b.ttl"))).isEqualTo(canonical);
        assertThat(canonical).contains("_:c14n0").doesNotContain("_:b0").doesNotContain("_:p ");
    }

    @Test
    void theRenderingIsTheGoldenGraphWithNoBlankNodesAndDescribesOnly() {
        String rendered = turtle.render(Fixtures.schema("claim-nested.schema.json"));
        assertThat(rendered).isEqualTo(Fixtures.text("survey.ttl.expected"));
        String quads = TurtleForm.canonicalNQuads(rendered);
        assertThat(quads).doesNotContain("_:");
        assertThat(TurtleForm.canonicalNQuads(turtle.render(Fixtures.schema("claim.schema.json"))))
                .contains("<urn:example:schema:Claim#Shape-claimId> <http://www.w3.org/ns/shacl#pattern> \"^C-[0-9]+$\" .")
                .contains("<urn:example:schema:Claim#Shape-status> <http://www.w3.org/ns/shacl#pattern> \"^(?:Intake|Closed)$\" .")
                .contains("<urn:example:schema:Claim#Shape-qty> <http://www.w3.org/ns/shacl#maxInclusive> \"10\"^^<http://www.w3.org/2001/XMLSchema#integer> .")
                .doesNotContain("_:");
        assertThat(turtle.jsonSchema(rendered)).as("Turtle describes data: no checks").isEmpty();
        assertThatThrownBy(() -> turtle.render(SchemaCards.parse("{\"type\":\"object\"}"))).hasMessageContaining("$id");
    }

    @Test
    void theReaderKnowsTurtlesGrammarAndRefusesWhatIsNotTurtle() {
        String doc = """
                @prefix : <http://example.org/> .
                :a :p ( 1 -2.5 3E2 ) , [ :q 'single' ] ; :r ''' long ''quoted'' ''' , "x\\u00e9"^^:t , :b\\.c .
                """;
        assertThat(Turtle.read(doc, null)).hasSize(12);
        assertThat(TurtleForm.canonicalNQuads(doc)).contains("\"-2.5\"^^<http://www.w3.org/2001/XMLSchema#decimal>")
                .contains("\"3E2\"^^<http://www.w3.org/2001/XMLSchema#double>").contains("\" long ''quoted'' \"")
                .contains("<http://example.org/b.c>");
        for (String bad : List.of("<a> <b> <c> .", "ex:a ex:b ex:c .", "<http://x/a> <http://x/b> \"open .",
                "<http://x/a> <http://x/b> <http://x/c>", "@prefix x <http://x/> .")) {
            assertThatThrownBy(() -> TurtleForm.canonicalNQuads(bad)).as(bad).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageStartingWith("Turtle:");
        }
    }

    /** S5 (srad/a2ui-remix.md §10.37): nesting 10,000 deep is refused with the reader's bound, never a stack overflow. */
    @Test
    void aDocumentNestedTooDeepIsRefusedCleanly() {
        String lists = "<urn:s> <urn:p> " + "(".repeat(10_000) + ")".repeat(10_000) + " .";
        String blanks = "<urn:s> <urn:p> " + "[ <urn:p> ".repeat(10_000) + "]".repeat(10_000) + " .";
        for (String deep : java.util.List.of(lists, blanks)) {
            assertThatThrownBy(() -> turtle.canonicalBytes(deep)).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("nesting deeper than 64 levels");
        }
        assertThat(turtle.canonicalBytes("<urn:s> <urn:p> " + "(".repeat(64) + ")".repeat(64) + " .")).isNotEmpty();
    }
}
