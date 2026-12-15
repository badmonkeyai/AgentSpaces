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
import org.w3c.dom.Document;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The XSD form (srad/a2ui-remix.md §6.3.6 L2): a rendering only (golden {@code claim.xsd.expected}), well-formed XML, with
 * JSON Schema patterns anchored the XSD way; never a canonical form.
 */
class XsdFormTest {

    private final XsdForm xsd = new XsdForm();

    @Test
    void theRenderingIsTheGoldenSchemaAndWellFormed() throws Exception {
        String rendered = xsd.render(Fixtures.schema("claim.schema.json"));
        assertThat(rendered).isEqualTo(Fixtures.text("claim.xsd.expected"));
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        Document doc = factory.newDocumentBuilder().parse(new ByteArrayInputStream(xsd.render(Fixtures.schema("claim-nested.schema.json"))
                .getBytes(StandardCharsets.UTF_8)));
        assertThat(doc.getDocumentElement().getLocalName()).isEqualTo("schema");
        assertThat(doc.getElementsByTagNameNS("http://www.w3.org/2001/XMLSchema", "element").getLength()).isEqualTo(7);
    }

    @Test
    void patternsAreAnchoredTheXsdWayAndXsdIsNeverCanonical() {
        assertThat(XsdForm.xsdPattern("^C-[0-9]+$", "#")).isEqualTo("C-[0-9]+");
        assertThat(XsdForm.xsdPattern("abc", "#")).isEqualTo(".*(abc).*");
        assertThat(XsdForm.xsdPattern("^abc", "#")).isEqualTo("(abc).*");
        assertThatThrownBy(() -> XsdForm.xsdPattern("^(?=a)b$", "#p")).hasMessageContaining("XSD regular expressions lack");
        assertThat(xsd.canonical()).isFalse();
        assertThat(xsd.jsonSchema("<xs:schema/>")).isEmpty();
        assertThatThrownBy(() -> SchemaForms.digest(SchemaCard.XSD, "<xs:schema/>")).hasMessageContaining("rendering only");
        assertThatThrownBy(() -> xsd.render(SchemaCards.parse("{\"type\":\"object\",\"properties\":{\"1a\":{\"type\":\"string\"}}}")))
                .hasMessageContaining("not an XML name");
    }
}
