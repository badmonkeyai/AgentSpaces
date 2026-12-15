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
package ai.badmonkey.agentspaces.connect.spi;

import java.util.Map;
import java.util.Optional;

/**
 * One form of a schema card (SPEC §6.1a, {@code REGISTRY.md} §5, srad/a2ui-remix.md §6.3.6 L1 to L3): a way of writing a
 * schema that a card may serve as a rendering, and may name as its canonical form ({@code access.form}).
 *
 * <p>Forms are found with {@link java.util.ServiceLoader}: a jar lists its forms in
 * {@code META-INF/services/ai.badmonkey.agentspaces.connect.spi.SchemaForm}, and a connector host serves every form its
 * classpath holds through the query parameter {@code format}. The connector SDK itself holds JSON Schema 2020-12, JSON-LD
 * and Malli; {@code agentspaces-connect-schemas} adds Avro, Iceberg, CSVW, Parquet, RDF/OWL with SHACL in Turtle, and XSD.
 * A form a reader does not hold is a form it ignores.
 *
 * <p>Every form is a rendering derived from JSON Schema ({@link #render}), so a rendering never changes the type. A form
 * that can also be canonical ({@link #canonical()}) defines its canonical bytes ({@link #canonicalBytes}): a schema card
 * whose {@code access.form} names it carries {@code sha256:} and the hex SHA-256 of those bytes as its digest. A canonical
 * form that maps to JSON Schema without loss gives that JSON Schema ({@link #jsonSchema}), through which a reader checks
 * items; a form that only describes data (RDF/OWL, XSD) gives none, and a reader checks nothing and reports nothing.
 */
public interface SchemaForm {

    /**
     * The form's entry in {@code REGISTRY.md} §5: a media type, such as {@code application/vnd.apache.avro+json}, or a
     * short token such as {@code xsd}.
     *
     * @return the media type or token
     */
    String mediaType();

    /**
     * The rendering of a JSON Schema 2020-12 document in this form.
     *
     * @param jsonSchema the JSON Schema document, as maps, lists, text, numbers and booleans
     * @return the rendering's text
     * @throws IllegalArgumentException naming the path of the first part this form cannot carry; the card then leaves the
     *                                  form out of its {@code renderings}
     */
    String render(Map<String, Object> jsonSchema);

    /**
     * Whether a schema card may name this form in {@code access.form}.
     *
     * @return true for a form with canonical bytes
     */
    default boolean canonical() {
        return false;
    }

    /**
     * The canonical bytes of a document in this form, over which a schema card's digest is taken.
     *
     * @param document the document's text
     * @return the canonical bytes
     * @throws IllegalArgumentException      when the text is not a document of this form
     * @throws UnsupportedOperationException when the form is not {@link #canonical()}
     */
    default byte[] canonicalBytes(String document) {
        throw new UnsupportedOperationException(mediaType() + " is a rendering only, never a schema card's canonical form");
    }

    /**
     * The JSON Schema 2020-12 a document in this form maps to without loss, through which a reader checks items (L3).
     *
     * @param document the document's text
     * @return the JSON Schema, or empty for a form that describes data and is never used for checks
     * @throws IllegalArgumentException when the text is not a document of this form, or holds what JSON Schema cannot say
     */
    default Optional<Map<String, Object>> jsonSchema(String document) {
        return Optional.empty();
    }
}
