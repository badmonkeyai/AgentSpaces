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
import ai.badmonkey.agentspaces.connect.spi.SchemaForm;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * CSVW metadata ({@code application/csvm+json}, srad/a2ui-remix.md §6.3.6 L2): a table description of the W3C Metadata
 * Vocabulary for Tabular Data, whose {@code tableSchema} lists the columns.
 *
 * <ul>
 *   <li><b>Rendering.</b> A flat object becomes a table ({@code url} {@code <name>.csv}, {@code @id} the schema's
 *       {@code $id}) with one column per property: {@code name}, {@code titles}, {@code required}, and a {@code datatype}
 *       of {@code string}, {@code integer}, {@code double}, {@code boolean}, {@code date}, {@code dateTimeStamp}
 *       ({@code date-time}), {@code dateTime} ({@code local-date-time}), {@code time} or {@code decimal}; lengths,
 *       bounds and a pattern become the datatype's {@code minLength}, {@code maxLength}, {@code minimum},
 *       {@code maximum} and {@code format}, and a text {@code enum} the pattern {@code ^(?:a|b)$}. A nested object, an
 *       array, binary text or a free value is not a CSV cell, and is refused.</li>
 *   <li><b>Canonical form.</b> Canonical JSON (RFC 8785) of the document; the digest is its SHA-256.</li>
 *   <li><b>Checks.</b> The JSON Schema of the columns: required columns required, the datatypes as the value rules carry
 *       them, the facets as their JSON Schema keywords (a text datatype's {@code format} as its {@code pattern}, or, in the
 *       enum shape above, as an {@code enum} again; the {@code format} of a date or a number pictures its text and is left
 *       out). Virtual columns are left out.</li>
 * </ul>
 */
public final class CsvwForm implements SchemaForm {

    private static final String FORM = "CSVW";
    private static final String CONTEXT = "http://www.w3.org/ns/csvw";

    @Override
    public String mediaType() {
        return SchemaCard.CSVW;
    }

    @Override
    public String render(Map<String, Object> jsonSchema) {
        Model.Obj root = Model.root(jsonSchema, FORM);
        List<Object> columns = new ArrayList<>();
        for (Model.Prop p : root.props()) {
            String path = "#/properties/" + p.name();
            Map<String, Object> column = new LinkedHashMap<>();
            column.put("name", p.name());
            column.put("titles", p.name());
            column.put("required", p.required() && !p.nullable());
            column.put("datatype", datatype(p.type(), path));
            columns.add(column);
        }
        Map<String, Object> table = new LinkedHashMap<>();
        table.put("@context", CONTEXT);
        if (jsonSchema.get("$id") instanceof String id && !id.isBlank()) {
            table.put("@id", id);
        }
        table.put("url", Model.typeName(jsonSchema) + ".csv");
        if (jsonSchema.get("title") instanceof String title) {
            table.put("dc:title", title);
        }
        table.put("tableSchema", Map.of("columns", columns));
        return SchemaCards.canonicalJson(table);
    }

    private Object datatype(Model.Node node, String path) {
        Map<String, Object> facets = new LinkedHashMap<>();
        String base = switch (node) {
            case Model.Str s -> {
                if (s.binary()) {
                    throw new IllegalArgumentException(FORM + ": " + path + " is binary, which is not a CSV cell");
                }
                if (s.minLength() != null) {
                    facets.put("minLength", Model.json(s.minLength()));
                }
                if (s.maxLength() != null) {
                    facets.put("maxLength", Model.json(s.maxLength()));
                }
                if (s.pattern() != null) {
                    facets.put("format", s.pattern());
                }
                yield switch (s.format()) {
                    case "" -> "string";
                    case "date" -> "date";
                    case "date-time" -> "dateTimeStamp";
                    case "local-date-time" -> "dateTime";
                    case "time" -> "time";
                    case "decimal" -> "decimal";
                    default -> throw new IllegalArgumentException(FORM + ": " + path + " has the format " + s.format()
                            + ", which CSVW has no datatype for");
                };
            }
            case Model.Int i -> {
                bounds(i.minimum(), i.maximum(), facets);
                yield "integer";
            }
            case Model.Num n -> {
                bounds(n.minimum(), n.maximum(), facets);
                yield "double";
            }
            case Model.Bool b -> "boolean";
            case Model.Choice c -> {
                if (!c.allText()) {
                    throw new IllegalArgumentException(FORM + ": " + path + " has the values " + c.values() + ", which are not all text");
                }
                facets.put("format", Model.enumPattern(c.values()));
                yield "string";
            }
            case Model.Obj o -> throw new IllegalArgumentException(FORM + ": " + path + " is an object, which is not a CSV cell");
            case Model.Arr a -> throw new IllegalArgumentException(FORM + ": " + path + " is an array, which is not a CSV cell");
            case Model.Any a -> throw new IllegalArgumentException(FORM + ": " + path + " may hold any value, which a CSVW datatype cannot say");
        };
        if (facets.isEmpty()) {
            return base;
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("base", base);
        out.putAll(facets);
        return out;
    }

    private static void bounds(Number min, Number max, Map<String, Object> facets) {
        if (min != null) {
            facets.put("minimum", Model.json(min));
        }
        if (max != null) {
            facets.put("maximum", Model.json(max));
        }
    }

    // ------------------------------------------------------------------ canonical form

    @Override
    public boolean canonical() {
        return true;
    }

    @Override
    public byte[] canonicalBytes(String document) {
        Map<String, Object> table = SchemaCards.parse(document);
        columns(table);
        return SchemaCards.canonicalJson(table).getBytes(StandardCharsets.UTF_8);
    }

    private static List<?> columns(Map<String, Object> table) {
        Object context = table.get("@context");
        boolean csvw = CONTEXT.equals(context) || context instanceof List<?> list && !list.isEmpty() && CONTEXT.equals(list.get(0));
        if (!csvw || !(table.get("tableSchema") instanceof Map<?, ?> schema) || !(schema.get("columns") instanceof List<?> columns)) {
            throw new IllegalArgumentException("CSVW metadata names the CSVW context and a tableSchema with columns");
        }
        return columns;
    }

    // ------------------------------------------------------------------ checks

    @Override
    public Optional<Map<String, Object>> jsonSchema(String document) {
        Map<String, Object> table = SchemaCards.parse(document);
        Map<String, Object> properties = new LinkedHashMap<>();
        List<String> required = new ArrayList<>();
        for (Object c : columns(table)) {
            if (!(c instanceof Map<?, ?> column) || Boolean.TRUE.equals(column.get("virtual"))) {
                continue;
            }
            Object named = column.get("name") != null ? column.get("name")
                    : column.get("titles") instanceof List<?> titles && !titles.isEmpty() ? titles.get(0) : column.get("titles");
            if (!(named instanceof String name)) {
                throw new IllegalArgumentException(FORM + ": a column has neither a name nor a title");
            }
            properties.put(name, cell(column.get("datatype"), "#/" + name));
            if (Boolean.TRUE.equals(column.get("required"))) {
                required.add(name);
            }
        }
        Map<String, Object> out = Model.object(properties, required);
        if (table.get("@id") instanceof String id) {
            Map<String, Object> withId = Model.schema();
            withId.put("$id", id);
            withId.putAll(out);
            out = withId;
        }
        return Optional.of(out);
    }

    private static Map<String, Object> cell(Object datatype, String path) {
        Map<?, ?> facets = datatype instanceof Map<?, ?> m ? m : Map.of();
        Object base = datatype == null ? "string" : datatype instanceof Map<?, ?> m ? m.get("base") : datatype;
        String name = base == null ? "string" : String.valueOf(base);
        Map<String, Object> out = switch (name) {
            case "string", "normalizedString", "token", "anyURI", "language", "Name", "NMTOKEN", "xml", "html" -> Model.scalar("string", null);
            case "integer", "int", "long", "short", "byte", "nonNegativeInteger", "positiveInteger", "nonPositiveInteger",
                 "negativeInteger", "unsignedLong", "unsignedInt", "unsignedShort", "unsignedByte" -> Model.scalar("integer", null);
            case "decimal" -> Model.scalar("string", "decimal");
            case "double", "float", "number" -> Model.scalar("number", null);
            case "boolean" -> Model.scalar("boolean", null);
            case "date" -> Model.scalar("string", "date");
            case "dateTimeStamp" -> Model.scalar("string", "date-time");
            case "dateTime", "datetime" -> Model.scalar("string", "local-date-time");
            case "time" -> Model.scalar("string", "time");
            case "json", "any" -> Model.schema();
            default -> throw new IllegalArgumentException(FORM + ": " + path + " has the datatype " + name + ", which this reading does not map");
        };
        String type = String.valueOf(out.get("type"));
        if (facets.get("minLength") instanceof Number n) {
            out.put("minLength", Model.json(n));
        }
        if (facets.get("maxLength") instanceof Number n) {
            out.put("maxLength", Model.json(n));
        }
        if (type.equals("integer") || type.equals("number")) {
            if (facets.get("minimum") instanceof Number n) {
                out.put("minimum", Model.json(n));
            }
            if (facets.get("maximum") instanceof Number n) {
                out.put("maximum", Model.json(n));
            }
        }
        // a string datatype's format is a regular expression; a date's or a number's is a picture of its text, not a type
        boolean text = List.of("string", "normalizedString", "token", "anyURI", "language", "Name", "NMTOKEN").contains(name);
        if (facets.get("format") instanceof String pattern && text) {
            List<Object> choices = Model.enumOfPattern(pattern);
            if (choices != null) {
                out.remove("type");
                out.put("enum", choices);
            } else {
                out.put("pattern", pattern);
            }
        }
        return out;
    }
}
