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

import java.util.Map;

/**
 * XML Schema 1.1 ({@code xsd}, srad/a2ui-remix.md §6.3.6 L2): a rendering only, never a schema card's canonical form in
 * release 2, and never used for checks.
 *
 * <p>The schema's object becomes a named complex type (the {@code title}, or the {@code $id}'s last segment) with a global
 * element of the same name, in the target namespace of the {@code $id} when it has one. Its properties are the elements of
 * an {@code xs:all} group: {@code minOccurs="0"} when not required or nullable, {@code maxOccurs} for an array (its
 * {@code maxItems}, else {@code unbounded}, and its {@code minItems} as {@code minOccurs}), a nested object as an anonymous
 * complex type. Types map to {@code xs:string}, {@code xs:integer}, {@code xs:double}, {@code xs:boolean},
 * {@code xs:date}, {@code xs:dateTime}, {@code xs:time}, {@code xs:decimal} and {@code xs:base64Binary}, and lengths,
 * patterns, bounds and a text {@code enum} become the facets of an anonymous simple type. A pattern is anchored the XSD
 * way ({@link #xsdPattern}). A name that is not an XML name, a non-text enum, or a pattern XSD cannot say is refused.
 */
public final class XsdForm implements SchemaForm {

    private static final String FORM = "XSD";

    @Override
    public String mediaType() {
        return SchemaCard.XSD;
    }

    @Override
    public String render(Map<String, Object> jsonSchema) {
        Model.Obj root = Model.root(jsonSchema, FORM);
        String name = Model.typeName(jsonSchema);
        String ns = jsonSchema.get("$id") instanceof String id && !id.isBlank() ? id : null;
        StringBuilder out = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
        out.append("<xs:schema xmlns:xs=\"http://www.w3.org/2001/XMLSchema\"");
        if (ns != null) {
            out.append(" xmlns:t=\"").append(attr(ns)).append("\" targetNamespace=\"").append(attr(ns)).append('"');
        }
        out.append(" elementFormDefault=\"qualified\" vc:minVersion=\"1.1\" xmlns:vc=\"http://www.w3.org/2007/XMLSchema-versioning\">\n");
        String typeRef = (ns != null ? "t:" : "") + name;
        out.append("  <xs:element name=\"").append(name).append("\" type=\"").append(typeRef).append("\"/>\n");
        out.append("  <xs:complexType name=\"").append(name).append("\">\n");
        all(root, "#", "    ", out);
        out.append("  </xs:complexType>\n");
        out.append("</xs:schema>\n");
        return out.toString();
    }

    private void all(Model.Obj obj, String path, String indent, StringBuilder out) {
        out.append(indent).append("<xs:all>\n");
        for (Model.Prop p : obj.props()) {
            String at = path + "/properties/" + p.name();
            if (!p.name().matches("[A-Za-z_][A-Za-z0-9._-]*")) {
                throw new IllegalArgumentException(FORM + ": " + at + " is not an XML name");
            }
            Model.Node type = p.type();
            String occurs = "";
            if (type instanceof Model.Arr arr) {
                long min = arr.minItems() == null ? 0 : arr.minItems().longValue();
                occurs = " minOccurs=\"" + min + "\" maxOccurs=\""
                        + (arr.maxItems() == null ? "unbounded" : String.valueOf(arr.maxItems().longValue())) + "\"";
                type = arr.items();
            } else if (!p.required() || p.nullable()) {
                occurs = " minOccurs=\"0\"";
            }
            element(p.name(), type, occurs, at, indent + "  ", out);
        }
        out.append(indent).append("</xs:all>\n");
    }

    private void element(String name, Model.Node type, String occurs, String path, String indent, StringBuilder out) {
        out.append(indent).append("<xs:element name=\"").append(name).append('"').append(occurs);
        switch (type) {
            case Model.Obj obj -> {
                out.append(">\n").append(indent).append("  <xs:complexType>\n");
                all(obj, path, indent + "    ", out);
                out.append(indent).append("  </xs:complexType>\n").append(indent).append("</xs:element>\n");
            }
            case Model.Arr arr -> throw new IllegalArgumentException(FORM + ": " + path + " is an array of arrays, which this rendering does not map");
            case Model.Any any -> out.append(" type=\"xs:anyType\"/>\n");
            default -> {
                StringBuilder facets = new StringBuilder();
                String base = simple(type, path, facets, indent + "      ");
                if (facets.isEmpty()) {
                    out.append(" type=\"").append(base).append("\"/>\n");
                } else {
                    out.append(">\n").append(indent).append("  <xs:simpleType>\n").append(indent)
                            .append("    <xs:restriction base=\"").append(base).append("\">\n").append(facets)
                            .append(indent).append("    </xs:restriction>\n").append(indent).append("  </xs:simpleType>\n")
                            .append(indent).append("</xs:element>\n");
                }
            }
        }
    }

    private static String simple(Model.Node type, String path, StringBuilder facets, String indent) {
        return switch (type) {
            case Model.Str s -> {
                if (s.minLength() != null) {
                    facet("minLength", String.valueOf(Model.json(s.minLength())), indent, facets);
                }
                if (s.maxLength() != null) {
                    facet("maxLength", String.valueOf(Model.json(s.maxLength())), indent, facets);
                }
                if (s.pattern() != null) {
                    facet("pattern", xsdPattern(s.pattern(), path), indent, facets);
                }
                if (s.binary()) {
                    yield "xs:base64Binary";
                }
                yield switch (s.format()) {
                    case "date" -> "xs:date";
                    case "date-time", "local-date-time" -> "xs:dateTime";
                    case "time" -> "xs:time";
                    case "decimal" -> "xs:decimal";
                    default -> "xs:string";
                };
            }
            case Model.Int i -> {
                bounds(i.minimum(), i.maximum(), indent, facets);
                yield "xs:integer";
            }
            case Model.Num n -> {
                bounds(n.minimum(), n.maximum(), indent, facets);
                yield "xs:double";
            }
            case Model.Bool b -> "xs:boolean";
            case Model.Choice c -> {
                if (!c.allText()) {
                    throw new IllegalArgumentException(FORM + ": " + path + " has the values " + c.values() + ", which are not all text");
                }
                for (Object v : c.values()) {
                    facet("enumeration", (String) v, indent, facets);
                }
                yield "xs:string";
            }
            default -> throw new IllegalStateException("not a simple type");
        };
    }

    /**
     * A JSON Schema pattern (an ECMAScript search, anchored only by its own {@code ^} and {@code $}) as an XSD pattern
     * (always anchored, where {@code ^} and {@code $} are plain characters): the anchors are dropped, and an end with no
     * anchor becomes {@code .*}. A construct XSD regular expressions lack ({@code (?...)} groups, word boundaries,
     * back-references) is refused.
     */
    static String xsdPattern(String pattern, String path) {
        if (pattern.contains("(?") || pattern.matches(".*(?<!\\\\)\\\\[bB1-9].*")) {
            throw new IllegalArgumentException(FORM + ": " + path + " has the pattern " + pattern
                    + ", which uses what XSD regular expressions lack");
        }
        boolean start = pattern.startsWith("^");
        boolean end = pattern.endsWith("$") && !pattern.endsWith("\\$");
        String body = pattern.substring(start ? 1 : 0, pattern.length() - (end ? 1 : 0));
        if (start && end) {
            return body;
        }
        return (start ? "" : ".*") + "(" + body + ")" + (end ? "" : ".*");
    }

    private static void bounds(Number min, Number max, String indent, StringBuilder facets) {
        if (min != null) {
            facet("minInclusive", lexical(min), indent, facets);
        }
        if (max != null) {
            facet("maxInclusive", lexical(max), indent, facets);
        }
    }

    private static String lexical(Number n) {
        Object json = Model.json(n);
        return json instanceof Double d ? SchemaCards.canonicalJson(d) : String.valueOf(json);
    }

    private static void facet(String name, String value, String indent, StringBuilder facets) {
        facets.append(indent).append("<xs:").append(name).append(" value=\"").append(attr(value)).append("\"/>\n");
    }

    private static String attr(String text) {
        StringBuilder out = new StringBuilder();
        for (char c : text.toCharArray()) {
            switch (c) {
                case '&' -> out.append("&amp;");
                case '<' -> out.append("&lt;");
                case '>' -> out.append("&gt;");
                case '"' -> out.append("&quot;");
                case '\n' -> out.append("&#10;");
                case '\r' -> out.append("&#13;");
                case '\t' -> out.append("&#9;");
                default -> out.append(c);
            }
        }
        return out.toString();
    }
}
