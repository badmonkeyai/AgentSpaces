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
import com.apicatalog.rdf.api.RdfConsumerException;
import com.apicatalog.rdf.canon.RdfCanon;
import com.apicatalog.rdf.nquads.NQuadsWriter;

import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * RDF/OWL with SHACL in Turtle ({@code text/turtle}, srad/a2ui-remix.md §6.3.6 L2, L3): a schema as an ontology and its
 * shapes.
 *
 * <ul>
 *   <li><b>Rendering.</b> For a schema with an {@code $id}: the class (the {@code $id}, {@code owl:Class}, its
 *       {@code rdfs:label}), one property per field ({@code <base><path>}, where the base is the {@code $id} followed by
 *       {@code #} unless it ends with {@code #} or {@code /}, and the path is the field's dotted path), an
 *       {@code owl:DatatypeProperty} with its {@code rdfs:range} or an {@code owl:ObjectProperty}, and a SHACL node shape
 *       ({@code <base>Shape}) whose property shapes are named too ({@code <base>Shape-<path>}). There are no blank nodes, so
 *       the text needs no relabelling to compare: a property shape carries {@code sh:path}, {@code sh:datatype} (or
 *       {@code sh:class} and {@code sh:node} for a nested object, whose class is {@code <base>Class-<path>} and whose node
 *       shape is {@code <base>Shape-<path>-node}), {@code sh:minCount 1} when required, {@code sh:maxCount 1} for a single
 *       value, and {@code sh:minLength}, {@code sh:maxLength}, {@code sh:pattern}, {@code sh:minInclusive},
 *       {@code sh:maxInclusive}; an array's bounds become its counts, and a text {@code enum} the pattern
 *       {@code ^(?:a|b)$} (SHACL's {@code sh:in} is a list, which needs blank nodes). A schema with no {@code $id}, a
 *       field whose name is not safe in an IRI, or a non-text enum is refused.</li>
 *   <li><b>Canonical form.</b> The graph's canonical N-Quads under RDFC-1.0 (W3C RDF Dataset Canonicalization), computed
 *       by Titanium RDFC: every blank node relabelled canonically, one quad per line, the lines sorted by code point, each
 *       ending with a line feed. The digest is the SHA-256 of those bytes in UTF-8. A graph with blank nodes is
 *       canonicalized too.</li>
 *   <li><b>Checks.</b> None. The form describes data; a reader checks no item against it and reports nothing.</li>
 * </ul>
 */
public final class TurtleForm implements SchemaForm {

    private static final String FORM = "Turtle";

    @Override
    public String mediaType() {
        return SchemaCard.TURTLE;
    }

    @Override
    public String render(Map<String, Object> jsonSchema) {
        if (!(jsonSchema.get("$id") instanceof String iri) || iri.isBlank()) {
            throw new IllegalArgumentException(FORM + ": the schema names no $id");
        }
        Model.Obj root = Model.root(jsonSchema, FORM);
        String base = iri.endsWith("#") || iri.endsWith("/") ? iri : iri + "#";
        StringBuilder out = new StringBuilder();
        out.append("@prefix owl: <http://www.w3.org/2002/07/owl#> .\n");
        out.append("@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .\n");
        out.append("@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .\n");
        out.append("@prefix sh: <http://www.w3.org/ns/shacl#> .\n");
        out.append("@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n\n");
        out.append(ref(iri)).append(" a owl:Class ;\n    rdfs:label ")
                .append(string(jsonSchema.get("title") instanceof String t ? t : Model.typeName(jsonSchema))).append(" .\n\n");
        shape(root, iri, base + "Shape", base, "", out);
        return out.toString();
    }

    private void shape(Model.Obj obj, String cls, String shape, String base, String prefix, StringBuilder out) {
        List<String> propertyShapes = new ArrayList<>();
        StringBuilder nested = new StringBuilder();
        for (Model.Prop p : obj.props()) {
            if (!p.name().matches("[A-Za-z0-9_~-][A-Za-z0-9._~-]*")) {
                throw new IllegalArgumentException(FORM + ": #/properties/" + prefix + p.name() + " is not a name an IRI can carry as it is");
            }
            String path = prefix + p.name();
            String property = base + path;
            String propertyShape = base + "Shape-" + path;
            propertyShapes.add(ref(propertyShape));
            Model.Node type = p.type() instanceof Model.Arr arr ? arr.items() : p.type();
            String datatype = datatype(type, "#/properties/" + path);
            StringBuilder ps = new StringBuilder();
            ps.append(ref(propertyShape)).append(" a sh:PropertyShape ;\n    sh:path ").append(ref(property));
            String kind = type instanceof Model.Obj ? "owl:ObjectProperty" : datatype == null ? "rdf:Property" : "owl:DatatypeProperty";
            out.append(ref(property)).append(" a ").append(kind)
                    .append(" ;\n    rdfs:domain ").append(ref(cls));
            if (type instanceof Model.Obj inner) {
                String innerClass = base + "Class-" + path;
                String innerShape = base + "Shape-" + path + "-node";
                out.append(" ;\n    rdfs:range ").append(ref(innerClass));
                ps.append(" ;\n    sh:class ").append(ref(innerClass)).append(" ;\n    sh:node ").append(ref(innerShape));
                nested.append(ref(innerClass)).append(" a owl:Class ;\n    rdfs:label ").append(string(p.name())).append(" .\n\n");
                shape(inner, innerClass, innerShape, base, path + ".", nested);
            } else if (datatype != null) {
                out.append(" ;\n    rdfs:range ").append(datatype);
                ps.append(" ;\n    sh:datatype ").append(datatype);
            }
            out.append(" .\n\n");
            if (p.type() instanceof Model.Arr arr) {
                if (arr.minItems() != null) {
                    ps.append(" ;\n    sh:minCount ").append(Model.json(arr.minItems()));
                }
                if (arr.maxItems() != null) {
                    ps.append(" ;\n    sh:maxCount ").append(Model.json(arr.maxItems()));
                }
            } else {
                if (p.required() && !p.nullable()) {
                    ps.append(" ;\n    sh:minCount 1");
                }
                ps.append(" ;\n    sh:maxCount 1");
            }
            constraints(type, datatype, ps);
            out.append(ps).append(" .\n\n");
        }
        out.append(ref(shape)).append(" a sh:NodeShape ;\n    sh:targetClass ").append(ref(cls));
        if (!propertyShapes.isEmpty()) {
            out.append(" ;\n    sh:property ").append(String.join(", ", propertyShapes));
        }
        out.append(" .\n\n");
        out.append(nested);
    }

    private static String datatype(Model.Node node, String path) {
        return switch (node) {
            case Model.Str s -> s.binary() ? "xsd:base64Binary" : switch (s.format()) {
                case "date" -> "xsd:date";
                case "date-time", "local-date-time" -> "xsd:dateTime";
                case "time" -> "xsd:time";
                case "decimal" -> "xsd:decimal";
                default -> "xsd:string";
            };
            case Model.Int i -> "xsd:integer";
            case Model.Num n -> "xsd:double";
            case Model.Bool b -> "xsd:boolean";
            case Model.Choice c -> {
                if (!c.allText()) {
                    throw new IllegalArgumentException(FORM + ": " + path + " has the values " + c.values() + ", which are not all text");
                }
                yield "xsd:string";
            }
            case Model.Obj o -> null;
            case Model.Any a -> null;
            case Model.Arr a -> throw new IllegalArgumentException(FORM + ": " + path + " is an array of arrays, which this rendering does not map");
        };
    }

    private static void constraints(Model.Node node, String datatype, StringBuilder ps) {
        switch (node) {
            case Model.Str s -> {
                if (s.minLength() != null) {
                    ps.append(" ;\n    sh:minLength ").append(Model.json(s.minLength()));
                }
                if (s.maxLength() != null) {
                    ps.append(" ;\n    sh:maxLength ").append(Model.json(s.maxLength()));
                }
                if (s.pattern() != null) {
                    ps.append(" ;\n    sh:pattern ").append(string(s.pattern()));
                }
            }
            case Model.Int i -> bounds(i.minimum(), i.maximum(), datatype, ps);
            case Model.Num n -> bounds(n.minimum(), n.maximum(), datatype, ps);
            case Model.Choice c -> ps.append(" ;\n    sh:pattern ").append(string(Model.enumPattern(c.values())));
            default -> {
            }
        }
    }

    private static void bounds(Number min, Number max, String datatype, StringBuilder ps) {
        if (min != null) {
            ps.append(" ;\n    sh:minInclusive ").append(literal(min, datatype));
        }
        if (max != null) {
            ps.append(" ;\n    sh:maxInclusive ").append(literal(max, datatype));
        }
    }

    private static String literal(Number n, String datatype) {
        Object json = Model.json(n);
        String lexical = json instanceof Double d ? SchemaCards.canonicalJson(d) : String.valueOf(json);
        return string(lexical) + "^^" + datatype;
    }

    private static String ref(String iri) {
        return "<" + iri + ">";
    }

    private static String string(String text) {
        StringBuilder out = new StringBuilder("\"");
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04X", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.append('"').toString();
    }

    // ------------------------------------------------------------------ canonical form

    @Override
    public boolean canonical() {
        return true;
    }

    @Override
    public byte[] canonicalBytes(String document) {
        return canonicalNQuads(document).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * The canonical N-Quads of a Turtle document under RDFC-1.0.
     *
     * @param document the Turtle text, with absolute IRIs or its own base
     * @return the canonical N-Quads, one line per quad, sorted
     */
    static String canonicalNQuads(String document) {
        List<Turtle.Triple> triples = Turtle.read(document, null);
        RdfCanon canon = RdfCanon.create("SHA-256");
        try {
            for (Turtle.Triple t : triples) {
                Turtle.Term o = t.object();
                canon.quad(t.subject().value(), t.predicate().value(), o.value(),
                        o.literal() ? o.datatype() : null, o.literal() ? o.language() : null, null, null);
            }
            StringWriter text = new StringWriter();
            canon.provide(new NQuadsWriter(text));
            String[] lines = text.toString().split("\n");
            Arrays.sort(lines, (a, b) -> Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8)));
            StringBuilder out = new StringBuilder();
            for (String line : lines) {
                if (!line.isEmpty()) {
                    out.append(line).append('\n');
                }
            }
            return out.toString();
        } catch (RdfConsumerException e) {
            throw new IllegalArgumentException("Turtle: the graph cannot be canonicalized: " + e.getMessage(), e);
        }
    }
}
