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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * Renderings a schema card serves beside its canonical JSON Schema 2020-12 document (SPEC §6.1a, srad/a2ui-remix.md
 * §6.3.5, D23, D24), each derived from the canonical document alone, so a rendering never changes the type and a reader
 * that needs certainty derives it itself from the verified canonical form:
 * <ul>
 *   <li>{@link #malli}: the Malli schema of Clojure programs ({@code application/edn;profile=malli}), for the JSON Schema
 *       subset it maps, and a refusal for the rest;</li>
 *   <li>{@link #jsonLd}: an OWL class with its datatype properties and a SHACL node shape ({@code application/ld+json}).</li>
 * </ul>
 * It also writes EDN values ({@link #edn}), for the Malli text and for export streams of EDN maps ({@code format=edn}).
 * It lives here, beside {@link SchemaCards}, so a connector host serves the renderings with no console module.
 */
public final class SchemaRenderings {

    /** The annotations a mapping ignores: they describe a value and never constrain it. */
    private static final Set<String> ANNOTATIONS = Set.of("$schema", "$id", "$comment", "title", "description", "default",
            "examples", "readOnly", "writeOnly", "deprecated", "contentMediaType", "contentEncoding");

    /** The keywords {@link #malli} maps. */
    private static final Set<String> MAPPED = Set.of("type", "properties", "required", "additionalProperties", "items",
            "enum", "const", "format", "minLength", "maxLength", "pattern", "minimum", "maximum", "minItems", "maxItems");

    private SchemaRenderings() {
    }

    /**
     * The renderings a connector host serves, by media type: JSON-LD and Malli, then every other form its classpath holds
     * ({@link SchemaForms}, srad/a2ui-remix.md §6.3.6 L1), such as those of {@code agentspaces-connect-schemas}.
     *
     * @deprecated the same map as {@link SchemaForms#renderers()}, the one name to use (srad/a2ui-remix.md Phase D part 4);
     *             this alias goes in the next release
     */
    @Deprecated(since = "0.8.0", forRemoval = true)
    public static Map<String, Function<Map<String, Object>, String>> standard() {
        return SchemaForms.renderers();
    }

    // ------------------------------------------------------------------ Malli

    /**
     * The Malli schema of a JSON Schema document (D24), as EDN text. It maps:
     * <ul>
     *   <li>an object to {@code [:map ...]}, each required property {@code [:k schema]} and each other one
     *       {@code [:k {:optional true} schema]}; {@code additionalProperties: false} closes it ({@code {:closed true}});</li>
     *   <li>{@code string}, {@code integer}, {@code number}, {@code boolean} to {@code :string}, {@code :int},
     *       {@code number?}, {@code :boolean}, with {@code minLength}/{@code maxLength}, {@code minimum}/{@code maximum} as
     *       {@code :min}/{@code :max}, and a {@code pattern} as {@code [:re "..."]};</li>
     *   <li>a {@code format} (the value rules keep dates, times and decimals as text) to
     *       {@code [:string {:json-schema/format "date"}]};</li>
     *   <li>{@code enum} to {@code [:enum ...]} and {@code const} to {@code [:= ...]};</li>
     *   <li>an array to {@code [:vector item]}, with {@code minItems}/{@code maxItems};</li>
     *   <li>a type list of one type and {@code null} to {@code [:maybe schema]}.</li>
     * </ul>
     * Annotations ({@code title}, {@code description}, {@code default}, ...) and {@code x-} extensions are left out. Any
     * other keyword ({@code $ref}, {@code oneOf}, {@code anyOf}, {@code allOf}, {@code not}, {@code patternProperties},
     * ...) is refused, so the rendering never says less than the schema.
     *
     * @param schema the canonical document
     * @return the Malli schema as EDN text
     * @throws IllegalArgumentException naming the path of the first part it cannot map, or for a document nested deeper
     *                                  than {@link Edn#MAX_DEPTH}
     */
    public static String malli(Map<String, Object> schema) {
        Edn.within(schema, "Malli");   // S5: the walk below recurses once per level
        return edn(toMalli(schema, "#"));
    }

    @SuppressWarnings("unchecked")
    private static Object toMalli(Map<String, Object> s, String path) {
        for (String k : s.keySet()) {
            if (!MAPPED.contains(k) && !ANNOTATIONS.contains(k) && !k.startsWith("x-") && !k.equals("$defs")) {
                throw new IllegalArgumentException("Malli: " + path + " uses " + k + ", which this rendering does not map");
            }
        }
        if (s.containsKey("const")) {
            return java.util.Arrays.asList(new Keyword("="), s.get("const"));
        }
        if (s.get("enum") instanceof List<?> choices) {
            List<Object> out = new ArrayList<>();
            out.add(new Keyword("enum"));
            out.addAll(choices);
            return out;
        }
        Object type = s.get("type");
        if (type instanceof List<?> types) {
            List<Object> named = types.stream().filter(t -> !"null".equals(t)).map(Object::toString).map(t -> (Object) t).toList();
            if (named.size() == 1 && types.size() == 2) {
                Map<String, Object> one = new LinkedHashMap<>(s);
                one.put("type", named.get(0));
                return List.of(new Keyword("maybe"), toMalli(one, path));
            }
            throw new IllegalArgumentException("Malli: " + path + " has the types " + types + ", which this rendering does not map");
        }
        if (type == null) {
            if (s.containsKey("properties")) {
                type = "object";
            } else if (s.containsKey("items")) {
                type = "array";
            } else {
                return new Keyword("any");
            }
        }
        return switch (String.valueOf(type)) {
            case "object" -> object(s, path);
            case "array" -> {
                Object items = s.get("items");
                Object item = items instanceof Map<?, ?> m ? toMalli((Map<String, Object>) m, path + "/items") : new Keyword("any");
                Map<Keyword, Object> props = bounds(s, "minItems", "maxItems");
                List<Object> out = new ArrayList<>();
                out.add(new Keyword("vector"));
                if (!props.isEmpty()) {
                    out.add(props);
                }
                out.add(item);
                yield out;
            }
            case "string" -> {
                Map<Keyword, Object> props = bounds(s, "minLength", "maxLength");
                if (s.get("format") instanceof String format) {
                    props.put(new Keyword("json-schema/format"), format);
                }
                Object base = props.isEmpty() ? new Keyword("string") : List.of(new Keyword("string"), props);
                if (s.get("pattern") instanceof String pattern) {
                    yield List.of(new Keyword("and"), base, List.of(new Keyword("re"), pattern));
                }
                yield base;
            }
            case "integer" -> bounded(new Keyword("int"), s);
            case "number" -> bounded(new Symbol("number?"), s);
            case "boolean" -> new Keyword("boolean");
            case "null" -> new Keyword("nil");
            default -> throw new IllegalArgumentException("Malli: " + path + " has the type " + type + ", which this rendering does not map");
        };
    }

    @SuppressWarnings("unchecked")
    private static Object object(Map<String, Object> s, String path) {
        List<Object> out = new ArrayList<>();
        out.add(new Keyword("map"));
        Object additional = s.get("additionalProperties");
        if (Boolean.FALSE.equals(additional)) {
            out.add(Map.of(new Keyword("closed"), true));
        } else if (additional != null && !Boolean.TRUE.equals(additional)) {
            throw new IllegalArgumentException("Malli: " + path + " has a schema for additionalProperties, which this rendering does not map");
        }
        List<String> required = s.get("required") instanceof List<?> r ? r.stream().map(String::valueOf).toList() : List.of();
        Map<String, Object> properties = s.get("properties") instanceof Map<?, ?> p ? (Map<String, Object>) p : Map.of();
        for (Map.Entry<String, Object> e : properties.entrySet()) {
            Object sub = e.getValue() instanceof Map<?, ?> m ? toMalli((Map<String, Object>) m, path + "/properties/" + e.getKey())
                    : new Keyword("any");
            Object key = Keyword.valid(e.getKey()) ? new Keyword(e.getKey()) : e.getKey();
            out.add(required.contains(e.getKey()) ? List.of(key, sub) : List.of(key, Map.of(new Keyword("optional"), true), sub));
        }
        for (String r : required) {
            if (!properties.containsKey(r)) {
                out.add(List.of(Keyword.valid(r) ? new Keyword(r) : r, new Keyword("any")));
            }
        }
        return out;
    }

    private static Object bounded(Object base, Map<String, Object> s) {
        Map<Keyword, Object> props = bounds(s, "minimum", "maximum");
        return props.isEmpty() ? base : List.of(base, props);
    }

    private static Map<Keyword, Object> bounds(Map<String, Object> s, String min, String max) {
        Map<Keyword, Object> out = new LinkedHashMap<>();
        if (s.get(min) instanceof Number n) {
            out.put(new Keyword("min"), n);
        }
        if (s.get(max) instanceof Number n) {
            out.put(new Keyword("max"), n);
        }
        return out;
    }

    // ------------------------------------------------------------------ Malli to JSON Schema (release 2)

    /**
     * The JSON Schema 2020-12 a Malli schema maps to without loss (srad/a2ui-remix.md §6.3.6 L3): the inverse of
     * {@link #malli}, so a schema card whose canonical form is Malli has its items checked through it. It maps
     * {@code [:map ...]} (with {@code {:closed true}} and {@code {:optional true}} keys), {@code :string}, {@code :int},
     * {@code :double}, {@code number?}, {@code :boolean}, {@code :nil}, {@code :any} and the predicates {@code string?},
     * {@code int?}, {@code boolean?}, {@code any?}, the properties {@code :min}, {@code :max} and
     * {@code :json-schema/format}, {@code [:re "..."]} and {@code [:and <string> [:re "..."]]}, {@code [:enum ...]},
     * {@code [:= v]}, {@code [:vector ...]} and {@code [:maybe ...]}. Anything else is refused, naming its path, rather
     * than checked loosely.
     *
     * @param malli the Malli schema as {@link Edn#read} reads it
     * @return the JSON Schema document
     * @throws IllegalArgumentException naming the path of the first part it cannot map, or for a schema nested deeper
     *                                  than {@link Edn#MAX_DEPTH}
     */
    public static Map<String, Object> jsonSchemaOfMalli(Object malli) {
        Edn.within(malli, "Malli");   // S5: the walk below recurses once per level
        Object out = fromMalli(malli, "#");
        @SuppressWarnings("unchecked")
        Map<String, Object> schema = (Map<String, Object>) out;
        return schema;
    }

    private static Map<String, Object> fromMalli(Object m, String path) {
        Map<String, Object> out = new LinkedHashMap<>();
        if (m instanceof Keyword k) {
            return scalar(k.name(), path, out);
        }
        if (m instanceof Symbol s) {
            String name = switch (s.name()) {
                case "string?" -> "string";
                case "int?", "integer?" -> "int";
                case "number?", "double?" -> "double";
                case "boolean?" -> "boolean";
                case "nil?" -> "nil";
                case "any?" -> "any";
                default -> throw new IllegalArgumentException("Malli: " + path + " uses the predicate " + s.name()
                        + ", which maps to no JSON Schema");
            };
            return scalar(name, path, out);
        }
        if (!(m instanceof List<?> form) || form.isEmpty()) {
            throw new IllegalArgumentException("Malli: " + path + " is " + Edn.canonical(m) + ", which is no Malli schema this maps");
        }
        Object head = form.get(0);
        String op = head instanceof Keyword k ? k.name() : head instanceof Symbol s ? s.name() : "";
        int at = 1;
        Map<?, ?> props = Map.of();
        if (form.size() > 1 && form.get(1) instanceof Map<?, ?> p) {
            props = p;
            at = 2;
        }
        List<?> children = form.subList(at, form.size());
        switch (op) {
            case "map" -> {
                out.put("type", "object");
                for (Object key : props.keySet()) {
                    if (!(key instanceof Keyword k && k.name().equals("closed"))) {
                        throw new IllegalArgumentException("Malli: " + path + " has the map property " + Edn.canonical(key) + ", which maps to no JSON Schema");
                    }
                }
                if (Boolean.TRUE.equals(props.get(new Keyword("closed")))) {
                    out.put("additionalProperties", false);
                }
                Map<String, Object> properties = new LinkedHashMap<>();
                List<Object> required = new ArrayList<>();
                for (Object child : children) {
                    if (!(child instanceof List<?> entry) || entry.size() < 2 || entry.size() > 3) {
                        throw new IllegalArgumentException("Malli: " + path + " has the map entry " + Edn.canonical(child) + ", which is not [key schema]");
                    }
                    Object key = entry.get(0);
                    String name = key instanceof Keyword k ? k.name() : key instanceof String s ? s : null;
                    if (name == null) {
                        throw new IllegalArgumentException("Malli: " + path + " has the key " + Edn.canonical(key) + ", which is neither a keyword nor a string");
                    }
                    boolean optional = false;
                    if (entry.size() == 3) {
                        if (!(entry.get(1) instanceof Map<?, ?> ep)) {
                            throw new IllegalArgumentException("Malli: " + path + "/properties/" + name + " has no property map before its schema");
                        }
                        for (Map.Entry<?, ?> e : ep.entrySet()) {
                            if (!(e.getKey() instanceof Keyword k && k.name().equals("optional"))) {
                                throw new IllegalArgumentException("Malli: " + path + "/properties/" + name + " has the entry property "
                                        + Edn.canonical(e.getKey()) + ", which maps to no JSON Schema");
                            }
                            optional = Boolean.TRUE.equals(e.getValue());
                        }
                    }
                    if (properties.containsKey(name)) {
                        throw new IllegalArgumentException("Malli: " + path + " names the key " + name + " twice");
                    }
                    properties.put(name, fromMalli(entry.get(entry.size() - 1), path + "/properties/" + name));
                    if (!optional) {
                        required.add(name);
                    }
                }
                if (!required.isEmpty()) {
                    out.put("required", required);
                }
                out.put("properties", properties);
                return out;
            }
            case "vector", "sequential" -> {
                if (children.size() != 1) {
                    throw new IllegalArgumentException("Malli: " + path + " is a " + op + " of " + children.size() + " schemas");
                }
                out.put("type", "array");
                for (Object key : props.keySet()) {
                    String name = key instanceof Keyword k ? k.name() : "";
                    if (!name.equals("min") && !name.equals("max")) {
                        throw new IllegalArgumentException("Malli: " + path + " has the property " + Edn.canonical(key) + ", which maps to no JSON Schema");
                    }
                }
                bounds(props, "minItems", "maxItems", path, out);
                Map<String, Object> item = fromMalli(children.get(0), path + "/items");
                if (!item.isEmpty()) {
                    out.put("items", item);
                }
                return out;
            }
            case "enum" -> {
                if (!props.isEmpty()) {
                    throw new IllegalArgumentException("Malli: " + path + " has enum properties, which map to no JSON Schema");
                }
                List<Object> values = new ArrayList<>();
                for (Object v : children) {
                    values.add(jsonValue(v, path));
                }
                out.put("enum", values);
                return out;
            }
            case "=" -> {
                if (children.size() != 1 || !props.isEmpty()) {
                    throw new IllegalArgumentException("Malli: " + path + " is an [:= ...] of " + children.size() + " values");
                }
                out.put("const", jsonValue(children.get(0), path));
                return out;
            }
            case "maybe" -> {
                if (children.size() != 1 || !props.isEmpty()) {
                    throw new IllegalArgumentException("Malli: " + path + " is a [:maybe ...] of " + children.size() + " schemas");
                }
                Map<String, Object> inner = fromMalli(children.get(0), path);
                if (inner.get("type") instanceof String t) {
                    inner.put("type", List.of(t, "null"));
                } else if (inner.get("enum") instanceof List<?> values) {
                    List<Object> with = new ArrayList<>(values);
                    with.add(null);
                    inner.put("enum", with);
                } else {
                    throw new IllegalArgumentException("Malli: " + path + " is a [:maybe ...] of a schema with no single type");
                }
                return inner;
            }
            case "re" -> {
                if (children.size() != 1 || !(children.get(0) instanceof String pattern) || !props.isEmpty()) {
                    throw new IllegalArgumentException("Malli: " + path + " is a [:re ...] without one pattern string");
                }
                out.put("type", "string");
                out.put("pattern", pattern);
                return out;
            }
            case "and" -> {
                // [:and <string schema> [:re "..."]], the form #malli writes for a pattern
                if (children.size() != 2 || !props.isEmpty()) {
                    throw new IllegalArgumentException("Malli: " + path + " is an [:and ...] other than a string and its [:re ...]");
                }
                Map<String, Object> base = fromMalli(children.get(0), path);
                Map<String, Object> re = fromMalli(children.get(1), path);
                if (!"string".equals(base.get("type")) || base.containsKey("pattern") || !(re.get("pattern") instanceof String p)
                        || re.size() != 2) {
                    throw new IllegalArgumentException("Malli: " + path + " is an [:and ...] other than a string and its [:re ...]");
                }
                base.put("pattern", p);
                return base;
            }
            case "string", "int", "double", "boolean", "nil", "any" -> {
                if (!children.isEmpty()) {
                    throw new IllegalArgumentException("Malli: " + path + " gives :" + op + " children");
                }
                scalar(op, path, out);
                for (Object key : props.keySet()) {
                    String name = key instanceof Keyword k ? k.name() : "";
                    if (!name.equals("min") && !name.equals("max") && !(op.equals("string") && name.equals("json-schema/format"))) {
                        throw new IllegalArgumentException("Malli: " + path + " has the property " + Edn.canonical(key) + ", which maps to no JSON Schema");
                    }
                }
                switch (op) {
                    case "string" -> {
                        bounds(props, "minLength", "maxLength", path, out);
                        if (props.get(new Keyword("json-schema/format")) instanceof String f) {
                            out.put("format", f);
                        }
                    }
                    case "int", "double" -> bounds(props, "minimum", "maximum", path, out);
                    default -> {
                        if (!props.isEmpty()) {
                            throw new IllegalArgumentException("Malli: " + path + " gives :" + op + " properties");
                        }
                    }
                }
                return out;
            }
            default -> {
                if (head instanceof Symbol s && children.isEmpty()) {
                    // [number? {:min 0 :max 10}], the form #malli writes for a bounded number
                    Map<String, Object> scalar = fromMalli(s, path);
                    String type = String.valueOf(scalar.get("type"));
                    for (Object key : props.keySet()) {
                        String name = key instanceof Keyword k ? k.name() : "";
                        if (!(name.equals("min") || name.equals("max")) || !(type.equals("number") || type.equals("integer"))) {
                            throw new IllegalArgumentException("Malli: " + path + " has the property " + Edn.canonical(key)
                                    + " on " + s.name() + ", which maps to no JSON Schema");
                        }
                    }
                    bounds(props, "minimum", "maximum", path, scalar);
                    return scalar;
                }
                throw new IllegalArgumentException("Malli: " + path + " uses " + (op.isEmpty() ? Edn.canonical(head) : op)
                        + ", which maps to no JSON Schema");
            }
        }
    }

    private static Map<String, Object> scalar(String name, String path, Map<String, Object> out) {
        switch (name) {
            case "string" -> out.put("type", "string");
            case "int" -> out.put("type", "integer");
            case "double" -> out.put("type", "number");
            case "boolean" -> out.put("type", "boolean");
            case "nil" -> out.put("type", "null");
            case "any" -> {
                // any value: the empty schema
            }
            default -> throw new IllegalArgumentException("Malli: " + path + " uses :" + name + ", which maps to no JSON Schema");
        }
        return out;
    }

    private static void bounds(Map<?, ?> props, String min, String max, String path, Map<String, Object> out) {
        for (Map.Entry<?, ?> e : props.entrySet()) {
            String name = e.getKey() instanceof Keyword k ? k.name() : "";
            if (name.equals("min") || name.equals("max")) {
                if (!(e.getValue() instanceof Number n)) {
                    throw new IllegalArgumentException("Malli: " + path + " has a :" + name + " that is not a number");
                }
                out.put(name.equals("min") ? min : max, n instanceof BigDecimal d ? d.doubleValue() : n);
            }
        }
    }

    private static Object jsonValue(Object v, String path) {
        if (v == null || v instanceof String || v instanceof Boolean || v instanceof Long || v instanceof BigInteger
                || v instanceof Double) {
            return v;
        }
        throw new IllegalArgumentException("Malli: " + path + " holds the value " + Edn.canonical(v)
                + ", which JSON cannot carry as it is");
    }

    // ------------------------------------------------------------------ JSON-LD

    /**
     * The JSON-LD rendering: an OWL class for the document's {@code $id}, a datatype or object property per property, and a
     * SHACL node shape whose required properties have {@code sh:minCount 1}.
     *
     * @param schema the canonical document
     * @return the JSON-LD text (canonical JSON)
     * @throws IllegalArgumentException when the document names no {@code $id}
     */
    @SuppressWarnings("unchecked")
    public static String jsonLd(Map<String, Object> schema) {
        if (!(schema.get("$id") instanceof String iri) || iri.isBlank()) {
            throw new IllegalArgumentException("JSON-LD: the schema names no $id");
        }
        String base = iri.endsWith("#") || iri.endsWith("/") ? iri : iri + "#";
        List<Object> nodes = new ArrayList<>();
        Map<String, Object> cls = new LinkedHashMap<>();
        cls.put("@id", iri);
        cls.put("@type", "owl:Class");
        cls.put("rdfs:label", schema.get("title") instanceof String t ? t : iri);
        nodes.add(cls);
        List<String> required = schema.get("required") instanceof List<?> r ? r.stream().map(String::valueOf).toList() : List.of();
        List<Object> shapeProps = new ArrayList<>();
        Map<String, Object> properties = schema.get("properties") instanceof Map<?, ?> p ? (Map<String, Object>) p : Map.of();
        for (Map.Entry<String, Object> e : new TreeMap<>(properties).entrySet()) {
            Map<String, Object> def = e.getValue() instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
            String range = xsd(def);
            boolean object = range.isEmpty();
            Map<String, Object> prop = new LinkedHashMap<>();
            prop.put("@id", base + e.getKey());
            prop.put("@type", object ? "owl:ObjectProperty" : "owl:DatatypeProperty");
            prop.put("rdfs:domain", Map.of("@id", iri));
            if (!object) {
                prop.put("rdfs:range", Map.of("@id", range));
            }
            nodes.add(prop);
            Map<String, Object> sp = new LinkedHashMap<>();
            sp.put("sh:path", Map.of("@id", base + e.getKey()));
            if (!object) {
                sp.put("sh:datatype", Map.of("@id", range));
            }
            if (required.contains(e.getKey())) {
                sp.put("sh:minCount", 1);
            }
            shapeProps.add(sp);
        }
        Map<String, Object> shape = new LinkedHashMap<>();
        shape.put("@id", iri + (iri.endsWith("#") || iri.endsWith("/") ? "Shape" : "#Shape"));
        shape.put("@type", "sh:NodeShape");
        shape.put("sh:targetClass", Map.of("@id", iri));
        shape.put("sh:property", shapeProps);
        nodes.add(shape);
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("@context", Map.of("owl", "http://www.w3.org/2002/07/owl#", "rdfs", "http://www.w3.org/2000/01/rdf-schema#",
                "sh", "http://www.w3.org/ns/shacl#", "xsd", "http://www.w3.org/2001/XMLSchema#"));
        doc.put("@graph", nodes);
        return SchemaCards.canonicalJson(doc);
    }

    /** A property's XSD datatype under the value rules; empty for an object or an array (an object property). */
    private static String xsd(Map<String, Object> def) {
        Object type = def.get("type");
        if (type instanceof List<?> types) {
            type = types.stream().map(String::valueOf).filter(t -> !"null".equals(t)).findFirst().orElse("string");
        }
        String format = def.get("format") instanceof String f ? f : "";
        return switch (String.valueOf(type)) {
            case "integer" -> "xsd:integer";
            case "number" -> "xsd:double";
            case "boolean" -> "xsd:boolean";
            case "object", "array" -> "";
            default -> switch (format) {
                case "date" -> "xsd:date";
                case "date-time" -> "xsd:dateTime";
                case "time" -> "xsd:time";
                case "decimal" -> "xsd:decimal";
                default -> "xsd:string";
            };
        };
    }

    // ------------------------------------------------------------------ EDN

    /** An EDN keyword, written {@code :name}. */
    public record Keyword(String name) {
        /** Whether a name reads back as a keyword: letters, digits and {@code * + ! - _ ' ? < > = . /}, not starting with a digit. */
        public static boolean valid(String name) {
            return name != null && name.matches("[A-Za-z*+!_'?<>=\\-][A-Za-z0-9*+!_'?<>=.\\-]*(/[A-Za-z0-9*+!_'?<>=.\\-]+)?");
        }
    }

    /** An EDN symbol, written as its name. */
    public record Symbol(String name) {
    }

    /**
     * EDN text (the {@code edn-format} spec): maps as {@code {k v}}, lists as vectors, text as strings with {@code \"},
     * {@code \\}, {@code \n}, {@code \r}, {@code \t} and {@code \}{@code uXXXX} for other control characters escaped,
     * integers as integers, other numbers as decimals ({@link BigDecimal} with {@code M}), booleans, {@code nil},
     * {@link Keyword}s and {@link Symbol}s. A map's text keys that read as keywords become keywords, the way a Clojure
     * program reads JSON with keyword keys; others stay strings.
     *
     * @param value maps, lists, text, numbers, booleans, nulls, keywords and symbols
     * @return the EDN text
     */
    public static String edn(Object value) {
        Edn.within(value, "EDN");
        StringBuilder out = new StringBuilder();
        writeEdn(value, out);
        return out.toString();
    }

    private static void writeEdn(Object value, StringBuilder out) {
        if (value == null) {
            out.append("nil");
        } else if (value instanceof Boolean b) {
            out.append(b);
        } else if (value instanceof Keyword k) {
            out.append(':').append(k.name());
        } else if (value instanceof Symbol s) {
            out.append(s.name());
        } else if (value instanceof String s) {
            ednString(s, out);
        } else if (value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte) {
            out.append(value);
        } else if (value instanceof BigInteger i) {
            out.append(i).append(i.bitLength() < 64 ? "" : "N");
        } else if (value instanceof BigDecimal d) {
            out.append(d.toPlainString()).append('M');
        } else if (value instanceof Number n) {
            double d = n.doubleValue();
            if (Double.isNaN(d) || Double.isInfinite(d)) {
                out.append(Double.isNaN(d) ? "##NaN" : d > 0 ? "##Inf" : "##-Inf");
            } else {
                String text = Double.toString(d);
                out.append(text.contains("E") ? text.replace("E", "e") : text);
            }
        } else if (value instanceof Map<?, ?> map) {
            out.append('{');
            boolean first = true;
            for (Map.Entry<?, ?> e : map.entrySet()) {
                if (!first) {
                    out.append(", ");
                }
                first = false;
                Object k = e.getKey() instanceof String s && Keyword.valid(s) ? new Keyword(s) : e.getKey();
                writeEdn(k, out);
                out.append(' ');
                writeEdn(e.getValue(), out);
            }
            out.append('}');
        } else if (value instanceof Iterable<?> list) {
            out.append('[');
            boolean first = true;
            for (Object element : list) {
                if (!first) {
                    out.append(' ');
                }
                first = false;
                writeEdn(element, out);
            }
            out.append(']');
        } else {
            ednString(String.valueOf(value), out);
        }
    }

    private static void ednString(String s, StringBuilder out) {
        out.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }
}
