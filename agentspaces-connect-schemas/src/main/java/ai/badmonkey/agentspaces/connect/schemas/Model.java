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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The subset of JSON Schema 2020-12 the forms of this module render (srad/a2ui-remix.md §6.3.6 L2), read into one tree so
 * every form maps the same reading. It is the subset the SDK's Malli rendering maps, plus {@code contentEncoding} (binary
 * data) and the extension keywords {@code x-precision} and {@code x-scale} (a decimal's precision and scale, which Avro,
 * Iceberg and Parquet need and JSON Schema does not say). Annotations and other {@code x-} keywords are ignored; every
 * other keyword ({@code $ref}, {@code oneOf}, {@code anyOf}, {@code allOf}, {@code not}, {@code patternProperties}, a
 * schema for {@code additionalProperties}, a type list other than one type and {@code null}) is refused, naming its path,
 * so a rendering never stands for a type it cannot say.
 */
final class Model {

    private static final Set<String> ANNOTATIONS = Set.of("$schema", "$id", "$comment", "title", "description", "default",
            "examples", "readOnly", "writeOnly", "deprecated", "contentMediaType", "$defs");
    private static final Set<String> MAPPED = Set.of("type", "properties", "required", "additionalProperties", "items",
            "enum", "const", "format", "minLength", "maxLength", "pattern", "minimum", "maximum", "minItems", "maxItems",
            "contentEncoding", "x-precision", "x-scale");
    private static final Pattern ENUM_PATTERN = Pattern.compile("\\^\\(\\?:(.*)\\)\\$");

    private Model() {
    }

    /** A type in the tree. */
    sealed interface Node permits Obj, Arr, Str, Int, Num, Bool, Choice, Any {
    }

    /** An object: its properties in declared order, and whether it is closed ({@code additionalProperties: false}). */
    record Obj(List<Prop> props, boolean closed) implements Node {
    }

    /** One property of an object; {@code nullable} for a type list of one type and {@code null}. */
    record Prop(String name, Node type, boolean required, boolean nullable) {
    }

    /** An array of one item type, with its bounds. */
    record Arr(Node items, Number minItems, Number maxItems) implements Node {
    }

    /**
     * Text: its {@code format} (empty for none), bounds, pattern, a decimal's precision and scale, and a binary
     * {@code contentEncoding}.
     */
    record Str(String format, Number minLength, Number maxLength, String pattern, Integer precision, Integer scale,
               String encoding) implements Node {
        boolean binary() {
            return encoding != null && !encoding.isEmpty();
        }
    }

    /** An integer and its bounds. */
    record Int(Number minimum, Number maximum) implements Node {
    }

    /** A number and its bounds. */
    record Num(Number minimum, Number maximum) implements Node {
    }

    /** A boolean. */
    record Bool() implements Node {
    }

    /** A choice of values ({@code enum}, or {@code const} as a choice of one). */
    record Choice(List<Object> values) implements Node {
        boolean allText() {
            return values.stream().allMatch(v -> v instanceof String);
        }
    }

    /** Any value ({@code {}}). */
    record Any() implements Node {
    }

    /**
     * Reads a document whose root is an object.
     *
     * @param schema the JSON Schema document
     * @param form   the form's name, for a refusal's message
     * @return the root object
     * @throws IllegalArgumentException naming the path of the first part outside the subset
     */
    static Obj root(Map<String, Object> schema, String form) {
        Node root = node(schema, "#", form);
        if (!(root instanceof Obj obj)) {
            throw new IllegalArgumentException(form + ": # is not an object, and a " + form + " schema describes records");
        }
        return obj;
    }

    @SuppressWarnings("unchecked")
    private static Node node(Map<String, Object> s, String path, String form) {
        for (String k : s.keySet()) {
            if (!MAPPED.contains(k) && !ANNOTATIONS.contains(k) && !k.startsWith("x-")) {
                throw new IllegalArgumentException(form + ": " + path + " uses " + k + ", which this rendering does not map");
            }
        }
        if (s.containsKey("const")) {
            List<Object> one = new ArrayList<>();
            one.add(s.get("const"));
            return new Choice(one);
        }
        if (s.get("enum") instanceof List<?> values) {
            return new Choice(new ArrayList<>(values.stream().filter(v -> v != null).map(v -> (Object) v).toList()));
        }
        Object type = s.get("type");
        if (type instanceof List<?> types) {
            List<?> named = types.stream().filter(t -> !"null".equals(t)).toList();
            if (named.size() == 1 && types.size() == 2) {
                type = named.get(0);
            } else {
                throw new IllegalArgumentException(form + ": " + path + " has the types " + types + ", which this rendering does not map");
            }
        }
        if (type == null) {
            if (s.containsKey("properties")) {
                type = "object";
            } else if (s.containsKey("items")) {
                type = "array";
            } else if (s.containsKey("contentEncoding")) {
                type = "string";
            } else {
                return new Any();
            }
        }
        return switch (String.valueOf(type)) {
            case "object" -> {
                Object additional = s.get("additionalProperties");
                if (additional != null && !(additional instanceof Boolean)) {
                    throw new IllegalArgumentException(form + ": " + path + " has a schema for additionalProperties, which this rendering does not map");
                }
                List<String> required = s.get("required") instanceof List<?> r ? r.stream().map(String::valueOf).toList() : List.of();
                Map<String, Object> properties = s.get("properties") instanceof Map<?, ?> p ? (Map<String, Object>) p : Map.of();
                List<Prop> props = new ArrayList<>();
                for (Map.Entry<String, Object> e : properties.entrySet()) {
                    Map<String, Object> sub = e.getValue() instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
                    Node child = node(sub, path + "/properties/" + e.getKey(), form);
                    boolean nullable = sub.get("type") instanceof List<?> t && t.stream().anyMatch("null"::equals)
                            || sub.get("enum") instanceof List<?> v && v.stream().anyMatch(java.util.Objects::isNull);
                    props.add(new Prop(e.getKey(), child, required.contains(e.getKey()), nullable));
                }
                for (String r : required) {
                    if (!properties.containsKey(r)) {
                        props.add(new Prop(r, new Any(), true, false));
                    }
                }
                yield new Obj(props, Boolean.FALSE.equals(additional));
            }
            case "array" -> {
                Object items = s.get("items");
                Node item = items instanceof Map<?, ?> m ? node((Map<String, Object>) m, path + "/items", form) : new Any();
                yield new Arr(item, number(s, "minItems"), number(s, "maxItems"));
            }
            case "string" -> {
                Integer precision = s.get("x-precision") instanceof Number n ? n.intValue() : null;
                Integer scale = s.get("x-scale") instanceof Number n ? n.intValue() : null;
                yield new Str(s.get("format") instanceof String f ? f : "", number(s, "minLength"), number(s, "maxLength"),
                        s.get("pattern") instanceof String p ? p : null, precision, scale,
                        s.get("contentEncoding") instanceof String enc ? enc : null);
            }
            case "integer" -> new Int(number(s, "minimum"), number(s, "maximum"));
            case "number" -> new Num(number(s, "minimum"), number(s, "maximum"));
            case "boolean" -> new Bool();
            default -> throw new IllegalArgumentException(form + ": " + path + " has the type " + type + ", which this rendering does not map");
        };
    }

    private static Number number(Map<String, Object> s, String key) {
        return s.get(key) instanceof Number n ? n : null;
    }

    // ------------------------------------------------------------------ helpers the forms share

    /** Whether a name is a name in Avro, Parquet and XSD alike: a letter or {@code _}, then letters, digits and {@code _}. */
    static boolean plainName(String name) {
        return name != null && name.matches("[A-Za-z_][A-Za-z0-9_]*");
    }

    /**
     * The type's name: its {@code title} when that is a plain name, else the last segment of its {@code $id} with every
     * other character replaced by {@code _}, else {@code Record}.
     */
    static String typeName(Map<String, Object> schema) {
        if (schema.get("title") instanceof String t && plainName(t)) {
            return t;
        }
        if (schema.get("$id") instanceof String id && !id.isBlank()) {
            String last = id.replaceAll("[#/:]+$", "");
            int cut = Math.max(Math.max(last.lastIndexOf('/'), last.lastIndexOf('#')), last.lastIndexOf(':'));
            String segment = last.substring(cut + 1).replaceAll("[^A-Za-z0-9_]", "_");
            if (!segment.isEmpty()) {
                return Character.isDigit(segment.charAt(0)) ? "_" + segment : segment;
            }
        }
        return "Record";
    }

    /** An enum of text values as one regular expression: {@code ^(?:a|b)$}, each value's special characters escaped. */
    static String enumPattern(List<Object> values) {
        List<String> escaped = new ArrayList<>();
        for (Object v : values) {
            escaped.add(String.valueOf(v).replaceAll("([\\\\.\\[\\]{}()*+?^$|])", "\\\\$1"));
        }
        return "^(?:" + String.join("|", escaped) + ")$";
    }

    /** The text values of a pattern {@link #enumPattern} wrote, or null for any other pattern. */
    static List<Object> enumOfPattern(String pattern) {
        if (pattern == null) {
            return null;
        }
        java.util.regex.Matcher m = ENUM_PATTERN.matcher(pattern);
        if (!m.matches()) {
            return null;
        }
        List<Object> out = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        String body = m.group(1);
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c == '\\' && i + 1 < body.length()) {
                char next = body.charAt(++i);
                if ("\\.[]{}()*+?^$|".indexOf(next) < 0) {
                    return null;   // an escape enumPattern never writes: a real pattern
                }
                current.append(next);
            } else if (c == '|') {
                out.add(current.toString());
                current.setLength(0);
            } else if ("\\.[]{}()*+?^$".indexOf(c) >= 0) {
                return null;   // an unescaped special character: a real pattern
            } else {
                current.append(c);
            }
        }
        out.add(current.toString());
        return out;
    }

    /** A JSON Schema document under construction, in insertion order. */
    static Map<String, Object> schema() {
        return new LinkedHashMap<>();
    }

    /** A number as JSON reads it: integral values as integers. */
    static Object json(Number n) {
        if (n instanceof BigDecimal d) {
            try {
                return d.toBigIntegerExact();
            } catch (ArithmeticException fraction) {
                return d.doubleValue();
            }
        }
        if (n instanceof Integer || n instanceof Long || n instanceof Short || n instanceof Byte || n instanceof BigInteger) {
            return n instanceof BigInteger ? n : BigInteger.valueOf(n.longValue());
        }
        double d = n.doubleValue();
        return d == Math.rint(d) && !Double.isInfinite(d) && Math.abs(d) < 1e15 ? BigInteger.valueOf((long) d) : d;
    }

    /** The property map of a JSON Schema object under construction. */
    static Map<String, Object> object(Map<String, Object> properties, List<String> required) {
        Map<String, Object> out = schema();
        out.put("type", "object");
        if (!required.isEmpty()) {
            out.put("required", List.copyOf(required));
        }
        out.put("properties", properties);
        return out;
    }

    /** {@code {"type": type}} with a format when one is given. */
    static Map<String, Object> scalar(String type, String format) {
        Map<String, Object> out = schema();
        out.put("type", type);
        if (format != null && !format.isEmpty()) {
            out.put("format", format);
        }
        return out;
    }
}
