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
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Avro ({@code application/vnd.apache.avro+json}, srad/a2ui-remix.md §6.3.6 L2): a record schema in JSON.
 *
 * <ul>
 *   <li><b>Rendering.</b> An object becomes a record named by the schema's {@code title} (or its {@code $id}'s last
 *       segment), a nested object a record named {@code <Parent>_<field>}. {@code string}, {@code integer},
 *       {@code number}, {@code boolean} become {@code string}, {@code long}, {@code double}, {@code boolean}; the formats
 *       {@code date}, {@code date-time}, {@code time}, {@code uuid} the logical types {@code date},
 *       {@code timestamp-micros}, {@code time-micros}, {@code uuid}; {@code decimal} with {@code x-precision} (and
 *       {@code x-scale}) a {@code bytes} decimal; binary text ({@code contentEncoding}) {@code bytes}; a text
 *       {@code enum} an Avro enum; an array an Avro array; a property that is not required, or may be null, a union with
 *       {@code null} first and the default {@code null}. Value constraints (lengths, patterns, bounds) are not Avro's and
 *       are left out. A decimal without a precision, a non-text enum, a free value ({@code {}}) or a name Avro does not
 *       allow is refused, naming its path.</li>
 *   <li><b>Canonical form.</b> The Avro Parsing Canonical Form (Avro specification, "Parsing Canonical Form for
 *       Schemas") with logical types kept (srad/a2ui-remix.md §6.8 L10), in UTF-8: the digest is its SHA-256. It keeps
 *       names, types, fields, symbols, items, values and sizes, then {@code logicalType}, and a decimal's
 *       {@code precision} and {@code scale}; it drops docs, defaults, aliases and every other property
 *       ({@link #parsingFormWithLogicalTypes}).</li>
 *   <li><b>Checks.</b> The JSON Schema of the document: records as objects whose non-null fields are required, the
 *       logical types as the value rules' formats ({@code date} as text, a decimal as decimal text), {@code bytes} and
 *       {@code fixed} as binary, enums as text choices, maps as objects, other unions as {@code anyOf}. Logical types are
 *       read from the document the digest verified, which covers them.</li>
 * </ul>
 */
public final class AvroForm implements SchemaForm {

    private static final String FORM = "Avro";

    @Override
    public String mediaType() {
        return SchemaCard.AVRO;
    }

    @Override
    public String render(Map<String, Object> jsonSchema) {
        Model.Obj root = Model.root(jsonSchema, FORM);
        Map<String, Object> record = record(Model.typeName(jsonSchema), root, "#");
        if (jsonSchema.get("description") instanceof String doc) {
            record.put("doc", doc);
        }
        String json = SchemaCards.canonicalJson(record);
        try {
            return parse(json).toString();
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(FORM + ": # does not make an Avro schema: " + e.getMessage(), e);
        }
    }

    private Map<String, Object> record(String name, Model.Obj obj, String path) {
        if (!Model.plainName(name)) {
            throw new IllegalArgumentException(FORM + ": " + path + " would be the record " + name + ", which is not an Avro name");
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("type", "record");
        out.put("name", name);
        List<Object> fields = new ArrayList<>();
        for (Model.Prop p : obj.props()) {
            String at = path + "/properties/" + p.name();
            if (!Model.plainName(p.name())) {
                throw new IllegalArgumentException(FORM + ": " + at + " is not an Avro name");
            }
            Object type = type(p.type(), name + "_" + p.name(), at);
            Map<String, Object> field = new LinkedHashMap<>();
            field.put("name", p.name());
            if (!p.required() || p.nullable()) {
                field.put("type", List.of("null", type));
                field.put("default", null);
            } else {
                field.put("type", type);
            }
            fields.add(field);
        }
        out.put("fields", fields);
        return out;
    }

    private Object type(Model.Node node, String name, String path) {
        return switch (node) {
            case Model.Obj obj -> record(name, obj, path);
            case Model.Arr arr -> {
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("type", "array");
                out.put("items", type(arr.items(), name + "_item", path + "/items"));
                yield out;
            }
            case Model.Str str -> string(str, path);
            case Model.Int i -> "long";
            case Model.Num n -> "double";
            case Model.Bool b -> "boolean";
            case Model.Choice c -> {
                if (!c.allText() || c.values().stream().anyMatch(v -> !Model.plainName((String) v))) {
                    throw new IllegalArgumentException(FORM + ": " + path + " has the values " + c.values()
                            + ", which are not all Avro enum symbols");
                }
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("type", "enum");
                out.put("name", name);
                out.put("symbols", c.values());
                yield out;
            }
            case Model.Any a -> throw new IllegalArgumentException(FORM + ": " + path + " may hold any value, which Avro cannot say");
        };
    }

    private Object string(Model.Str s, String path) {
        if (s.binary()) {
            return "bytes";
        }
        Map<String, Object> out = new LinkedHashMap<>();
        switch (s.format()) {
            case "date" -> {
                out.put("type", "int");
                out.put("logicalType", "date");
            }
            case "date-time" -> {
                out.put("type", "long");
                out.put("logicalType", "timestamp-micros");
            }
            case "local-date-time" -> {
                out.put("type", "long");
                out.put("logicalType", "local-timestamp-micros");
            }
            case "time" -> {
                out.put("type", "long");
                out.put("logicalType", "time-micros");
            }
            case "uuid" -> {
                out.put("type", "string");
                out.put("logicalType", "uuid");
            }
            case "decimal" -> {
                if (s.precision() == null) {
                    throw new IllegalArgumentException(FORM + ": " + path + " is a decimal with no x-precision, which an Avro decimal needs");
                }
                out.put("type", "bytes");
                out.put("logicalType", "decimal");
                out.put("precision", s.precision());
                out.put("scale", s.scale() == null ? 0 : s.scale());
            }
            default -> {
                return "string";
            }
        }
        return out;
    }

    // ------------------------------------------------------------------ canonical form

    @Override
    public boolean canonical() {
        return true;
    }

    @Override
    public byte[] canonicalBytes(String document) {
        return parsingFormWithLogicalTypes(parse(document)).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * srad/a2ui-remix.md §6.8 L10, SPEC §6.1a: the Avro Parsing Canonical Form (Avro specification, as
     * {@code SchemaNormalization.toParsingForm} writes it) with each schema's {@code logicalType} kept, and a decimal's
     * {@code precision} and {@code scale} (0 when absent), after the attributes the form keeps. A schema with a logical type
     * is therefore never written in its primitive's simple form. Two schemas that differ only in a logical type have
     * different bytes. Logical types are read as the document writes them (Avro's {@code logicalType} property), known
     * or not; a {@code decimal} whose precision is not a positive integer, or whose scale is not an integer from 0 to the
     * precision, is refused.
     *
     * @param schema the parsed schema
     * @return the canonical text
     */
    static String parsingFormWithLogicalTypes(Schema schema) {
        StringBuilder out = new StringBuilder();
        build(new java.util.HashSet<>(), schema, out);
        return out.toString();
    }

    private static void build(java.util.Set<String> named, Schema s, StringBuilder o) {
        Schema.Type st = s.getType();
        switch (st) {
            case UNION -> {
                o.append('[');
                boolean first = true;
                for (Schema branch : s.getTypes()) {
                    if (!first) {
                        o.append(',');
                    }
                    first = false;
                    build(named, branch, o);
                }
                o.append(']');
            }
            case ARRAY, MAP -> {
                o.append("{\"type\":\"").append(st.getName()).append('"');
                if (st == Schema.Type.ARRAY) {
                    build(named, s.getElementType(), o.append(",\"items\":"));
                } else {
                    build(named, s.getValueType(), o.append(",\"values\":"));
                }
                logical(s, o);
                o.append('}');
            }
            case ENUM, FIXED, RECORD -> {
                String name = s.getFullName();
                if (!named.add(name)) {
                    o.append('"').append(name).append('"');
                    return;
                }
                o.append("{\"name\":\"").append(name).append("\",\"type\":\"").append(st.getName()).append('"');
                if (st == Schema.Type.ENUM) {
                    o.append(",\"symbols\":[");
                    boolean first = true;
                    for (String symbol : s.getEnumSymbols()) {
                        if (!first) {
                            o.append(',');
                        }
                        first = false;
                        o.append('"').append(symbol).append('"');
                    }
                    o.append(']');
                } else if (st == Schema.Type.FIXED) {
                    o.append(",\"size\":").append(s.getFixedSize());
                } else {
                    o.append(",\"fields\":[");
                    boolean first = true;
                    for (Schema.Field f : s.getFields()) {
                        if (!first) {
                            o.append(',');
                        }
                        first = false;
                        o.append("{\"name\":\"").append(f.name()).append('"');
                        build(named, f.schema(), o.append(",\"type\":"));
                        o.append('}');
                    }
                    o.append(']');
                }
                logical(s, o);
                o.append('}');
            }
            default -> {
                if (s.getProp(LogicalType.LOGICAL_TYPE_PROP) == null) {
                    o.append('"').append(st.getName()).append('"');
                } else {
                    o.append("{\"type\":\"").append(st.getName()).append('"');
                    logical(s, o);
                    o.append('}');
                }
            }
        }
    }

    /** Appends a schema's logical type, and a decimal's precision and scale (L10). */
    private static void logical(Schema s, StringBuilder o) {
        String logicalType = s.getProp(LogicalType.LOGICAL_TYPE_PROP);
        if (logicalType == null) {
            return;
        }
        o.append(",\"logicalType\":").append(SchemaCards.canonicalJson(logicalType));
        if ("decimal".equals(logicalType)) {
            long precision = whole(s.getObjectProp("precision"), "precision");
            Object scaleProp = s.getObjectProp("scale");
            long scale = scaleProp == null ? 0 : whole(scaleProp, "scale");
            if (precision < 1 || scale < 0 || scale > precision) {
                throw new IllegalArgumentException("not an Avro schema: the decimal " + s + " has precision " + precision
                        + " and scale " + scale + "; the precision must be positive and the scale from 0 to it");
            }
            o.append(",\"precision\":").append(precision).append(",\"scale\":").append(scale);
        }
    }

    private static long whole(Object value, String what) {
        if (value instanceof Integer || value instanceof Long) {
            return ((Number) value).longValue();
        }
        throw new IllegalArgumentException("not an Avro schema: a decimal's " + what + " must be an integer, not " + value);
    }

    private static Schema parse(String document) {
        try {
            return new Schema.Parser().parse(document);
        } catch (SchemaParseException | org.apache.avro.AvroTypeException e) {
            throw new IllegalArgumentException("not an Avro schema: " + e.getMessage(), e);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("not an Avro schema: " + e.getMessage(), e);
        }
    }

    // ------------------------------------------------------------------ checks

    @Override
    public Optional<Map<String, Object>> jsonSchema(String document) {
        Schema schema = parse(document);
        if (schema.getType() != Schema.Type.RECORD) {
            throw new IllegalArgumentException(FORM + ": the schema is a " + schema.getType() + ", not a record");
        }
        Map<String, Object> out = toJson(schema);
        out.put("title", schema.getName());
        return Optional.of(out);
    }

    private static Map<String, Object> toJson(Schema s) {
        LogicalType logical = s.getLogicalType();
        if (logical instanceof LogicalTypes.Decimal d) {
            Map<String, Object> out = Model.scalar("string", "decimal");
            out.put("x-precision", d.getPrecision());
            out.put("x-scale", d.getScale());
            return out;
        }
        if (logical != null) {
            switch (logical.getName()) {
                case "date" -> {
                    return Model.scalar("string", "date");
                }
                case "timestamp-millis", "timestamp-micros", "timestamp-nanos" -> {
                    return Model.scalar("string", "date-time");
                }
                case "local-timestamp-millis", "local-timestamp-micros", "local-timestamp-nanos" -> {
                    return Model.scalar("string", "local-date-time");
                }
                case "time-millis", "time-micros" -> {
                    return Model.scalar("string", "time");
                }
                case "uuid" -> {
                    return Model.scalar("string", "uuid");
                }
                default -> {
                    // a logical type this reading does not know: its underlying type stands
                }
            }
        }
        return switch (s.getType()) {
            case RECORD -> {
                Map<String, Object> properties = new LinkedHashMap<>();
                List<String> required = new ArrayList<>();
                for (Schema.Field f : s.getFields()) {
                    Schema type = f.schema();
                    boolean optional = false;
                    if (type.getType() == Schema.Type.UNION && type.getTypes().stream().anyMatch(t -> t.getType() == Schema.Type.NULL)) {
                        List<Schema> rest = type.getTypes().stream().filter(t -> t.getType() != Schema.Type.NULL).toList();
                        optional = true;
                        type = rest.size() == 1 ? rest.get(0) : Schema.createUnion(rest);
                    }
                    properties.put(f.name(), toJson(type));
                    if (!optional) {
                        required.add(f.name());
                    }
                }
                yield Model.object(properties, required);
            }
            case ENUM -> {
                Map<String, Object> out = Model.schema();
                out.put("enum", List.copyOf(s.getEnumSymbols()));
                yield out;
            }
            case ARRAY -> {
                Map<String, Object> out = Model.schema();
                out.put("type", "array");
                out.put("items", toJson(s.getElementType()));
                yield out;
            }
            case MAP -> Model.scalar("object", null);
            case UNION -> {
                List<Object> any = new ArrayList<>();
                for (Schema branch : s.getTypes()) {
                    any.add(branch.getType() == Schema.Type.NULL ? Model.scalar("null", null) : toJson(branch));
                }
                Map<String, Object> out = Model.schema();
                out.put("anyOf", any);
                yield out;
            }
            case STRING -> Model.scalar("string", null);
            case INT, LONG -> Model.scalar("integer", null);
            case FLOAT, DOUBLE -> Model.scalar("number", null);
            case BOOLEAN -> Model.scalar("boolean", null);
            case NULL -> Model.scalar("null", null);
            case BYTES, FIXED -> {
                Map<String, Object> out = Model.schema();
                out.put("contentEncoding", "base64");
                yield out;
            }
        };
    }
}
