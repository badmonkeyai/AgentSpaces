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
import ai.badmonkey.agentspaces.connect.spi.SchemaForm;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * A Parquet message type ({@code application/vnd.apache.parquet.schema}, srad/a2ui-remix.md §6.3.6 L2): the schema text
 * Parquet prints for a file's footer schema ({@code message Name { required binary id (STRING); ... }}).
 *
 * <ul>
 *   <li><b>Rendering.</b> A message named by the schema's {@code title} (or its {@code $id}'s last segment), one field
 *       per property, {@code required} when the JSON Schema requires it and it may not be null, else {@code optional}.
 *       Text becomes {@code binary (STRING)}, {@code integer} {@code int64}, {@code number} {@code double},
 *       {@code boolean} {@code boolean}; the formats {@code date}, {@code date-time}, {@code local-date-time},
 *       {@code time}, {@code uuid} become {@code int32 (DATE)}, {@code int64 (TIMESTAMP(MICROS,true))},
 *       {@code int64 (TIMESTAMP(MICROS,false))}, {@code int64 (TIME(MICROS,true))} and
 *       {@code fixed_len_byte_array(16) (UUID)}; {@code decimal} with {@code x-precision} (and {@code x-scale})
 *       {@code binary (DECIMAL(P,S))}; binary text {@code binary}; a text {@code enum} {@code binary (ENUM)}; an object a
 *       group; an array the three-level {@code LIST} group. Value constraints and an enum's choices are not Parquet's and
 *       are left out. A decimal without a precision, a free value, or a name the schema text cannot carry is
 *       refused.</li>
 *   <li><b>Canonical form.</b> The message type parsed by Parquet's {@code MessageTypeParser} and printed again by
 *       Parquet, in UTF-8: layout and comments fall away, the field order and every annotation stay. The digest is its
 *       SHA-256.</li>
 *   <li><b>Checks.</b> The JSON Schema of the message: required fields required, repeated fields and {@code LIST} groups
 *       as arrays, {@code MAP} groups as objects, the logical types as the value rules carry them ({@code DATE},
 *       {@code TIME}, {@code TIMESTAMP} and {@code INT96} as text, {@code DECIMAL} as decimal text, unannotated
 *       {@code binary} as binary).</li>
 * </ul>
 */
public final class ParquetForm implements SchemaForm {

    private static final String FORM = "Parquet";

    @Override
    public String mediaType() {
        return SchemaCard.PARQUET;
    }

    @Override
    public String render(Map<String, Object> jsonSchema) {
        Model.Obj root = Model.root(jsonSchema, FORM);
        String name = Model.typeName(jsonSchema);
        StringBuilder out = new StringBuilder("message ").append(name).append(" {\n");
        for (Model.Prop p : root.props()) {
            field(p.name(), p.type(), p.required() && !p.nullable() ? "required" : "optional", "#/properties/" + p.name(), out);
        }
        out.append("}\n");
        try {
            return MessageTypeParser.parseMessageType(out.toString()).toString();
        } catch (RuntimeException e) {
            throw new IllegalArgumentException(FORM + ": # does not make a message type: " + e.getMessage(), e);
        }
    }

    private void field(String name, Model.Node node, String repetition, String path, StringBuilder out) {
        if (!Model.plainName(name)) {
            throw new IllegalArgumentException(FORM + ": " + path + " is not a name the Parquet schema text can carry");
        }
        switch (node) {
            case Model.Obj obj -> {
                out.append(repetition).append(" group ").append(name).append(" {\n");
                for (Model.Prop p : obj.props()) {
                    field(p.name(), p.type(), p.required() && !p.nullable() ? "required" : "optional",
                            path + "/properties/" + p.name(), out);
                }
                out.append("}\n");
            }
            case Model.Arr arr -> {
                out.append(repetition).append(" group ").append(name).append(" (LIST) {\n");
                out.append("repeated group list {\n");
                field("element", arr.items(), "required", path + "/items", out);
                out.append("}\n}\n");
            }
            default -> out.append(repetition).append(' ').append(primitive(node, path)).append(' ').append(name)
                    .append(annotation(node, path)).append(";\n");
        }
    }

    private static String primitive(Model.Node node, String path) {
        return switch (node) {
            case Model.Str s -> s.binary() ? "binary" : switch (s.format()) {
                case "date" -> "int32";
                case "date-time", "local-date-time", "time" -> "int64";
                case "uuid" -> "fixed_len_byte_array(16)";
                default -> "binary";
            };
            case Model.Int i -> "int64";
            case Model.Num n -> "double";
            case Model.Bool b -> "boolean";
            case Model.Choice c -> {
                if (!c.allText()) {
                    throw new IllegalArgumentException(FORM + ": " + path + " has the values " + c.values() + ", which are not all text");
                }
                yield "binary";
            }
            case Model.Any a -> throw new IllegalArgumentException(FORM + ": " + path + " may hold any value, which Parquet cannot say");
            default -> throw new IllegalStateException("a group is no primitive");
        };
    }

    private static String annotation(Model.Node node, String path) {
        return switch (node) {
            case Model.Str s -> s.binary() ? "" : switch (s.format()) {
                case "date" -> " (DATE)";
                case "date-time" -> " (TIMESTAMP(MICROS,true))";
                case "local-date-time" -> " (TIMESTAMP(MICROS,false))";
                case "time" -> " (TIME(MICROS,true))";
                case "uuid" -> " (UUID)";
                case "decimal" -> {
                    if (s.precision() == null) {
                        throw new IllegalArgumentException(FORM + ": " + path + " is a decimal with no x-precision, which a Parquet decimal needs");
                    }
                    yield " (DECIMAL(" + s.precision() + "," + (s.scale() == null ? 0 : s.scale()) + "))";
                }
                default -> " (STRING)";
            };
            case Model.Choice c -> " (ENUM)";
            default -> "";
        };
    }

    // ------------------------------------------------------------------ canonical form

    @Override
    public boolean canonical() {
        return true;
    }

    @Override
    public byte[] canonicalBytes(String document) {
        return parse(document).toString().getBytes(StandardCharsets.UTF_8);
    }

    private static MessageType parse(String document) {
        // S5 (srad/a2ui-remix.md §10.37): Parquet's parser recurses once per group, so a document nested past the reader's
        // bound is refused before it runs
        int depth = 0;
        for (int i = 0; i < document.length(); i++) {
            char c = document.charAt(i);
            if (c == '{' && ++depth > ai.badmonkey.agentspaces.connect.Edn.MAX_DEPTH) {
                throw new IllegalArgumentException("not a Parquet message type: groups nested deeper than "
                        + ai.badmonkey.agentspaces.connect.Edn.MAX_DEPTH + " levels");
            } else if (c == '}') {
                depth--;
            }
        }
        try {
            return MessageTypeParser.parseMessageType(document);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("not a Parquet message type: " + e.getMessage(), e);
        }
    }

    // ------------------------------------------------------------------ checks

    @Override
    public Optional<Map<String, Object>> jsonSchema(String document) {
        MessageType message = parse(document);
        Map<String, Object> out = group(message);
        Map<String, Object> titled = Model.schema();
        titled.put("title", message.getName());
        titled.putAll(out);
        return Optional.of(titled);
    }

    private static Map<String, Object> group(GroupType group) {
        Map<String, Object> properties = new LinkedHashMap<>();
        List<String> required = new ArrayList<>();
        for (Type field : group.getFields()) {
            Map<String, Object> type = type(field);
            if (field.isRepetition(Type.Repetition.REPEATED)) {
                Map<String, Object> array = Model.schema();
                array.put("type", "array");
                array.put("items", type);
                type = array;
            } else if (field.isRepetition(Type.Repetition.REQUIRED)) {
                required.add(field.getName());
            }
            properties.put(field.getName(), type);
        }
        return Model.object(properties, required);
    }

    /** A field's type, its repetition aside. */
    private static Map<String, Object> type(Type field) {
        LogicalTypeAnnotation logical = field.getLogicalTypeAnnotation();
        if (!field.isPrimitive()) {
            GroupType group = field.asGroupType();
            if (logical instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation && group.getFieldCount() == 1
                    && group.getType(0).isRepetition(Type.Repetition.REPEATED)) {
                Type repeated = group.getType(0);
                Type element = !repeated.isPrimitive() && repeated.asGroupType().getFieldCount() == 1
                        ? repeated.asGroupType().getType(0) : repeated;
                Map<String, Object> item = type(element);
                if (element != repeated && element.isRepetition(Type.Repetition.OPTIONAL) && item.get("type") instanceof String one) {
                    item.put("type", List.of(one, "null"));
                }
                Map<String, Object> array = Model.schema();
                array.put("type", "array");
                array.put("items", item);
                return array;
            }
            if (logical instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation
                    || logical instanceof LogicalTypeAnnotation.MapKeyValueTypeAnnotation) {
                return Model.scalar("object", null);
            }
            return group(group);
        }
        PrimitiveType primitive = field.asPrimitiveType();
        if (logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation d) {
            Map<String, Object> out = Model.scalar("string", "decimal");
            out.put("x-precision", d.getPrecision());
            out.put("x-scale", d.getScale());
            return out;
        }
        if (logical instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation) {
            return Model.scalar("string", "date");
        }
        if (logical instanceof LogicalTypeAnnotation.TimeLogicalTypeAnnotation) {
            return Model.scalar("string", "time");
        }
        if (logical instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation t) {
            return Model.scalar("string", t.isAdjustedToUTC() ? "date-time" : "local-date-time");
        }
        if (logical instanceof LogicalTypeAnnotation.UUIDLogicalTypeAnnotation) {
            return Model.scalar("string", "uuid");
        }
        if (logical instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation
                || logical instanceof LogicalTypeAnnotation.EnumLogicalTypeAnnotation
                || logical instanceof LogicalTypeAnnotation.JsonLogicalTypeAnnotation) {
            return Model.scalar("string", null);
        }
        return switch (primitive.getPrimitiveTypeName()) {
            case BOOLEAN -> Model.scalar("boolean", null);
            case INT32, INT64 -> Model.scalar("integer", null);
            case INT96 -> Model.scalar("string", "date-time");
            case FLOAT, DOUBLE -> Model.scalar("number", null);
            case BINARY, FIXED_LEN_BYTE_ARRAY -> {
                Map<String, Object> out = Model.schema();
                out.put("contentEncoding", "base64");
                yield out;
            }
        };
    }
}
