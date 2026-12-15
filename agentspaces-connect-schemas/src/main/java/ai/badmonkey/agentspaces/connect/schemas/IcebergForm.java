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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * An Iceberg schema ({@code application/vnd.apache.iceberg.schema+json}, srad/a2ui-remix.md §6.3.6 L2): the JSON
 * serialization of an Iceberg table schema (Iceberg table specification, appendix C), read and written as plain JSON with
 * no Iceberg library.
 *
 * <ul>
 *   <li><b>Rendering.</b> A {@code struct} with {@code schema-id} 0 whose fields carry ids numbered depth first from 1.
 *       {@code string}, {@code integer}, {@code number}, {@code boolean} become {@code string}, {@code long},
 *       {@code double}, {@code boolean}; the formats {@code date}, {@code date-time}, {@code local-date-time},
 *       {@code time}, {@code uuid} the types {@code date}, {@code timestamptz}, {@code timestamp}, {@code time},
 *       {@code uuid}; {@code decimal} with {@code x-precision} (and {@code x-scale}) {@code decimal(P,S)}; binary text
 *       {@code binary}; an array a {@code list}; an object a {@code struct}. A field is {@code required} when the JSON
 *       Schema requires it and it may not be null. Value constraints and a text enum's choices are not Iceberg's and are
 *       left out (an enum becomes {@code string}). A decimal without a precision or a free value is refused.</li>
 *   <li><b>Canonical form.</b> Canonical JSON (RFC 8785) of the document; the digest is its SHA-256.</li>
 *   <li><b>Checks.</b> The JSON Schema of the struct: required fields required, the types as the value rules carry
 *       them ({@code date}, {@code time}, {@code timestamptz} and {@code timestamp} as text, a decimal as decimal text,
 *       {@code binary} and {@code fixed} as binary), lists as arrays, maps as objects.</li>
 * </ul>
 */
public final class IcebergForm implements SchemaForm {

    private static final String FORM = "Iceberg";
    private static final Pattern DECIMAL = Pattern.compile("decimal\\(\\s*(\\d+)\\s*,\\s*(\\d+)\\s*\\)");
    private static final Pattern FIXED = Pattern.compile("fixed\\[\\s*(\\d+)\\s*]");

    @Override
    public String mediaType() {
        return SchemaCard.ICEBERG;
    }

    @Override
    public String render(Map<String, Object> jsonSchema) {
        Model.Obj root = Model.root(jsonSchema, FORM);
        AtomicInteger ids = new AtomicInteger();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("type", "struct");
        out.put("schema-id", 0);
        out.put("fields", fields(root, ids, "#"));
        return SchemaCards.canonicalJson(out);
    }

    private List<Object> fields(Model.Obj obj, AtomicInteger ids, String path) {
        List<Object> out = new ArrayList<>();
        for (Model.Prop p : obj.props()) {
            Map<String, Object> field = new LinkedHashMap<>();
            field.put("id", ids.incrementAndGet());
            field.put("name", p.name());
            field.put("required", p.required() && !p.nullable());
            field.put("type", type(p.type(), ids, path + "/properties/" + p.name()));
            out.add(field);
        }
        return out;
    }

    private Object type(Model.Node node, AtomicInteger ids, String path) {
        return switch (node) {
            case Model.Obj obj -> {
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("type", "struct");
                out.put("fields", fields(obj, ids, path));
                yield out;
            }
            case Model.Arr arr -> {
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("type", "list");
                out.put("element-id", ids.incrementAndGet());
                out.put("element", type(arr.items(), ids, path + "/items"));
                out.put("element-required", true);
                yield out;
            }
            case Model.Str s -> {
                if (s.binary()) {
                    yield "binary";
                }
                yield switch (s.format()) {
                    case "date" -> "date";
                    case "date-time" -> "timestamptz";
                    case "local-date-time" -> "timestamp";
                    case "time" -> "time";
                    case "uuid" -> "uuid";
                    case "decimal" -> {
                        if (s.precision() == null) {
                            throw new IllegalArgumentException(FORM + ": " + path + " is a decimal with no x-precision, which an Iceberg decimal needs");
                        }
                        yield "decimal(" + s.precision() + "," + (s.scale() == null ? 0 : s.scale()) + ")";
                    }
                    default -> "string";
                };
            }
            case Model.Int i -> "long";
            case Model.Num n -> "double";
            case Model.Bool b -> "boolean";
            case Model.Choice c -> {
                if (!c.allText()) {
                    throw new IllegalArgumentException(FORM + ": " + path + " has the values " + c.values() + ", which are not all text");
                }
                yield "string";
            }
            case Model.Any a -> throw new IllegalArgumentException(FORM + ": " + path + " may hold any value, which Iceberg cannot say");
        };
    }

    // ------------------------------------------------------------------ canonical form

    @Override
    public boolean canonical() {
        return true;
    }

    @Override
    public byte[] canonicalBytes(String document) {
        Map<String, Object> schema = SchemaCards.parse(document);
        if (!"struct".equals(schema.get("type")) || !(schema.get("fields") instanceof List<?>)) {
            throw new IllegalArgumentException("an Iceberg schema is a struct with fields");
        }
        return SchemaCards.canonicalJson(schema).getBytes(StandardCharsets.UTF_8);
    }

    // ------------------------------------------------------------------ checks

    @Override
    public Optional<Map<String, Object>> jsonSchema(String document) {
        Map<String, Object> schema = SchemaCards.parse(document);
        if (!"struct".equals(schema.get("type"))) {
            throw new IllegalArgumentException(FORM + ": # is not a struct");
        }
        return Optional.of(struct(schema, "#"));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> struct(Map<String, Object> struct, String path) {
        if (!(struct.get("fields") instanceof List<?> fields)) {
            throw new IllegalArgumentException(FORM + ": " + path + " is a struct with no fields");
        }
        Map<String, Object> properties = new LinkedHashMap<>();
        List<String> required = new ArrayList<>();
        for (Object f : fields) {
            if (!(f instanceof Map<?, ?> field) || !(field.get("name") instanceof String name)) {
                throw new IllegalArgumentException(FORM + ": " + path + " has a field with no name");
            }
            properties.put(name, toJson(field.get("type"), path + "/" + name));
            if (Boolean.TRUE.equals(field.get("required"))) {
                required.add(name);
            }
        }
        return Model.object(properties, required);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> toJson(Object type, String path) {
        if (type instanceof Map<?, ?> nested) {
            Map<String, Object> t = (Map<String, Object>) nested;
            return switch (String.valueOf(t.get("type"))) {
                case "struct" -> struct(t, path);
                case "list" -> {
                    Map<String, Object> out = Model.schema();
                    out.put("type", "array");
                    Map<String, Object> element = toJson(t.get("element"), path + "/element");
                    if (Boolean.FALSE.equals(t.get("element-required")) && element.get("type") instanceof String one) {
                        element.put("type", List.of(one, "null"));
                    }
                    out.put("items", element);
                    yield out;
                }
                case "map" -> Model.scalar("object", null);
                default -> throw new IllegalArgumentException(FORM + ": " + path + " has the type " + t.get("type") + ", which Iceberg does not have");
            };
        }
        String name = String.valueOf(type).strip();
        Matcher decimal = DECIMAL.matcher(name);
        if (decimal.matches()) {
            Map<String, Object> out = Model.scalar("string", "decimal");
            out.put("x-precision", Integer.parseInt(decimal.group(1)));
            out.put("x-scale", Integer.parseInt(decimal.group(2)));
            return out;
        }
        if (FIXED.matcher(name).matches() || name.equals("binary")) {
            Map<String, Object> out = Model.schema();
            out.put("contentEncoding", "base64");
            return out;
        }
        return switch (name) {
            case "boolean" -> Model.scalar("boolean", null);
            case "int", "long" -> Model.scalar("integer", null);
            case "float", "double" -> Model.scalar("number", null);
            case "date" -> Model.scalar("string", "date");
            case "time" -> Model.scalar("string", "time");
            case "timestamp", "timestamp_ns" -> Model.scalar("string", "local-date-time");
            case "timestamptz", "timestamptz_ns" -> Model.scalar("string", "date-time");
            case "string" -> Model.scalar("string", null);
            case "uuid" -> Model.scalar("string", "uuid");
            case "variant", "unknown" -> Model.schema();
            default -> throw new IllegalArgumentException(FORM + ": " + path + " has the type " + name + ", which Iceberg does not have");
        };
    }
}
