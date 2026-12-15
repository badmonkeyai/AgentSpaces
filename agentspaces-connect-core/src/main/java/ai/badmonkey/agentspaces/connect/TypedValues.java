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

import ai.badmonkey.agentspaces.common.codec.CborCodec;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * The value rules of typed results (SPEC §6.1a): the value model is
 * CBOR's, as {@link CborCodec} writes it, and the schema its data card names (its schema card) says how to read a text.
 *
 * <ul>
 *   <li>{@code format: date}, {@code date-time}, {@code time}: RFC 3339 text; a date has no time
 *       zone, a date-time is UTC or carries an offset;</li>
 *   <li>{@code format: decimal}: decimal text, never a float;</li>
 *   <li>{@code integer}, {@code number}, {@code boolean}: the CBOR number or boolean;</li>
 *   <li>an object or an array: nested maps and lists;</li>
 *   <li>a file ({@code contentMediaType} or {@code x-media}): {@code {root, name, mime, size}}, a
 *       content-swarm reference ({@link #file});</li>
 *   <li>GeoJSON content: a GeoJSON object ({@link #point}).</li>
 * </ul>
 *
 * <p>{@link #normalize} applies the rules to the Java values a provider hands over, so a provider
 * may pass a {@link BigDecimal}, a {@link LocalDate} or an {@link Instant} and the item carries the
 * text the rules name. A null field is left out.
 */
public final class TypedValues {

    private TypedValues() {
    }

    /**
     * A copy of a value map under the rules: keys as text, values normalized, null values left out.
     *
     * @param value the fields
     * @return an unmodifiable copy in the map's iteration order
     */
    public static Map<String, Object> normalize(Map<String, ?> value) {
        Objects.requireNonNull(value, "value");
        Map<String, Object> out = new LinkedHashMap<>();
        value.forEach((key, field) -> {
            Object normal = normalizeValue(field);
            if (key != null && normal != null) {
                out.put(String.valueOf(key), normal);
            }
        });
        return Collections.unmodifiableMap(out);
    }

    /**
     * One value under the rules.
     *
     * @param value a Java value
     * @return the value as the item carries it, or {@code null} for a null value
     */
    public static Object normalizeValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof String || value instanceof Boolean) {
            return value;
        }
        if (value instanceof Long || value instanceof BigInteger) {
            return value;
        }
        if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return ((Number) value).longValue();
        }
        if (value instanceof Double) {
            return value;
        }
        if (value instanceof Float f) {
            return Double.parseDouble(Float.toString(f)); // the float's decimal value, written as a 64-bit float
        }
        if (value instanceof BigDecimal d) {
            return decimal(d);
        }
        if (value instanceof Instant instant) {
            return instant.toString();
        }
        if (value instanceof OffsetDateTime odt) {
            return odt.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        }
        if (value instanceof ZonedDateTime zdt) {
            return zdt.toOffsetDateTime().format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        }
        if (value instanceof LocalDate date) {
            return date.toString();
        }
        if (value instanceof LocalTime time) {
            return time.toString();
        }
        if (value instanceof OffsetTime time) {
            return time.toString();
        }
        if (value instanceof LocalDateTime ldt) {
            return ldt.toString(); // no zone known: the provider says how to read it, or passes an Instant
        }
        if (value instanceof java.util.Date date) {
            return date.toInstant().toString();
        }
        if (value instanceof UUID || value instanceof Enum<?> || value instanceof Character) {
            return value instanceof Enum<?> e ? e.name() : value.toString();
        }
        if (value instanceof byte[] bytes) {
            return bytes.clone();
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> nested = new LinkedHashMap<>();
            map.forEach((key, field) -> {
                Object normal = normalizeValue(field);
                if (key != null && normal != null) {
                    nested.put(String.valueOf(key), normal);
                }
            });
            return Collections.unmodifiableMap(nested);
        }
        if (value instanceof Collection<?> list) {
            List<Object> out = new ArrayList<>(list.size());
            for (Object element : list) {
                Object normal = normalizeValue(element);
                if (normal != null) {
                    out.add(normal);
                }
            }
            return Collections.unmodifiableList(out);
        }
        if (value instanceof Object[] array) {
            return normalizeValue(List.of(array).stream().filter(Objects::nonNull).toList());
        }
        if (value instanceof Number n) {
            return n.doubleValue();
        }
        // A record or another bean: its fields as a map, through the codec's own reading of it.
        CborCodec codec = CborCodec.defaultCodec();
        Object plain = codec.fromDocument(codec.toBytes(value), Object.class);
        return plain instanceof Map<?, ?> || plain instanceof List<?> ? normalizeValue(plain) : String.valueOf(value);
    }

    /** A decimal as the rules carry it: its plain text, never a float. */
    public static String decimal(BigDecimal value) {
        return Objects.requireNonNull(value, "value").toPlainString();
    }

    /** A date-time as UTC RFC 3339 text. */
    public static String dateTime(Instant value) {
        return Objects.requireNonNull(value, "value").toString();
    }

    /** A date-time with no zone, read as UTC, as RFC 3339 text. */
    public static String dateTimeUtc(LocalDateTime value) {
        return Objects.requireNonNull(value, "value").toInstant(ZoneOffset.UTC).toString();
    }

    /**
     * A file as a content-swarm reference.
     *
     * @param root the content root of the file's bytes
     * @param name the file's name
     * @param mime its media type
     * @param size its size in bytes
     * @return {@code {root, name, mime, size}}
     */
    public static Map<String, Object> file(String root, String name, String mime, long size) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("root", Objects.requireNonNull(root, "root"));
        out.put("name", name == null ? "" : name);
        out.put("mime", mime == null ? "" : mime);
        out.put("size", size);
        return Collections.unmodifiableMap(out);
    }

    /** A GeoJSON point, longitude first as GeoJSON orders it. */
    public static Map<String, Object> point(double longitude, double latitude) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("type", "Point");
        out.put("coordinates", List.of(longitude, latitude));
        return Collections.unmodifiableMap(out);
    }

    /**
     * A value map as a text row, for an asker that reads only text: text as is, numbers and
     * booleans as their text, bytes as base64, nested maps and lists as JSON.
     *
     * @param value the fields
     * @return column name to text
     */
    public static Map<String, String> toRow(Map<String, ?> value) {
        Map<String, String> row = new LinkedHashMap<>();
        value.forEach((key, field) -> {
            if (key != null && field != null) {
                row.put(String.valueOf(key), text(field));
            }
        });
        return Collections.unmodifiableMap(row);
    }

    private static String text(Object value) {
        Object normal = normalizeValue(value);
        if (normal instanceof String s) {
            return s;
        }
        if (normal instanceof byte[] bytes) {
            return Base64.getEncoder().encodeToString(bytes);
        }
        if (normal instanceof Map<?, ?> || normal instanceof List<?>) {
            return CborCodec.defaultCodec().toJson(normal);
        }
        return String.valueOf(normal);
    }
}
