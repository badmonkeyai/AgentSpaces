/*
 * Copyright 2026 Bad Monkey, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ai.badmonkey.agentspaces.constraints;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Collection;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;

/**
 * The binding between a person's approval and one entry (srad/springai-callback-updates.md SCU-A-01, A-03): the action
 * {@code entry:<SimpleType>} and the entry's fields as canonical JSON without its {@value #FIELD} field, hashed the way a
 * desk's decision hashes a call ({@code SHA-256(<action>#<arguments>)}, lower-case hex). The asker builds its desk ask
 * from a draft of the entry and the gate checks the written entry, both through this class, so the two agree.
 *
 * <p>The canonical JSON: an object's keys sorted, no white space; strings, enums, instants and other scalars as JSON
 * strings of their text; integers in plain decimal; other numbers as the shortest plain decimal (so {@code 180},
 * {@code 180.0} and {@code 180.00} bind alike, as the filter grammar compares them); booleans and null as themselves;
 * records and maps as objects, collections and arrays as lists. An entry bound this way should hold plain fields: a
 * value whose text differs between its record form and its decoded form (an instant decoded as a number) would not
 * bind across that difference.
 */
public final class ApprovalBinding {

    /** The field that names the approval an entry carries; it is not part of what is approved. */
    public static final String FIELD = "approval";
    /** The tag that names the approval when the entry has no such field. */
    public static final String TAG = "aspace.approval";
    /** The action prefix of an entry binding, so it never collides with a connector call's {@code <asset>#<operation>}. */
    public static final String ACTION_PREFIX = "entry:";

    private ApprovalBinding() {
    }

    /** The action an approval of an entry of this type names. */
    public static String action(String type) {
        return ACTION_PREFIX + Event.simpleName(type);
    }

    /** The entry's fields as canonical JSON, without {@value #FIELD}. */
    public static String arguments(Map<String, Object> fields) {
        TreeMap<String, Object> sorted = new TreeMap<>(fields == null ? Map.of() : fields);
        sorted.remove(FIELD);
        StringBuilder out = new StringBuilder();
        write(out, sorted);
        return out.toString();
    }

    /** The hash a desk's decision must carry to approve this entry. */
    public static String hash(String type, Map<String, Object> fields) {
        return digest(action(type), arguments(fields));
    }

    /** The hash for an entry or a draft of it, as the gate sees it under {@code wireType} (null for its class name). */
    public static String hashOf(Object entry, String wireType) {
        Event e = Event.of(entry, wireType == null ? entry.getClass().getName() : wireType, Map.of(), Instant.EPOCH, Event.Kind.WRITTEN);
        return hash(e.type(), e.fields());
    }

    /** The arguments for an entry or a draft of it, as {@link #hashOf} reads them. */
    public static String argumentsOf(Object entry, String wireType) {
        Event e = Event.of(entry, wireType == null ? entry.getClass().getName() : wireType, Map.of(), Instant.EPOCH, Event.Kind.WRITTEN);
        return arguments(e.fields());
    }

    /** The type an entry binds under, as the gate names it. */
    public static String typeOf(Object entry, String wireType) {
        Event e = Event.of(entry, wireType == null ? entry.getClass().getName() : wireType, Map.of(), Instant.EPOCH, Event.Kind.WRITTEN);
        return e.type();
    }

    /** The approval an entry carries, by its {@value #FIELD} field or its {@value #TAG} tag; empty when none. */
    public static String approvalOf(Event e) {
        Object f = e.fields().get(FIELD);
        if (f != null && !String.valueOf(f).isBlank()) {
            return String.valueOf(f).strip();
        }
        String t = e.tags() == null ? null : e.tags().get(TAG);
        return t == null ? "" : t.strip();
    }

    /** {@code SHA-256(<action>#<arguments>)} in lower-case hex: the same formula as a desk's {@code argsHash}. */
    public static String digest(String action, String arguments) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest((action + "#" + arguments).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(d);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void write(StringBuilder out, Object v) {
        if (v == null) {
            out.append("null");
        } else if (v instanceof Boolean b) {
            out.append(b);
        } else if (v instanceof Byte || v instanceof Short || v instanceof Integer || v instanceof Long || v instanceof BigInteger) {
            out.append(v);
        } else if (v instanceof Number n) {
            BigDecimal d;
            try {
                d = v instanceof BigDecimal bd ? bd : new BigDecimal(n.toString());
            } catch (NumberFormatException e) {
                quote(out, n.toString()); // NaN, Infinity
                return;
            }
            out.append(d.signum() == 0 ? "0" : d.stripTrailingZeros().toPlainString());
        } else if (v instanceof Map<?, ?> m) {
            TreeMap<String, Object> sorted = new TreeMap<>();
            m.forEach((k, x) -> sorted.put(String.valueOf(k), x));
            out.append('{');
            boolean first = true;
            for (Map.Entry<String, Object> e : sorted.entrySet()) {
                if (!first) {
                    out.append(',');
                }
                first = false;
                quote(out, e.getKey());
                out.append(':');
                write(out, e.getValue());
            }
            out.append('}');
        } else if (v.getClass().isRecord()) {
            write(out, Event.fieldsOf(v));
        } else if (v instanceof Collection<?> c) {
            writeList(out, c.toArray());
        } else if (v instanceof Object[] a) {
            writeList(out, a);
        } else {
            quote(out, v.toString());
        }
    }

    private static void writeList(StringBuilder out, Object[] items) {
        out.append('[');
        for (int i = 0; i < items.length; i++) {
            if (i > 0) {
                out.append(',');
            }
            write(out, items[i]);
        }
        out.append(']');
    }

    private static void quote(StringBuilder out, String s) {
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
