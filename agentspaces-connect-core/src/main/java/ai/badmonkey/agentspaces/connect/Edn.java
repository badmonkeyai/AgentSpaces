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

import ai.badmonkey.agentspaces.connect.SchemaRenderings.Keyword;
import ai.badmonkey.agentspaces.connect.SchemaRenderings.Symbol;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * EDN read and written in its canonical form (SPEC §6.1a, srad/a2ui-remix.md §6.3.6 L2, D24): the bytes a Malli schema
 * card's digest is taken over.
 *
 * <p>{@link #read} reads one EDN value (the {@code edn-format} specification) into plain Java values: {@code nil} as
 * {@code null}, booleans, integers as {@link Long} (or {@link BigInteger} when they do not fit, or with the {@code N}
 * suffix), floating-point numbers as {@link Double}, exact decimals ({@code M}) as {@link BigDecimal}, strings,
 * characters as {@link Character}, keywords as {@link Keyword}, symbols as {@link Symbol}, vectors as {@link List}, lists
 * as {@link EdnList}, maps as {@link Map} (in reading order), sets as {@link Set} (in reading order) and tagged elements as
 * {@link Tagged}. Comments, commas and {@code #_} discards are dropped. Ratios, {@code ##Inf}/{@code ##NaN}, metadata,
 * reader conditionals, {@code ::} keywords and every other Clojure-only form are refused, as is a duplicate map key or
 * set element.
 *
 * <p>{@link #canonical} writes the canonical text:
 * <ul>
 *   <li>no whitespace but one space between the elements of a list, vector, set or map ({@code {k v k v}}, never a comma),
 *       and one space between a tag and its value;</li>
 *   <li>a map's entries ordered by the canonical texts of their keys, and a set's elements by their canonical texts, both
 *       compared as UTF-8 bytes (that is, code point by code point); two keys or elements with one canonical text are
 *       refused;</li>
 *   <li>an integer in decimal with no {@code +}, no leading zeros and no {@code N}; a floating-point number as ECMAScript
 *       prints it (RFC 8785 §3.2.2.3), with {@code .0} appended when that text has neither {@code .} nor {@code e}; an exact
 *       decimal as its plain digits with trailing fraction zeros removed, then {@code M};</li>
 *   <li>a string in double quotes with {@code \"}, {@code \\}, {@code \n}, {@code \r}, {@code \t}, and {@code \}{@code uXXXX}
 *       (four lower-case hex digits) for every other character below U+0020 and for U+007F escaped, and every other
 *       character as itself;</li>
 *   <li>a character as {@code \newline}, {@code \return}, {@code \space}, {@code \tab}, {@code \formfeed} or
 *       {@code \backspace}, {@code \}{@code uXXXX} for another control character, else {@code \} and the character;</li>
 *   <li>{@code nil}, {@code true}, {@code false}, keywords ({@code :name}, {@code :ns/name}) and symbols as read.</li>
 * </ul>
 * The canonical text of a document is the canonical text of its one value, in UTF-8, with no newline after it.
 *
 * <p><b>Bounds</b> (srad/a2ui-remix.md §10.37, the adversarial review's S5): {@link #read} refuses a document longer than
 * {@link #MAX_BYTES} bytes of UTF-8, or nested deeper than {@link #MAX_DEPTH} levels, where each list, vector, map, set,
 * tagged element and {@code #_} discard is one level; {@link #canonical} refuses a value nested deeper. Both refuse with
 * {@link IllegalArgumentException}, so no document a peer serves can exhaust a reader's stack. The ports read the same bounds.
 */
public final class Edn {

    /** The deepest nesting a document or value may hold: each list, vector, map, set, tagged element and discard is a level. */
    public static final int MAX_DEPTH = 64;
    /** The longest document {@link #read} reads, in bytes of UTF-8: 1 MiB. */
    public static final int MAX_BYTES = 1 << 20;

    private static final Pattern INTEGER = Pattern.compile("[+-]?(0|[1-9][0-9]*)N?");
    private static final Pattern FLOAT = Pattern.compile("[+-]?(0|[1-9][0-9]*)(\\.[0-9]*)?([eE][+-]?[0-9]+)?M?");
    private static final Comparator<String> UTF8 = (a, b) -> Arrays.compareUnsigned(
            a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));

    private Edn() {
    }

    /** An EDN list, written {@code (a b c)}; a vector is a plain {@link List}. */
    public record EdnList(List<Object> elements) {
        public EdnList {
            elements = Collections.unmodifiableList(new ArrayList<>(elements));
        }
    }

    /** A tagged element, written {@code #tag value}, such as {@code #inst "2026-12-14T00:00:00Z"}. */
    public record Tagged(String tag, Object value) {
        public Tagged {
            Objects.requireNonNull(tag, "tag");
        }
    }

    // ------------------------------------------------------------------ writing

    /**
     * The canonical EDN text of a value.
     *
     * @param value a value of the kinds {@link #read} answers; a {@link Map}'s text keys stay strings
     * @return the canonical text
     * @throws IllegalArgumentException for a value EDN cannot carry (NaN, infinity, a duplicate key) or an unknown kind
     */
    public static String canonical(Object value) {
        within(value, "EDN");
        StringBuilder out = new StringBuilder();
        write(value, out);
        return out.toString();
    }

    /**
     * The canonical bytes of an EDN document: its one value's canonical text in UTF-8.
     *
     * @param document the EDN text
     * @return the canonical bytes
     * @throws IllegalArgumentException when the text is not one EDN value
     */
    public static byte[] canonicalBytes(String document) {
        return canonical(read(document)).getBytes(StandardCharsets.UTF_8);
    }

    private static void write(Object value, StringBuilder out) {
        if (value == null) {
            out.append("nil");
        } else if (value instanceof Boolean b) {
            out.append(b ? "true" : "false");
        } else if (value instanceof Keyword k) {
            if (!Keyword.valid(k.name()) && !symbolText(k.name())) {
                throw new IllegalArgumentException("EDN: :" + k.name() + " is not a keyword");
            }
            out.append(':').append(k.name());
        } else if (value instanceof Symbol s) {
            if (!symbolText(s.name())) {
                throw new IllegalArgumentException("EDN: " + s.name() + " is not a symbol");
            }
            out.append(s.name());
        } else if (value instanceof String s) {
            string(s, out);
        } else if (value instanceof Character c) {
            character(c, out);
        } else if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte
                || value instanceof BigInteger) {
            out.append(value);
        } else if (value instanceof BigDecimal d) {
            BigDecimal stripped = d.signum() == 0 ? BigDecimal.ZERO : d.stripTrailingZeros();
            out.append(stripped.toPlainString()).append('M');
        } else if (value instanceof Double || value instanceof Float) {
            double d = ((Number) value).doubleValue();
            if (Double.isNaN(d) || Double.isInfinite(d)) {
                throw new IllegalArgumentException("EDN: the canonical form holds no NaN or infinity");
            }
            String text = SchemaCards.number(d);
            out.append(text);
            if (text.indexOf('.') < 0 && text.indexOf('e') < 0) {
                out.append(".0");
            }
        } else if (value instanceof Map<?, ?> map) {
            TreeMap<String, String> sorted = new TreeMap<>(UTF8);
            for (Map.Entry<?, ?> e : map.entrySet()) {
                String key = canonical(e.getKey());
                if (sorted.put(key, canonical(e.getValue())) != null) {
                    throw new IllegalArgumentException("EDN: the map holds the key " + key + " twice");
                }
            }
            out.append('{');
            boolean first = true;
            for (Map.Entry<String, String> e : sorted.entrySet()) {
                if (!first) {
                    out.append(' ');
                }
                first = false;
                out.append(e.getKey()).append(' ').append(e.getValue());
            }
            out.append('}');
        } else if (value instanceof Set<?> set) {
            List<String> elements = new ArrayList<>();
            for (Object element : set) {
                elements.add(canonical(element));
            }
            elements.sort(UTF8);
            for (int i = 1; i < elements.size(); i++) {
                if (elements.get(i).equals(elements.get(i - 1))) {
                    throw new IllegalArgumentException("EDN: the set holds " + elements.get(i) + " twice");
                }
            }
            out.append("#{").append(String.join(" ", elements)).append('}');
        } else if (value instanceof EdnList list) {
            sequence(list.elements(), '(', ')', out);
        } else if (value instanceof Tagged t) {
            if (!symbolText(t.tag()) || !Character.isLetter(t.tag().charAt(0))) {
                throw new IllegalArgumentException("EDN: #" + t.tag() + " is not a tag");
            }
            out.append('#').append(t.tag()).append(' ');
            write(t.value(), out);
        } else if (value instanceof Collection<?> list) {
            sequence(list, '[', ']', out);
        } else {
            throw new IllegalArgumentException("EDN: no form for " + value.getClass().getName());
        }
    }

    private static void sequence(Collection<?> elements, char open, char close, StringBuilder out) {
        out.append(open);
        boolean first = true;
        for (Object element : elements) {
            if (!first) {
                out.append(' ');
            }
            first = false;
            write(element, out);
        }
        out.append(close);
    }

    private static void string(String s, StringBuilder out) {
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
                    if (c < 0x20 || c == 0x7f) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }

    private static void character(char c, StringBuilder out) {
        switch (c) {
            case '\n' -> out.append("\\newline");
            case '\r' -> out.append("\\return");
            case ' ' -> out.append("\\space");
            case '\t' -> out.append("\\tab");
            case '\f' -> out.append("\\formfeed");
            case '\b' -> out.append("\\backspace");
            default -> {
                if (c < 0x20 || c == 0x7f || Character.isWhitespace(c) || Character.isSurrogate(c)) {
                    out.append(String.format("\\u%04x", (int) c));
                } else {
                    out.append('\\').append(c);
                }
            }
        }
    }

    /** Whether a text reads back as one symbol: EDN's symbol characters, not starting as a number would. */
    private static boolean symbolText(String name) {
        if (name == null || name.isEmpty()) {
            return false;
        }
        if (name.equals("/")) {
            return true;
        }
        if (name.equals("nil") || name.equals("true") || name.equals("false")) {
            return false;
        }
        int slash = name.indexOf('/');
        if (slash >= 0) {
            return slash > 0 && slash < name.length() - 1 && name.indexOf('/', slash + 1) < 0
                    && symbolPart(name.substring(0, slash)) && symbolPart(name.substring(slash + 1));
        }
        return symbolPart(name);
    }

    private static boolean symbolPart(String part) {
        char first = part.charAt(0);
        if (Character.isDigit(first) || first == ':' || first == '#') {
            return false;
        }
        if ((first == '-' || first == '+' || first == '.') && part.length() > 1 && Character.isDigit(part.charAt(1))) {
            return false;
        }
        for (int i = 0; i < part.length(); i++) {
            if (!symbolChar(part.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean symbolChar(char c) {
        return Character.isLetterOrDigit(c) || ".*+!-_?$%&=<>#:'".indexOf(c) >= 0;
    }

    // ------------------------------------------------------------------ reading

    /**
     * Reads one EDN value.
     *
     * @param text the EDN text, holding exactly one value (comments, whitespace and discards around it allowed)
     * @return the value
     * @throws IllegalArgumentException naming the offset of the first thing that is not EDN, or a second value, or for a
     *                                  document past {@link #MAX_BYTES} or {@link #MAX_DEPTH}
     */
    public static Object read(String text) {
        Objects.requireNonNull(text, "text");
        if (utf8Length(text) > MAX_BYTES) {
            throw new IllegalArgumentException("EDN: the document is longer than " + MAX_BYTES + " bytes");
        }
        Reader r = new Reader(text);
        r.skip();
        if (r.done()) {
            throw new IllegalArgumentException("EDN: the document holds no value");
        }
        Object value = r.value();
        r.skip();
        if (!r.done()) {
            throw new IllegalArgumentException("EDN: more than one value (at offset " + r.pos + ")");
        }
        return value;
    }

    /** The UTF-8 length of a text, counted no further than one past {@link #MAX_BYTES}. */
    private static long utf8Length(String text) {
        if (text.length() > MAX_BYTES) {
            return text.length();
        }
        long n = 0;
        for (int i = 0; i < text.length() && n <= MAX_BYTES; i++) {
            char c = text.charAt(i);
            if (c < 0x80) {
                n += 1;
            } else if (c < 0x800) {
                n += 2;
            } else if (Character.isHighSurrogate(c) && i + 1 < text.length() && Character.isLowSurrogate(text.charAt(i + 1))) {
                n += 4;
                i++;
            } else {
                n += 3;
            }
        }
        return n;
    }

    /**
     * Refuses a value nested deeper than {@link #MAX_DEPTH}, walked without recursion: maps, collections, lists and tagged
     * elements are levels. The schema forms check what they walk with it (SchemaRenderings).
     *
     * @param value the value
     * @param what  the form named in the refusal
     * @throws IllegalArgumentException when the value is nested deeper than {@link #MAX_DEPTH}
     */
    static void within(Object value, String what) {
        java.util.ArrayDeque<Object> values = new java.util.ArrayDeque<>();
        java.util.ArrayDeque<Integer> depths = new java.util.ArrayDeque<>();
        values.push(value == null ? Boolean.FALSE : value);
        depths.push(0);
        while (!values.isEmpty()) {
            Object v = values.pop();
            int d = depths.pop();
            Collection<?> children;
            if (v instanceof Map<?, ?> m) {
                List<Object> both = new ArrayList<>(m.size() * 2);
                m.forEach((k, x) -> {
                    both.add(k);
                    both.add(x);
                });
                children = both;
            } else if (v instanceof Collection<?> c) {
                children = c;
            } else if (v instanceof EdnList l) {
                children = l.elements();
            } else if (v instanceof Tagged t) {
                children = Collections.singletonList(t.value());
            } else {
                continue;
            }
            if (d + 1 > MAX_DEPTH) {
                throw new IllegalArgumentException(what + ": nested deeper than " + MAX_DEPTH + " levels");
            }
            for (Object child : children) {
                if (child != null) {
                    values.push(child);
                    depths.push(d + 1);
                }
            }
        }
    }

    private static final class Reader {
        private final String s;
        private int pos;
        /** The levels open at {@link #pos}: collections, tagged elements and discards. */
        private int depth;

        Reader(String s) {
            this.s = s;
        }

        boolean done() {
            return pos >= s.length();
        }

        IllegalArgumentException error(String what) {
            return new IllegalArgumentException("EDN: " + what + " at offset " + pos);
        }

        /** Opens one level, refusing one past {@link #MAX_DEPTH}. */
        void enter() {
            if (++depth > MAX_DEPTH) {
                throw error("nesting deeper than " + MAX_DEPTH + " levels");
            }
        }

        /** Skips whitespace, commas, comments and {@code #_} discards. */
        void skip() {
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if (Character.isWhitespace(c) || c == ',') {
                    pos++;
                } else if (c == ';') {
                    while (pos < s.length() && s.charAt(pos) != '\n') {
                        pos++;
                    }
                } else if (c == '#' && pos + 1 < s.length() && s.charAt(pos + 1) == '_') {
                    enter();   // a discard nests: #_#_#_... recurses as deep as a vector would
                    try {
                        pos += 2;
                        skip();
                        if (done()) {
                            throw error("a discard with nothing after it");
                        }
                        value();
                    } finally {
                        depth--;
                    }
                } else {
                    return;
                }
            }
        }

        Object value() {
            char c = s.charAt(pos);
            boolean nests = c == '[' || c == '(' || c == '{' || c == '#';
            if (!nests) {
                return form(c);
            }
            enter();
            try {
                return form(c);
            } finally {
                depth--;
            }
        }

        private Object form(char c) {
            switch (c) {
                case '"':
                    return string();
                case '[':
                    pos++;
                    return Collections.unmodifiableList(elements(']'));
                case '(':
                    pos++;
                    return new EdnList(elements(')'));
                case '{':
                    pos++;
                    return map();
                case '\\':
                    return character();
                case ':':
                    return keyword();
                case '#':
                    return dispatch();
                case ')', ']', '}':
                    throw error("an unmatched " + c);
                case '^', '@', '`', '~', '\'':
                    throw error("the Clojure reader form " + c + ", which EDN does not have");
                default:
                    return token();
            }
        }

        private List<Object> elements(char close) {
            List<Object> out = new ArrayList<>();
            while (true) {
                skip();
                if (done()) {
                    throw error("a collection that never closes with " + close);
                }
                if (s.charAt(pos) == close) {
                    pos++;
                    return out;
                }
                out.add(value());
            }
        }

        private Map<Object, Object> map() {
            int at = pos;
            List<Object> all = elements('}');
            if (all.size() % 2 != 0) {
                pos = at;
                throw error("a map with an odd number of forms");
            }
            Map<Object, Object> out = new LinkedHashMap<>();
            Set<String> keys = new java.util.HashSet<>();
            for (int i = 0; i < all.size(); i += 2) {
                if (!keys.add(canonical(all.get(i)))) {
                    pos = at;
                    throw error("a map that holds the key " + canonical(all.get(i)) + " twice");
                }
                out.put(all.get(i), all.get(i + 1));
            }
            return Collections.unmodifiableMap(out);
        }

        private Object dispatch() {
            if (pos + 1 >= s.length()) {
                throw error("a lone #");
            }
            char next = s.charAt(pos + 1);
            if (next == '{') {
                int at = pos;
                pos += 2;
                List<Object> all = elements('}');
                Set<Object> out = new LinkedHashSet<>();
                Set<String> seen = new java.util.HashSet<>();
                for (Object element : all) {
                    if (!seen.add(canonical(element))) {
                        pos = at;
                        throw error("a set that holds " + canonical(element) + " twice");
                    }
                    out.add(element);
                }
                return Collections.unmodifiableSet(out);
            }
            if (Character.isLetter(next)) {
                pos++;
                Object tag = token();
                if (!(tag instanceof Symbol sym)) {
                    throw error("a tag that is not a symbol");
                }
                skip();
                if (done()) {
                    throw error("a tag with no value");
                }
                return new Tagged(sym.name(), value());
            }
            throw error("the dispatch #" + next + ", which EDN does not have");
        }

        private String string() {
            pos++;
            StringBuilder out = new StringBuilder();
            while (pos < s.length()) {
                char c = s.charAt(pos++);
                if (c == '"') {
                    return out.toString();
                }
                if (c != '\\') {
                    out.append(c);
                    continue;
                }
                if (pos >= s.length()) {
                    break;
                }
                char e = s.charAt(pos++);
                switch (e) {
                    case '"' -> out.append('"');
                    case '\\' -> out.append('\\');
                    case 'n' -> out.append('\n');
                    case 'r' -> out.append('\r');
                    case 't' -> out.append('\t');
                    case 'b' -> out.append('\b');
                    case 'f' -> out.append('\f');
                    case 'u' -> {
                        if (pos + 4 > s.length()) {
                            throw error("a short \\u escape");
                        }
                        try {
                            out.append((char) Integer.parseInt(s.substring(pos, pos + 4), 16));
                        } catch (NumberFormatException bad) {
                            throw error("a malformed \\u escape");
                        }
                        pos += 4;
                    }
                    default -> throw error("the string escape \\" + e);
                }
            }
            throw error("a string that never closes");
        }

        private Character character() {
            pos++;
            if (done()) {
                throw error("a lone \\");
            }
            int start = pos;
            pos++;
            while (pos < s.length() && !delimiter(s.charAt(pos))) {
                pos++;
            }
            String name = s.substring(start, pos);
            if (name.length() == 1) {
                return name.charAt(0);
            }
            return switch (name) {
                case "newline" -> '\n';
                case "return" -> '\r';
                case "space" -> ' ';
                case "tab" -> '\t';
                case "formfeed" -> '\f';
                case "backspace" -> '\b';
                default -> {
                    if (name.length() == 5 && name.charAt(0) == 'u') {
                        try {
                            yield (char) Integer.parseInt(name.substring(1), 16);
                        } catch (NumberFormatException bad) {
                            throw error("the character \\" + name);
                        }
                    }
                    throw error("the character \\" + name);
                }
            };
        }

        private Keyword keyword() {
            pos++;
            if (!done() && s.charAt(pos) == ':') {
                throw error("an auto-resolved keyword (::), which EDN does not have");
            }
            int start = pos;
            while (pos < s.length() && !delimiter(s.charAt(pos))) {
                pos++;
            }
            String name = s.substring(start, pos);
            if (name.isEmpty() || name.equals("/") || !symbolText(name)) {
                pos = start;
                throw error("the keyword :" + name);
            }
            return new Keyword(name);
        }

        private Object token() {
            int start = pos;
            while (pos < s.length() && !delimiter(s.charAt(pos))) {
                pos++;
            }
            String t = s.substring(start, pos);
            if (t.isEmpty()) {
                throw error("an unexpected " + s.charAt(pos));
            }
            switch (t) {
                case "nil":
                    return null;
                case "true":
                    return Boolean.TRUE;
                case "false":
                    return Boolean.FALSE;
                default:
                    break;
            }
            char first = t.charAt(0);
            if (Character.isDigit(first) || ((first == '-' || first == '+') && t.length() > 1 && Character.isDigit(t.charAt(1)))) {
                return number(t, start);
            }
            if (!symbolText(t)) {
                pos = start;
                throw error("the symbol " + t);
            }
            return new Symbol(t);
        }

        private Object number(String t, int start) {
            if (INTEGER.matcher(t).matches()) {
                boolean big = t.endsWith("N");
                BigInteger value = new BigInteger(big ? t.substring(0, t.length() - 1) : t);
                return big || value.bitLength() >= 64 ? value : (Object) value.longValueExact();
            }
            if (FLOAT.matcher(t).matches()) {
                if (t.endsWith("M")) {
                    return new BigDecimal(t.substring(0, t.length() - 1));
                }
                double d = Double.parseDouble(t);
                if (Double.isInfinite(d)) {
                    pos = start;
                    throw error("the number " + t + ", beyond a double");
                }
                return d;
            }
            pos = start;
            throw error("the number " + t + " (ratios, radixes and octal are Clojure's, not EDN's)");
        }

        private static boolean delimiter(char c) {
            return Character.isWhitespace(c) || c == ',' || "()[]{}\";".indexOf(c) >= 0;
        }
    }
}
