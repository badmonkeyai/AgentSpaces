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

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * A reader of RDF 1.1 Turtle (W3C Recommendation, 2014) into triples, for the RDF/OWL with SHACL form. It reads the whole
 * grammar: {@code @prefix}, {@code @base} and their SPARQL forms, IRIs (relative ones against the base), prefixed names
 * with their escapes, {@code a}, predicate and object lists, blank nodes ({@code _:label}, {@code []} and property lists),
 * collections, string literals in the four quotings with their escapes, language tags, datatypes, and numbers and
 * booleans as their XSD types. Blank nodes are labelled {@code _:b0}, {@code _:b1}, ... in reading order; the canonical
 * form relabels them (RDFC-1.0), so the labels a document uses never reach its digest.
 */
final class Turtle {

    static final String RDF = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";
    static final String XSD = "http://www.w3.org/2001/XMLSchema#";

    /**
     * One term: an IRI, a blank node ({@code _:label}), or a literal with its datatype IRI and, for
     * {@code rdf:langString}, its language tag.
     */
    record Term(String value, boolean blank, boolean literal, String datatype, String language) {
        static Term iri(String iri) {
            return new Term(iri, false, false, null, null);
        }

        static Term blankNode(String label) {
            return new Term(label, true, false, null, null);
        }

        static Term literal(String lexical, String datatype, String language) {
            return new Term(lexical, false, true, datatype, language);
        }
    }

    /** One triple of the default graph. */
    record Triple(Term subject, Term predicate, Term object) {
    }

    private final String s;
    private int pos;
    private String base;
    private final Map<String, String> prefixes = new HashMap<>();
    private final Map<String, String> labels = new HashMap<>();
    private final List<Triple> out = new ArrayList<>();
    private int blanks;

    private Turtle(String text, String base) {
        this.s = text;
        this.base = base;
    }

    /**
     * Reads a Turtle document.
     *
     * @param text the document
     * @param base the base IRI for relative IRIs, or null when the document must name its own
     * @return its triples, in reading order
     * @throws IllegalArgumentException naming the offset of the first thing that is not Turtle
     */
    static List<Triple> read(String text, String base) {
        Turtle t = new Turtle(text, base);
        t.document();
        return t.out;
    }

    private IllegalArgumentException error(String what) {
        int line = 1;
        for (int i = 0; i < Math.min(pos, s.length()); i++) {
            if (s.charAt(i) == '\n') {
                line++;
            }
        }
        return new IllegalArgumentException("Turtle: " + what + " at line " + line + " (offset " + pos + ")");
    }

    private void document() {
        while (true) {
            ws();
            if (pos >= s.length()) {
                return;
            }
            if (directive()) {
                continue;
            }
            triples();
            ws();
            expect('.');
        }
    }

    private boolean directive() {
        if (s.startsWith("@prefix", pos)) {
            pos += 7;
            prefix();
            ws();
            expect('.');
            return true;
        }
        if (s.startsWith("@base", pos)) {
            pos += 5;
            ws();
            base = resolve(iriRef());
            ws();
            expect('.');
            return true;
        }
        if (keyword("PREFIX")) {
            prefix();
            return true;
        }
        if (keyword("BASE")) {
            ws();
            base = resolve(iriRef());
            return true;
        }
        return false;
    }

    /** A SPARQL-style keyword, any case, followed by whitespace. */
    private boolean keyword(String word) {
        int end = pos + word.length();
        if (end < s.length() && s.substring(pos, end).toUpperCase(Locale.ROOT).equals(word)
                && Character.isWhitespace(s.charAt(end))) {
            pos = end;
            return true;
        }
        return false;
    }

    private void prefix() {
        ws();
        int start = pos;
        while (pos < s.length() && s.charAt(pos) != ':') {
            pos++;
        }
        if (pos >= s.length()) {
            throw error("a prefix with no colon");
        }
        String name = s.substring(start, pos);
        if (!name.isEmpty() && !pnPrefix(name)) {
            throw error("the prefix name " + name);
        }
        pos++;
        ws();
        prefixes.put(name, resolve(iriRef()));
    }

    private void triples() {
        Term subject;
        char c = peek();
        if (c == '[') {
            subject = blankPropertyList();
            ws();
            if (peek() == '.') {
                return;   // [ ... ] . alone
            }
        } else if (c == '(') {
            subject = collection();
        } else {
            subject = c == '_' ? blankLabel() : iri();
        }
        predicateObjectList(subject);
    }

    private void predicateObjectList(Term subject) {
        while (true) {
            ws();
            Term predicate = verb();
            objectList(subject, predicate);
            ws();
            if (peek() != ';') {
                return;
            }
            while (peek() == ';') {
                pos++;
                ws();
            }
            char next = peek();
            if (next == '.' || next == ']' || next == '\0') {
                return;
            }
        }
    }

    private Term verb() {
        if (peek() == 'a' && pos + 1 < s.length() && (Character.isWhitespace(s.charAt(pos + 1)) || "<[(\"'_".indexOf(s.charAt(pos + 1)) >= 0)) {
            pos++;
            return Term.iri(RDF + "type");
        }
        return iri();
    }

    private void objectList(Term subject, Term predicate) {
        while (true) {
            ws();
            Term object = object();
            out.add(new Triple(subject, predicate, object));
            ws();
            if (peek() != ',') {
                return;
            }
            pos++;
        }
    }

    private Term object() {
        char c = peek();
        return switch (c) {
            case '[' -> blankPropertyList();
            case '(' -> collection();
            case '_' -> blankLabel();
            case '"', '\'' -> stringLiteral();
            case '<' -> iri();
            default -> {
                if (Character.isDigit(c) || c == '+' || c == '-' || (c == '.' && pos + 1 < s.length() && Character.isDigit(s.charAt(pos + 1)))) {
                    yield number();
                }
                if (s.startsWith("true", pos) && boundary(pos + 4)) {
                    pos += 4;
                    yield Term.literal("true", XSD + "boolean", null);
                }
                if (s.startsWith("false", pos) && boundary(pos + 5)) {
                    pos += 5;
                    yield Term.literal("false", XSD + "boolean", null);
                }
                yield iri();
            }
        };
    }

    private boolean boundary(int at) {
        return at >= s.length() || !(Character.isLetterOrDigit(s.charAt(at)) || s.charAt(at) == '_' || s.charAt(at) == ':'
                || s.charAt(at) == '-');
    }

    /**
     * The blank-node property lists and collections open at {@code pos}; past {@link ai.badmonkey.agentspaces.connect.Edn#MAX_DEPTH}
     * the document is refused, so no answer exhausts the reader's stack (srad/a2ui-remix.md §10.37, S5).
     */
    private int depth;

    private void enter() {
        if (++depth > ai.badmonkey.agentspaces.connect.Edn.MAX_DEPTH) {
            throw error("nesting deeper than " + ai.badmonkey.agentspaces.connect.Edn.MAX_DEPTH + " levels");
        }
    }

    private Term blankPropertyList() {
        enter();
        try {
            return blankPropertyListWithin();
        } finally {
            depth--;
        }
    }

    private Term blankPropertyListWithin() {
        expect('[');
        Term node = fresh();
        ws();
        if (peek() == ']') {
            pos++;
            return node;
        }
        predicateObjectList(node);
        ws();
        expect(']');
        return node;
    }

    private Term collection() {
        enter();
        try {
            return collectionWithin();
        } finally {
            depth--;
        }
    }

    private Term collectionWithin() {
        expect('(');
        List<Term> items = new ArrayList<>();
        while (true) {
            ws();
            if (peek() == ')') {
                pos++;
                break;
            }
            if (pos >= s.length()) {
                throw error("a collection that never closes");
            }
            items.add(object());
        }
        if (items.isEmpty()) {
            return Term.iri(RDF + "nil");
        }
        Term head = fresh();
        Term current = head;
        for (int i = 0; i < items.size(); i++) {
            out.add(new Triple(current, Term.iri(RDF + "first"), items.get(i)));
            Term next = i == items.size() - 1 ? Term.iri(RDF + "nil") : fresh();
            out.add(new Triple(current, Term.iri(RDF + "rest"), next));
            current = next;
        }
        return head;
    }

    private Term fresh() {
        return Term.blankNode("_:b" + blanks++);
    }

    private Term blankLabel() {
        if (!s.startsWith("_:", pos)) {
            throw error("a term");
        }
        pos += 2;
        int start = pos;
        while (pos < s.length() && (Character.isLetterOrDigit(s.charAt(pos)) || "_-.·".indexOf(s.charAt(pos)) >= 0)) {
            pos++;
        }
        while (pos > start && s.charAt(pos - 1) == '.') {
            pos--;   // a label never ends with '.': that is the statement's end
        }
        if (pos == start) {
            throw error("a blank node with no label");
        }
        String label = s.substring(start, pos);
        return Term.blankNode(labels.computeIfAbsent(label, l -> "_:b" + blanks++));
    }

    private Term iri() {
        if (peek() == '<') {
            return Term.iri(resolve(iriRef()));
        }
        // a prefixed name
        int start = pos;
        while (pos < s.length() && s.charAt(pos) != ':' && pnChar(s.charAt(pos))) {
            pos++;
        }
        if (pos >= s.length() || s.charAt(pos) != ':') {
            pos = start;
            throw error("a term");
        }
        String prefix = s.substring(start, pos);
        pos++;
        String ns = prefixes.get(prefix);
        if (ns == null) {
            throw error("the undeclared prefix " + prefix + ":");
        }
        StringBuilder local = new StringBuilder();
        while (pos < s.length()) {
            char c = s.charAt(pos);
            if (c == '\\' && pos + 1 < s.length() && "_~.-!$&'()*+,;=/?#@%".indexOf(s.charAt(pos + 1)) >= 0) {
                local.append(s.charAt(pos + 1));
                pos += 2;
            } else if (c == '%' && pos + 2 < s.length() && hex(s.charAt(pos + 1)) && hex(s.charAt(pos + 2))) {
                local.append(s, pos, pos + 3);
                pos += 3;
            } else if (pnChar(c) || c == ':' || (c == '.' && pos + 1 < s.length() && (pnChar(s.charAt(pos + 1)) || s.charAt(pos + 1) == ':'))) {
                local.append(c);
                pos++;
            } else {
                break;
            }
        }
        return Term.iri(ns + local);
    }

    private static boolean pnChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '-' || c == '·';
    }

    private static boolean pnPrefix(String name) {
        if (!Character.isLetter(name.charAt(0)) || name.endsWith(".")) {
            return false;
        }
        for (char c : name.toCharArray()) {
            if (!pnChar(c) && c != '.') {
                return false;
            }
        }
        return true;
    }

    private static boolean hex(char c) {
        return Character.digit(c, 16) >= 0;
    }

    private String iriRef() {
        expect('<');
        StringBuilder iri = new StringBuilder();
        while (pos < s.length()) {
            char c = s.charAt(pos++);
            if (c == '>') {
                return iri.toString();
            }
            if (c == '\\') {
                iri.appendCodePoint(uchar());
            } else if (c <= 0x20 || "<\"{}|^`".indexOf(c) >= 0) {
                pos--;
                throw error("the character U+" + String.format("%04X", (int) c) + " in an IRI");
            } else {
                iri.append(c);
            }
        }
        throw error("an IRI that never closes");
    }

    private int uchar() {
        if (pos >= s.length()) {
            throw error("a lone backslash");
        }
        char kind = s.charAt(pos++);
        int digits = kind == 'u' ? 4 : kind == 'U' ? 8 : -1;
        if (digits < 0 || pos + digits > s.length()) {
            throw error("an escape other than \\u or \\U");
        }
        try {
            int cp = Integer.parseInt(s.substring(pos, pos + digits), 16);
            pos += digits;
            return cp;
        } catch (NumberFormatException e) {
            throw error("a malformed \\" + kind + " escape");
        }
    }

    private String resolve(String iri) {
        try {
            URI uri = new URI(iri);
            if (uri.isAbsolute()) {
                return iri;
            }
            if (base == null) {
                throw error("the relative IRI <" + iri + "> with no base");
            }
            return new URI(base).resolve(uri).toString();
        } catch (URISyntaxException e) {
            if (iri.matches("[A-Za-z][A-Za-z0-9+.-]*:.*")) {
                return iri;   // absolute, but beyond java.net.URI's grammar (an IRI with non-ASCII text): kept as written
            }
            throw error("the IRI <" + iri + ">");
        }
    }

    private Term stringLiteral() {
        char quote = s.charAt(pos);
        boolean longForm = s.startsWith(String.valueOf(quote).repeat(3), pos);
        pos += longForm ? 3 : 1;
        StringBuilder text = new StringBuilder();
        while (true) {
            if (pos >= s.length()) {
                throw error("a string that never closes");
            }
            char c = s.charAt(pos);
            if (longForm && s.startsWith(String.valueOf(quote).repeat(3), pos)) {
                // a long string may end with one or two quotes of its own before the three that close it
                int run = pos;
                while (run < s.length() && s.charAt(run) == quote) {
                    run++;
                }
                text.append(String.valueOf(quote).repeat(run - pos - 3));
                pos = run;
                break;
            }
            if (!longForm && c == quote) {
                pos++;
                break;
            }
            if (!longForm && (c == '\n' || c == '\r')) {
                throw error("a line break in a short string");
            }
            pos++;
            if (c == '\\') {
                char e = pos < s.length() ? s.charAt(pos) : '\0';
                switch (e) {
                    case 't' -> text.append('\t');
                    case 'b' -> text.append('\b');
                    case 'n' -> text.append('\n');
                    case 'r' -> text.append('\r');
                    case 'f' -> text.append('\f');
                    case '"' -> text.append('"');
                    case '\'' -> text.append('\'');
                    case '\\' -> text.append('\\');
                    case 'u', 'U' -> {
                        text.appendCodePoint(uchar());
                        continue;
                    }
                    default -> throw error("the string escape \\" + e);
                }
                pos++;
            } else {
                text.append(c);
            }
        }
        if (peek() == '@') {
            pos++;
            int start = pos;
            while (pos < s.length() && (Character.isLetterOrDigit(s.charAt(pos)) || s.charAt(pos) == '-')) {
                pos++;
            }
            String tag = s.substring(start, pos);
            if (!tag.matches("[A-Za-z]+(-[A-Za-z0-9]+)*")) {
                throw error("the language tag @" + tag);
            }
            return Term.literal(text.toString(), RDF + "langString", tag.toLowerCase(Locale.ROOT));
        }
        if (s.startsWith("^^", pos)) {
            pos += 2;
            return Term.literal(text.toString(), iri().value(), null);
        }
        return Term.literal(text.toString(), XSD + "string", null);
    }

    private Term number() {
        int start = pos;
        if (peek() == '+' || peek() == '-') {
            pos++;
        }
        while (pos < s.length() && Character.isDigit(s.charAt(pos))) {
            pos++;
        }
        boolean fraction = false;
        if (pos < s.length() && s.charAt(pos) == '.' && pos + 1 < s.length() && Character.isDigit(s.charAt(pos + 1))) {
            fraction = true;
            pos++;
            while (pos < s.length() && Character.isDigit(s.charAt(pos))) {
                pos++;
            }
        }
        boolean exponent = false;
        if (pos < s.length() && (s.charAt(pos) == 'e' || s.charAt(pos) == 'E')) {
            exponent = true;
            pos++;
            if (pos < s.length() && (s.charAt(pos) == '+' || s.charAt(pos) == '-')) {
                pos++;
            }
            int digits = pos;
            while (pos < s.length() && Character.isDigit(s.charAt(pos))) {
                pos++;
            }
            if (digits == pos) {
                throw error("an exponent with no digits");
            }
        }
        String lexical = s.substring(start, pos);
        if (lexical.equals("+") || lexical.equals("-") || lexical.isEmpty()) {
            pos = start;
            throw error("a number");
        }
        return Term.literal(lexical, XSD + (exponent ? "double" : fraction ? "decimal" : "integer"), null);
    }

    private char peek() {
        return pos < s.length() ? s.charAt(pos) : '\0';
    }

    private void expect(char c) {
        if (peek() != c) {
            throw error("'" + c + "' expected, " + (pos < s.length() ? "'" + s.charAt(pos) + "'" : "the end") + " found");
        }
        pos++;
    }

    private void ws() {
        while (pos < s.length()) {
            char c = s.charAt(pos);
            if (Character.isWhitespace(c)) {
                pos++;
            } else if (c == '#') {
                while (pos < s.length() && s.charAt(pos) != '\n') {
                    pos++;
                }
            } else {
                return;
            }
        }
    }
}
