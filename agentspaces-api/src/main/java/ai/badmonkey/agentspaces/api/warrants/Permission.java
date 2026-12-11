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

package ai.badmonkey.agentspaces.api.warrants;

import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.common.codec.CanonicalMaps;
import ai.badmonkey.agentspaces.common.codec.WireRecord;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * One right in a warranted group (SPEC §7.5a): a verb on a space, optionally one kind, own or any entries, and the
 * attested tags a write may set; or an {@code Authorizer} operation with its scope.
 *
 * <p>The text form, which role books are authored in and reviews show:
 * <pre>
 * &lt;verb&gt; &lt;space&gt;[/&lt;kind&gt;] [own|any] [stamp &lt;tag&gt;[,&lt;tag&gt;...]]
 * op &lt;OPERATION&gt; [&lt;scope&gt;]
 * </pre>
 * {@link #parse} reads it and refuses anything else with the position and the expected token; {@link #text()} writes
 * the canonical text, which always names {@code own} or {@code any}. The record is the canonical CBOR form a role book
 * carries: {@code {v, verb, space?, kind?, whose?, stamp?, op?, scope?, cond?}}, where {@code space} and {@code whose}
 * are present exactly for a data permission and {@code op} exactly for an operation. {@code cond} is reserved for
 * conditions on tag values; a reader refuses a permission that carries one.
 *
 * @param v     the form's version, 1
 * @param verb  {@link #READ}, {@link #WRITE}, {@link #TAKE} or {@link #OP}
 * @param space a space name, or {@code *} for every space but {@code warrants}; absent for {@code op}
 * @param kind  an entry schema name or its tail after a {@code .}, {@code $} or {@code /} boundary (it may hold
 *              {@code /}), or absent for every kind but the reserved warrants kinds
 * @param whose {@link #OWN} or {@link #ANY}; a write is always own; absent for {@code op}
 * @param stamp the attested tags a write may set, 1 to {@value #MAX_STAMP}, distinct, in canonical order; absent when none
 * @param op    the operation's name for {@code op}, absent otherwise
 * @param scope the operation's scope, absent for every scope
 * @param cond  reserved; always absent
 */
@WireRecord
public record Permission(int v,
                         String verb,
                         @JsonInclude(JsonInclude.Include.NON_NULL) String space,
                         @JsonInclude(JsonInclude.Include.NON_NULL) String kind,
                         @JsonInclude(JsonInclude.Include.NON_NULL) String whose,
                         @JsonInclude(JsonInclude.Include.NON_NULL) List<String> stamp,
                         @JsonInclude(JsonInclude.Include.NON_NULL) String op,
                         @JsonInclude(JsonInclude.Include.NON_NULL) String scope,
                         @JsonInclude(JsonInclude.Include.NON_NULL) Map<String, Object> cond) {

    public static final String READ = "read";
    public static final String WRITE = "write";
    public static final String TAKE = "take";
    public static final String OP = "op";
    public static final String OWN = "own";
    public static final String ANY = "any";
    /** The keyword that introduces the attested tags of a write. */
    public static final String STAMP = "stamp";
    /** The space name that stands for every space but {@code warrants}. */
    public static final String EVERY_SPACE = "*";
    /** The longest space name. */
    public static final int MAX_SPACE = 128;
    /** The longest kind. */
    public static final int MAX_KIND = 256;
    /** The longest attested tag key. */
    public static final int MAX_TAG = 64;
    /** The most tags one permission may stamp. */
    public static final int MAX_STAMP = 16;
    /** The longest operation scope. */
    public static final int MAX_SCOPE = 256;
    /** The longest permission text {@link #parse} reads. */
    public static final int MAX_TEXT = 1024;

    /**
     * The operations an {@code op} permission may name: every {@link Authorizer.Operation}, and {@code SPACE_READ},
     * which SPEC v0.1.39 adds as the read question of a space.
     */
    public static final Set<String> OPERATIONS;

    static {
        Set<String> names = new LinkedHashSet<>();
        for (Authorizer.Operation operation : Authorizer.Operation.values()) {
            names.add(operation.name());
        }
        names.add("SPACE_READ");
        OPERATIONS = Set.copyOf(names);
    }

    public Permission {
        if (v != 1) {
            throw new IllegalArgumentException("permission.v is 1: " + v);
        }
        Objects.requireNonNull(verb, "permission.verb");
        if (cond != null) {
            throw new IllegalArgumentException("permission.cond is reserved and must be absent");
        }
        switch (verb) {
            case READ, WRITE, TAKE -> {
                require(op == null && scope == null, "a " + verb + " permission names no op and no scope");
                require(validSpace(space) || EVERY_SPACE.equals(space),
                        "permission.space is * or 1 to " + MAX_SPACE + " characters with no white space, '/' or ',': " + space);
                require(kind == null || validKind(kind),
                        "permission.kind is 1 to " + MAX_KIND + " characters with no white space or ',': " + kind);
                require(OWN.equals(whose) || ANY.equals(whose), "permission.whose is own or any: " + whose);
                require(!WRITE.equals(verb) || OWN.equals(whose), "a write is always own");
                if (stamp != null) {
                    require(WRITE.equals(verb), "only a write stamps attested tags");
                    stamp = canonicalTags(stamp, "permission.stamp");
                }
            }
            case OP -> {
                require(space == null && kind == null && whose == null && stamp == null,
                        "an op permission names no space, kind, whose or stamp");
                require(op != null && OPERATIONS.contains(op), "permission.op is one of " + OPERATIONS + ": " + op);
                require(scope == null || validScope(scope),
                        "permission.scope is 1 to " + MAX_SCOPE + " characters with no white space: " + scope);
            }
            default -> throw new IllegalArgumentException("permission.verb is read, write, take or op: " + verb);
        }
    }

    /**
     * A data permission.
     *
     * @param verb  read, write or take
     * @param space a space name or {@code *}
     * @param kind  an entry schema name, or null for every kind
     * @param whose own or any
     * @param stamp the attested tags a write may set, or null
     * @return the permission
     */
    public static Permission of(String verb, String space, String kind, String whose, List<String> stamp) {
        return new Permission(1, verb, space, kind, whose, stamp, null, null, null);
    }

    /**
     * An operation permission.
     *
     * @param operation the operation's name
     * @param scope     its scope, or null for every scope
     * @return the permission
     */
    public static Permission operation(String operation, String scope) {
        return new Permission(1, OP, null, null, null, null, operation, scope, null);
    }

    /** Whether this permission is an {@code op} permission. */
    @JsonIgnore
    public boolean isOperation() {
        return OP.equals(verb);
    }

    /** The canonical text: the grammar's form with {@code own} or {@code any} always named. */
    public String text() {
        if (isOperation()) {
            return scope == null ? OP + " " + op : OP + " " + op + " " + scope;
        }
        StringBuilder out = new StringBuilder(verb).append(' ').append(space);
        if (kind != null) {
            out.append('/').append(kind);
        }
        out.append(' ').append(whose);
        if (stamp != null) {
            out.append(' ').append(STAMP).append(' ').append(String.join(",", stamp));
        }
        return out.toString();
    }

    @Override
    public String toString() {
        return text();
    }

    /**
     * Reads a permission text. Tokens are separated by one or more spaces or tabs; {@code read} and {@code take}
     * default to {@code any} and {@code write} to {@code own}.
     *
     * @param text the permission text
     * @return the permission
     * @throws PermissionSyntaxException naming the position of the first token the grammar refuses and what it
     *                                   expected there
     */
    public static Permission parse(String text) {
        Objects.requireNonNull(text, "text");
        if (text.length() > MAX_TEXT) {
            throw new PermissionSyntaxException(text, MAX_TEXT, "at most " + MAX_TEXT + " characters");
        }
        List<Token> tokens = tokens(text);
        int at = 0;
        if (tokens.isEmpty()) {
            throw new PermissionSyntaxException(text, text.length(), "read, write, take or op");
        }
        Token verb = tokens.get(at++);
        if (OP.equals(verb.value)) {
            Token name = next(tokens, at++, text, "an operation name");
            if (!OPERATIONS.contains(name.value)) {
                throw new PermissionSyntaxException(text, name.position, "an operation name");
            }
            String scope = null;
            if (at < tokens.size()) {
                Token s = tokens.get(at++);
                if (!validScope(s.value)) {
                    throw new PermissionSyntaxException(text, s.position, "a scope of 1 to " + MAX_SCOPE + " characters");
                }
                scope = s.value;
            }
            end(tokens, at, text);
            return operation(name.value, scope);
        }
        if (!READ.equals(verb.value) && !WRITE.equals(verb.value) && !TAKE.equals(verb.value)) {
            throw new PermissionSyntaxException(text, verb.position, "read, write, take or op");
        }
        Token target = next(tokens, at++, text, "a space name or *");
        int slash = target.value.indexOf('/');
        String space = slash < 0 ? target.value : target.value.substring(0, slash);
        if (!EVERY_SPACE.equals(space) && !validSpace(space)) {
            throw new PermissionSyntaxException(text, target.position, "a space name or *");
        }
        String kind = null;
        if (slash >= 0) {
            kind = target.value.substring(slash + 1);
            if (!validKind(kind)) {
                throw new PermissionSyntaxException(text, target.position + slash + 1, "a kind of 1 to " + MAX_KIND + " characters");
            }
        }
        String whose = WRITE.equals(verb.value) ? OWN : ANY;
        if (at < tokens.size() && (OWN.equals(tokens.get(at).value) || ANY.equals(tokens.get(at).value))) {
            Token w = tokens.get(at++);
            if (WRITE.equals(verb.value) && ANY.equals(w.value)) {
                throw new PermissionSyntaxException(text, w.position, "own (a write is always own)");
            }
            whose = w.value;
        }
        List<String> stamp = null;
        if (at < tokens.size() && STAMP.equals(tokens.get(at).value)) {
            Token keyword = tokens.get(at++);
            if (!WRITE.equals(verb.value)) {
                throw new PermissionSyntaxException(text, keyword.position, "the end of the permission (only a write stamps)");
            }
            Token tags = next(tokens, at++, text, "one or more tag keys separated by ','");
            stamp = new ArrayList<>();
            Set<String> seen = new HashSet<>();
            int offset = 0;
            for (String tag : tags.value.split(",", -1)) {
                if (!validTag(tag) || !seen.add(tag) || seen.size() > MAX_STAMP) {
                    throw new PermissionSyntaxException(text, tags.position + offset,
                            "a distinct tag key of 1 to " + MAX_TAG + " characters (at most " + MAX_STAMP + ")");
                }
                stamp.add(tag);
                offset += tag.length() + 1;
            }
        }
        if (at < tokens.size()) {
            Token extra = tokens.get(at);
            String expected = stamp != null ? "the end of the permission"
                    : WRITE.equals(verb.value) ? "own, stamp or the end of the permission"
                    : "own, any or the end of the permission";
            throw new PermissionSyntaxException(text, extra.position, expected);
        }
        return of(verb.value, space, kind, whose, stamp);
    }

    private record Token(String value, int position) {
    }

    private static List<Token> tokens(String text) {
        List<Token> out = new ArrayList<>();
        int i = 0;
        while (i < text.length()) {
            char c = text.charAt(i);
            if (c == ' ' || c == '\t') {
                i++;
                continue;
            }
            int start = i;
            while (i < text.length() && text.charAt(i) != ' ' && text.charAt(i) != '\t') {
                i++;
            }
            out.add(new Token(text.substring(start, i), start));
        }
        return out;
    }

    private static Token next(List<Token> tokens, int at, String text, String expected) {
        if (at >= tokens.size()) {
            throw new PermissionSyntaxException(text, text.length(), expected);
        }
        return tokens.get(at);
    }

    private static void end(List<Token> tokens, int at, String text) {
        if (at < tokens.size()) {
            throw new PermissionSyntaxException(text, tokens.get(at).position, "the end of the permission");
        }
    }

    /** A space name: 1 to {@value #MAX_SPACE} characters with no white space, {@code /}, {@code ,} or {@code *}. */
    static boolean validSpace(String space) {
        return space != null && !space.isEmpty() && space.length() <= MAX_SPACE
                && space.chars().noneMatch(c -> Character.isWhitespace(c) || c == '/' || c == ',' || c == '*');
    }

    /**
     * A kind: 1 to {@value #MAX_KIND} characters with no white space or {@code ,}. A kind may hold {@code /}, so it can
     * name a namespaced schema name such as {@code https://example.org/app#Finding} (D36, 2026-12-10); in the text form
     * the first {@code /} still separates the space, whose name never holds one.
     *
     * @param kind a candidate kind
     * @return whether a permission may name it
     */
    public static boolean validKind(String kind) {
        return kind != null && !kind.isEmpty() && kind.length() <= MAX_KIND
                && kind.chars().noneMatch(c -> Character.isWhitespace(c) || c == ',');
    }

    /**
     * Whether a permission's kind covers an entry's schema name (SPEC §7.5a, D36): the two are equal, or the kind equals
     * the name's tail after a {@code .}, {@code $} or {@code /} boundary. {@code Order#v1} covers
     * {@code com.example.Order#v1}; {@code ChatMessage} and the full name both cover
     * {@code https://example.org/a2ui/v1/ChatMessage}; {@code app#Finding} covers {@code https://example.org/app#Finding}.
     * A permission without a kind is not judged here (it covers every kind but the reserved ones).
     *
     * @param kind       the permission's kind, never null
     * @param schemaName the entry's schema name, or null when unknown (never covered)
     * @return whether the kind covers the name
     */
    public static boolean kindCovers(String kind, String schemaName) {
        Objects.requireNonNull(kind, "kind");
        if (schemaName == null || !schemaName.endsWith(kind)) {
            return false;
        }
        int at = schemaName.length() - kind.length();
        if (at == 0) {
            return true;
        }
        char boundary = schemaName.charAt(at - 1);
        return boundary == '.' || boundary == '$' || boundary == '/';
    }

    /**
     * The kind a refusal names an entry's schema name by (SPEC §7.5a, D36): its tail after the last {@code .},
     * {@code $} or {@code /} when that tail is a valid kind; otherwise the full name when it is one; otherwise none.
     * The kind returned always covers the name ({@link #kindCovers}).
     *
     * @param schemaName the entry's schema name, or null
     * @return the kind, or null when no kind can express the name
     */
    public static String namingKind(String schemaName) {
        if (schemaName == null) {
            return null;
        }
        int cut = Math.max(schemaName.lastIndexOf('/'), Math.max(schemaName.lastIndexOf('.'), schemaName.lastIndexOf('$')));
        String tail = schemaName.substring(cut + 1);
        if (validKind(tail)) {
            return tail;
        }
        return validKind(schemaName) ? schemaName : null;
    }

    /** A tag key: 1 to {@value #MAX_TAG} characters with no white space or {@code ,}. */
    static boolean validTag(String tag) {
        return tag != null && !tag.isEmpty() && tag.length() <= MAX_TAG
                && tag.chars().noneMatch(c -> Character.isWhitespace(c) || c == ',');
    }

    private static boolean validScope(String scope) {
        return scope != null && !scope.isEmpty() && scope.length() <= MAX_SCOPE
                && scope.chars().noneMatch(Character::isWhitespace);
    }

    /**
     * Tag keys in canonical order (the order of their encodings: shorter first, then bytewise), refused when empty,
     * over {@value #MAX_STAMP}, malformed or repeated.
     */
    static List<String> canonicalTags(List<String> tags, String field) {
        require(!tags.isEmpty(), field + " is absent rather than empty");
        require(tags.size() <= MAX_STAMP, field + " holds at most " + MAX_STAMP + " tags");
        List<String> sorted = new ArrayList<>(tags);
        sorted.sort(CanonicalMaps.KEY_ORDER);
        for (int i = 0; i < sorted.size(); i++) {
            require(validTag(sorted.get(i)), field + " holds tag keys of 1 to " + MAX_TAG + " characters with no white space or ',': " + sorted.get(i));
            require(i == 0 || !sorted.get(i).equals(sorted.get(i - 1)), field + " names a tag twice: " + sorted.get(i));
        }
        return List.copyOf(sorted);
    }

    static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}
