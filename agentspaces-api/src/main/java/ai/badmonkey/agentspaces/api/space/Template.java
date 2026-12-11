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
package ai.badmonkey.agentspaces.api.space;

import java.lang.reflect.Method;
import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A typed template for associative matching against space entries (spec §7.2): an
 * entry type plus zero or more field conditions and zero or more tag conditions.
 * Templates are immutable; each {@link #where} or {@link #whereTag} call returns
 * a new template.
 *
 * <pre>{@code
 * Template.of(TaskEntry.class)
 *         .where("kind", eq("summarize"))
 *         .where("priority", gte(3))
 *         .whereTag("region", eq("eu"))
 * }</pre>
 *
 * <p>Fields resolve against record components first, then against conventional
 * accessor methods ({@code field()}, {@code getField()}, {@code isField()}).
 * Unknown fields fail fast at template construction, so a typo surfaces where the
 * template is written and never as a silently empty match. Accessors are cached
 * per entry type.
 *
 * <p>Tag conditions (issue #16 §9.2) are evaluated by the space against the entry
 * record's tags, after the type comparison and before the payload is decoded, so
 * a tagged template never pays for decoding an entry it would not select. A
 * template with only tag conditions still selects by type. {@link #matches}
 * covers type and fields only; {@link #matchesTags} covers the tags.
 *
 * @param <T> the entry type this template matches
 */
public final class Template<T> {

    private static final Map<Class<?>, Map<String, Method>> ACCESSOR_CACHE = new ConcurrentHashMap<>();

    private final Class<T> type;
    private final List<Condition> conditions;
    private final List<TagCondition> tagConditions;
    /** A schema-name condition judged on the record before decoding (v0.1.24): a wire name or a simple name. */
    private final String typeName;
    /** The peer whose entries alone match, or null for any writer (srad/springai-callback-updates.md SCU-A-05). */
    private final ai.badmonkey.agentspaces.common.id.PeerId writer;

    private record Condition(String field, Matcher matcher, Method accessor) {
    }

    /**
     * One condition on an entry record's tags: the value under {@code key} (or
     * {@code null} when the record has no such tag) must satisfy the matcher.
     *
     * @param key     the tag key
     * @param matcher the condition the tag value must satisfy
     */
    public record TagCondition(String key, Matcher matcher) {
        public TagCondition {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(matcher, "matcher");
        }
    }

    private Template(Class<T> type, List<Condition> conditions, List<TagCondition> tagConditions) {
        this(type, conditions, tagConditions, null);
    }

    private Template(Class<T> type, List<Condition> conditions, List<TagCondition> tagConditions, String typeName) {
        this(type, conditions, tagConditions, typeName, null);
    }

    private Template(Class<T> type, List<Condition> conditions, List<TagCondition> tagConditions, String typeName,
                     ai.badmonkey.agentspaces.common.id.PeerId writer) {
        this.type = type;
        this.conditions = conditions;
        this.tagConditions = tagConditions;
        this.typeName = typeName;
        this.writer = writer;
    }

    /**
     * Narrows to records whose schema name is {@code name}: the wire name as written
     * ({@code a.b.Claim#v1}) or its simple name ({@code Claim}). Judged on the record
     * before decoding, so a reader without the type still selects by it (v0.1.24).
     */
    public Template<T> whereType(String name) {
        Objects.requireNonNull(name, "name");
        return new Template<>(type, conditions, tagConditions, name, writer);
    }

    /** The type-name condition, or null. */
    public String typeName() {
        return typeName;
    }

    /** Whether a record's schema name passes the type-name condition (always when none is set). */
    public boolean matchesType(String recordType) {
        if (typeName == null) {
            return true;
        }
        if (recordType == null) {
            return false;
        }
        return recordType.equals(typeName) || simpleName(recordType).equals(typeName)
                || simpleName(recordType).equals(simpleName(typeName));
    }

    /**
     * The simple name of a wire type: the last segment of a Java name ({@code a.b.Claim}, {@code A$B}) or of an IRI
     * ({@code https://example.org/ns/v1/PromptedResult}), without a {@code #v1} suffix. Before 2026-11-26 an IRI's
     * name was cut at the last dot, inside its host, so a type condition by simple name never matched an IRI-named
     * record (srad/cards.md §3.20: a flow could not take a card's result by its name).
     */
    private static String simpleName(String wire) {
        String s = wire.contains("#") ? wire.substring(0, wire.indexOf('#')) : wire;
        int i = Math.max(Math.max(s.lastIndexOf('.'), s.lastIndexOf('$')), s.lastIndexOf('/'));
        return i < 0 ? s : s.substring(i + 1);
    }

    /**
     * Creates a template matching all entries of the given type.
     *
     * @param type the entry type
     * @param <T>  the entry type
     * @return the template
     */
    public static <T> Template<T> of(Class<T> type) {
        Objects.requireNonNull(type, "type");
        return new Template<>(type, List.of(), List.of());
    }

    /**
     * Returns a new template with an additional field condition.
     *
     * @param field   the field name on the entry type
     * @param matcher the condition the field value must satisfy
     * @return the extended template
     * @throws IllegalArgumentException if the entry type has no such field
     */
    public Template<T> where(String field, Matcher matcher) {
        Objects.requireNonNull(field, "field");
        Objects.requireNonNull(matcher, "matcher");
        Method accessor = accessorFor(type, field);
        List<Condition> extended = new ArrayList<>(conditions);
        extended.add(new Condition(field, matcher, accessor));
        return new Template<>(type, List.copyOf(extended), tagConditions, typeName, writer);
    }

    /**
     * Returns a new template with an additional condition on the entry record's
     * tags (issue #16 §9.2). The matcher is given the value stored under
     * {@code key}, or {@code null} when the record carries no such tag, so the
     * ordinary matchers ({@code eq}, {@code in}, {@code contains}) fail on an
     * absent key and {@code isNull()} selects untagged entries.
     *
     * @param key     the tag key
     * @param matcher the condition the tag value must satisfy
     * @return the extended template
     */
    public Template<T> whereTag(String key, Matcher matcher) {
        TagCondition condition = new TagCondition(key, matcher);
        List<TagCondition> extended = new ArrayList<>(tagConditions);
        extended.add(condition);
        return new Template<>(type, conditions, List.copyOf(extended), typeName, writer);
    }

    /**
     * Returns a new template requiring the entry record to carry a tag under
     * {@code key}, whatever its value: {@code whereTag(key, notNull())}.
     *
     * @param key the tag key
     * @return the extended template
     */
    public Template<T> hasTag(String key) {
        return whereTag(key, Matchers.notNull());
    }

    /** Returns the entry type this template matches. */
    /**
     * Narrows the template to the entries one peer wrote (srad/springai-callback-updates.md SCU-A-05): a space matches
     * it against the entry's authenticated writer, the peer whose key signed the record, at the same places it matches
     * tags and fields (reads, takes, notifications). Content can be copied by any writer; the writer cannot, so a take
     * that must consume one peer's entry, such as a desk's single-use approval ticket, names that peer here.
     *
     * @param peer the writing peer
     * @return a new template with the condition
     */
    public Template<T> writtenBy(ai.badmonkey.agentspaces.common.id.PeerId peer) {
        Objects.requireNonNull(peer, "peer");
        return new Template<>(type, conditions, tagConditions, typeName, peer);
    }

    /** The peer whose entries alone match, or null for any writer. */
    public ai.badmonkey.agentspaces.common.id.PeerId writer() {
        return writer;
    }

    /**
     * Whether an entry by this writer meets the template's writer condition; true when the template names none. A space
     * calls it with the record's authenticated issuer; an unknown issuer never meets a named writer.
     *
     * @param issuer the entry's writer, or null when unknown
     * @return whether it matches
     */
    public boolean matchesWriter(ai.badmonkey.agentspaces.common.id.AgentId issuer) {
        return writer == null || issuer != null && writer.equals(issuer.peer());
    }

    public Class<T> type() {
        return type;
    }

    /**
     * Returns the tag conditions, in the order they were added; empty for a
     * template that selects by type and fields alone.
     */
    public List<TagCondition> tagConditions() {
        return tagConditions;
    }

    /**
     * Tests an entry record's tags against this template's tag conditions. A
     * template with no tag conditions accepts every tag map, including the
     * empty one.
     *
     * @param tags the record's tags
     * @return {@code true} when every tag condition accepts the tags
     */
    public boolean matchesTags(Map<String, String> tags) {
        Objects.requireNonNull(tags, "tags");
        for (TagCondition condition : tagConditions) {
            if (!condition.matcher().matches(tags.get(condition.key()))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Tests a candidate object against this template's type and field conditions.
     * Tag conditions are not consulted here: they apply to the entry record, not
     * the value, and the space evaluates them with {@link #matchesTags} before it
     * decodes the value.
     *
     * @param candidate the candidate entry; may be {@code null}
     * @return {@code true} when the candidate is of the template type and every
     *         field condition accepts its field value
     */
    public boolean matches(Object candidate) {
        if (!type.isInstance(candidate)) {
            return false;
        }
        for (Condition condition : conditions) {
            Object value;
            try {
                value = condition.accessor().invoke(candidate);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(
                        "failed reading field '" + condition.field() + "' of " + type.getName(), e);
            }
            if (!condition.matcher().matches(value)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public String toString() {
        return "Template[" + type.getSimpleName() + ", conditions=" + conditions.size()
                + ", tagConditions=" + tagConditions.size() + (typeName == null ? "" : ", type=" + typeName) + (writer == null ? "" : ", writer=" + writer) + "]";
    }

    private static Method accessorFor(Class<?> type, String field) {
        Map<String, Method> accessors = ACCESSOR_CACHE.computeIfAbsent(type, Template::discoverAccessors);
        Method accessor = accessors.get(field);
        if (accessor == null) {
            throw new IllegalArgumentException(
                    "type " + type.getName() + " has no field '" + field + "'; known fields: "
                            + accessors.keySet().stream().sorted().toList());
        }
        return accessor;
    }

    private static Map<String, Method> discoverAccessors(Class<?> type) {
        Map<String, Method> accessors = new ConcurrentHashMap<>();
        if (type.isRecord()) {
            for (RecordComponent component : type.getRecordComponents()) {
                accessors.put(component.getName(), component.getAccessor());
            }
            return accessors;
        }
        for (Method method : type.getMethods()) {
            if (method.getParameterCount() != 0 || method.getReturnType() == void.class
                    || method.getDeclaringClass() == Object.class) {
                continue;
            }
            String name = method.getName();
            if (name.startsWith("get") && name.length() > 3) {
                accessors.putIfAbsent(decapitalize(name.substring(3)), method);
            } else if (name.startsWith("is") && name.length() > 2
                    && (method.getReturnType() == boolean.class || method.getReturnType() == Boolean.class)) {
                accessors.putIfAbsent(decapitalize(name.substring(2)), method);
            } else {
                accessors.putIfAbsent(name, method);
            }
        }
        return accessors;
    }

    private static String decapitalize(String name) {
        return Character.toLowerCase(name.charAt(0)) + name.substring(1);
    }
}
