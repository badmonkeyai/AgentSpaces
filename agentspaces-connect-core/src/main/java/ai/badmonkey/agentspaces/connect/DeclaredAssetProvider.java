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

import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.annotation.AssetDescriptor;
import ai.badmonkey.agentspaces.connect.spi.AssetDeclaration;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * The provider {@link ConnectorBinder} builds from a declaration (srad/connector-binder.md §3.2, CB-B-01 to B-06):
 * one AssetCard per declared asset, every request checked against its declaration before the method or handler runs,
 * the answer rendered as the text rows and maps the wire carries. A refusal names the asset and the parameter, never a
 * parameter's value (CB-Q-SEC-02).
 *
 * <p>A typed asset (SPEC §6.1a: {@code @AssetQuery(typed = true)}, a named schema, or a method returning an
 * {@link ItemsResult}) also answers {@link #queryItems}: its card lists {@code results=items}, and each row becomes an
 * {@link DataQueryEntries.Item} whose values keep their types, under a schema derived from the method's element type.
 * A text asker gets the same rows as before. The card is the asset's data card: it names the schema in
 * {@code conformsTo} (D23). {@link #schemas} gives the derived schemas to a host, which serves their schema cards
 * ({@link SchemaCards.Server}).
 */
public class DeclaredAssetProvider implements AssetProvider, SchemaCards.Source {

    private static final System.Logger LOG = System.getLogger(DeclaredAssetProvider.class.getName());
    /** The capability a queryable card names in {@code access.query}. */
    public static final String QUERY_CAPABILITY = "aspace:cap/data-query";
    static final Pattern ASSET_NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}");
    static final Pattern OPERATION_NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,99}");
    static final Pattern PARAMETER_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_.-]{0,63}");
    static final String LIMIT = "limit";

    private final Model model;
    /** The dynamic assets as last described, by name. */
    private volatile Map<String, Served> dynamic = Map.of();
    /** Failures already logged with their stack, by asset and exception class (CB-B-04: once). */
    private final Set<String> logged = ConcurrentHashMap.newKeySet();

    DeclaredAssetProvider(Model model) {
        this.model = model;
    }

    /** The source's name, as declared. */
    public String sourceName() {
        return model.source().name();
    }

    // ------------------------------------------------------------------ the model

    /** How one asset is answered: its query (or null) and its operations, with the declaration's parameter rules. */
    @FunctionalInterface
    interface QueryRun {
        Object run(Map<String, String> parameters, int limit) throws Exception;
    }

    @FunctionalInterface
    interface OperationRun {
        Object run(Map<String, String> parameters, String invocationId, PeerId requester) throws Exception;
    }

    record Op(String name, List<String> parameters, Set<String> required, boolean open, String effects, String hitl, OperationRun run) {
    }

    record Served(String name, String description, String uri, String shape, Duration freshness, Duration ttl, Map<String, String> cost,
                  List<String> parameters, Set<String> required, boolean open, int maxRows, QueryRun query, Map<String, Op> operations,
                  Map<String, String> access, Set<String> omitted, Typing typing) {

        Served withOperations(Collection<Op> more) {
            Map<String, Op> all = new LinkedHashMap<>(operations);
            for (Op o : more) {
                all.putIfAbsent(o.name(), o);
            }
            return new Served(name, description, uri, shape, freshness, ttl, cost, parameters, required, open, maxRows, query,
                    java.util.Collections.unmodifiableMap(all), access, omitted, typing);   // in declaration order: the card's invoke-ops
        }
    }

    /**
     * How a typed asset answers (SPEC §6.1a).
     *
     * @param ref      the schema its items follow; for a method that returns an {@link ItemsResult}, the declared IRI and
     *                 version with no digest, used only when the query fails before the method answers
     * @param document the schema document the binder derived, or null when the method names its own schema
     * @param key      the field that keys each item, or empty
     * @param named    the schema the card names in {@code conformsTo} (D23), pinned to its digest when the binder derived
     *                 the document; null when not known before a query
     */
    record Typing(DataQueryEntries.SchemaRef ref, Map<String, Object> document, String key, DataQueryEntries.SchemaRef named) {
    }

    /** The typing of a declared query, or null when it answers text rows only. */
    static Typing typing(AssetDeclaration.Query q, Method m, String uri) {
        boolean ownSchema = ItemsResult.class.isAssignableFrom(m.getReturnType());
        if (!q.typed() && q.schema().isEmpty() && !ownSchema) {
            return null;
        }
        String[] named = iriAndVersion(q.schema().isEmpty() ? uri : q.schema());
        if (ownSchema) {
            DataQueryEntries.SchemaRef declared = new DataQueryEntries.SchemaRef(named[0], named[1], "");
            return new Typing(declared, null, q.key(), named[1].isEmpty() ? null : declared);
        }
        Map<String, Object> document = Derive.document(named[0], Derive.element(m.getGenericReturnType()));
        String digest = SchemaCards.digest(document);
        DataQueryEntries.SchemaRef ref = new DataQueryEntries.SchemaRef(named[0],
                named[1].isEmpty() ? SchemaCards.versionOf(digest) : named[1], digest);
        return new Typing(ref, document, q.key(), ref);
    }

    /** {@code <iri>@<version>} as its two parts; the version is empty when none is named. */
    static String[] iriAndVersion(String text) {
        int at = text.lastIndexOf('@');
        if (at > 0 && at < text.length() - 1 && text.indexOf('/', at) < 0 && text.indexOf(':', at) < 0) {
            return new String[]{text.substring(0, at), text.substring(at + 1)};
        }
        return new String[]{text, ""};
    }

    /** The bound instance, its source's declaration, the static assets and the operations waiting for a dynamic asset. */
    record Model(Object instance, AssetDeclaration.Source source, Map<String, Served> statics,
                 Map<String, List<Op>> pendingOperations, Method assets, Method changes) {
    }

    /** Validates a declaration and builds the model; a refusal names the method (CB-B-07's checks at bind). */
    static Model model(Object source, AssetDeclaration d) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(d, "declaration");
        if (!ASSET_NAME.matcher(d.source().name()).matches()) {
            throw new IllegalArgumentException("the source's name '" + d.source().name() + "' is not a name (letters, digits, . _ : / -)");
        }
        Map<String, Served> statics = new LinkedHashMap<>();
        for (AssetDeclaration.Query q : d.queries()) {
            String where = where(q.method());
            if (!ASSET_NAME.matcher(q.name()).matches()) {
                throw new IllegalArgumentException(where + ": the asset name '" + q.name() + "' is not a name (letters, digits, . _ : / -)");
            }
            if (statics.containsKey(q.name())) {
                throw new IllegalArgumentException(where + ": the asset " + q.name() + " is declared twice");
            }
            if (q.maxRows() < 1) {
                throw new IllegalArgumentException(where + ": maxRows must be at least 1");
            }
            Rules rules = rules(where, q.parameters(), false);
            accessible(q.method());
            Method m = q.method();
            List<AssetDeclaration.Parameter> ps = q.parameters();
            QueryRun run = (params, limit) -> call(source, m, arguments(ps, params, limit, null, null));
            Typing typing = typing(q, m, q.uri().isBlank() ? d.source().name() + "#" + q.name() : q.uri());
            statics.put(q.name(), new Served(q.name(), q.description(), q.uri(), q.shape().isBlank() ? "query:" + m.getName() : q.shape(),
                    q.freshness(), null, Map.of(), rules.names(), rules.required(), rules.open(), q.maxRows(), run, Map.of(), Map.of(), Set.of(),
                    typing));
        }
        Map<String, List<Op>> pending = new LinkedHashMap<>();
        Set<String> seenOps = new java.util.HashSet<>();
        for (AssetDeclaration.Operation o : d.operations()) {
            String where = where(o.method());
            if (!OPERATION_NAME.matcher(o.name()).matches()) {
                throw new IllegalArgumentException(where + ": the operation name '" + o.name() + "' is not a name (letters, digits, . _ : -)");
            }
            if (!seenOps.add(o.asset() + "\u0000" + o.name())) {
                throw new IllegalArgumentException(where + ": the operation " + o.name() + " of " + o.asset() + " is declared twice");
            }
            Rules rules = rules(where, o.parameters(), true);
            accessible(o.method());
            Method m = o.method();
            List<AssetDeclaration.Parameter> ps = o.parameters();
            Op op = new Op(o.name(), rules.names(), rules.required(), rules.open(), o.effects(), o.hitl(),
                    (params, id, who) -> call(source, m, arguments(ps, params, 0, id, who)));
            Served target = statics.get(o.asset());
            if (target != null) {
                statics.put(o.asset(), target.withOperations(List.of(op)));
            } else if (d.assets() != null) {
                pending.computeIfAbsent(o.asset(), k -> new ArrayList<>()).add(op);   // checked against the dynamic assets at describe
            } else {
                throw new IllegalArgumentException(where + ": the operation " + o.name() + " names the asset " + o.asset() + ", which the source does not declare");
            }
        }
        if (d.assets() != null) {
            accessible(d.assets());
        }
        if (d.changes() != null) {
            accessible(d.changes());
        }
        return new Model(source, d.source(), Map.copyOf(statics), Map.copyOf(pending), d.assets(), d.changes());
    }

    private record Rules(List<String> names, Set<String> required, boolean open) {
    }

    /** A method's parameter rules, checked: names well formed and unique, one {@code @Params}, one {@code @Limit}, types convertible. */
    private static Rules rules(String where, List<AssetDeclaration.Parameter> parameters, boolean operation) {
        List<String> names = new ArrayList<>();
        Set<String> required = new LinkedHashSet<>();
        boolean open = false;
        boolean limit = false;
        for (AssetDeclaration.Parameter p : parameters) {
            Class<?> raw = raw(p.type());
            switch (p.kind()) {
                case PARAM -> {
                    if (!PARAMETER_NAME.matcher(p.name()).matches() || LIMIT.equalsIgnoreCase(p.name())) {
                        throw new IllegalArgumentException(where + ": '" + p.name() + "' is not a parameter name (limit is the request's own)");
                    }
                    if (names.stream().anyMatch(n -> n.equalsIgnoreCase(p.name()))) {
                        throw new IllegalArgumentException(where + ": the parameter " + p.name() + " is declared twice");
                    }
                    Type target = raw == Optional.class ? optionalOf(p.type(), where) : p.type();
                    if (!Convert.supports(raw(target))) {
                        throw new IllegalArgumentException(where + ": the parameter " + p.name() + " is a " + raw(target).getSimpleName()
                                + ", which a request's text does not convert to");
                    }
                    names.add(p.name());
                    if (p.required()) {
                        required.add(p.name());
                    }
                }
                case PARAMS -> {
                    if (open) {
                        throw new IllegalArgumentException(where + ": one @Params per method");
                    }
                    if (!Map.class.isAssignableFrom(raw)) {
                        throw new IllegalArgumentException(where + ": @Params takes a Map<String, String>");
                    }
                    open = true;
                }
                case LIMIT -> {
                    if (operation) {
                        throw new IllegalArgumentException(where + ": @Limit belongs to a query");
                    }
                    if (limit) {
                        throw new IllegalArgumentException(where + ": one @Limit per method");
                    }
                    if (raw != int.class && raw != Integer.class && raw != long.class && raw != Long.class) {
                        throw new IllegalArgumentException(where + ": @Limit takes an int or a long");
                    }
                    limit = true;
                }
                case INVOCATION_ID -> {
                    if (!operation || raw != String.class) {
                        throw new IllegalArgumentException(where + ": @InvocationId is a String of an operation");
                    }
                }
                case REQUESTER -> {
                    if (!operation || raw != PeerId.class) {
                        throw new IllegalArgumentException(where + ": @Requester is a PeerId of an operation");
                    }
                }
            }
        }
        return new Rules(List.copyOf(names), Set.copyOf(required), open);
    }

    private static Type optionalOf(Type t, String where) {
        if (t instanceof ParameterizedType p) {
            return p.getActualTypeArguments()[0];
        }
        throw new IllegalArgumentException(where + ": an Optional parameter names its type, as Optional<String>");
    }

    static Class<?> raw(Type t) {
        if (t instanceof Class<?> c) {
            return c;
        }
        if (t instanceof ParameterizedType p && p.getRawType() instanceof Class<?> c) {
            return c;
        }
        return Object.class;
    }

    private static void accessible(Method m) {
        if (!Modifier.isPublic(m.getModifiers()) || !Modifier.isPublic(m.getDeclaringClass().getModifiers())) {
            if (!m.trySetAccessible()) {
                throw new IllegalArgumentException(where(m) + " cannot be called from the binder; make it public, or open its package to agentspaces-connect-core");
            }
        }
    }

    static String where(Method m) {
        return m.getDeclaringClass().getSimpleName() + "." + m.getName();
    }

    /** A refusal of a request: its text names the asset and the parameter, never the value. */
    static final class Refusal extends RuntimeException {
        /** The typed result's error code (SPEC §6.1a). */
        final String code;

        Refusal(String message) {
            this("invalid", message);
        }

        Refusal(String code, String message) {
            super(message, null, false, false);
            this.code = code;
        }
    }

    /** The method's arguments from the checked text parameters. */
    private static Object[] arguments(List<AssetDeclaration.Parameter> ps, Map<String, String> params, int limit, String id, PeerId who) {
        Object[] args = new Object[ps.size()];
        for (int i = 0; i < ps.size(); i++) {
            AssetDeclaration.Parameter p = ps.get(i);
            args[i] = switch (p.kind()) {
                case PARAM -> {
                    String text = params.get(p.name());
                    Class<?> raw = raw(p.type());
                    if (raw == Optional.class) {
                        yield text == null ? Optional.empty() : Optional.of(Convert.to(raw(((ParameterizedType) p.type()).getActualTypeArguments()[0]), text, p.name()));
                    }
                    yield text == null ? Convert.absent(raw) : Convert.to(raw, text, p.name());
                }
                case PARAMS -> params;
                case LIMIT -> raw(p.type()) == long.class || raw(p.type()) == Long.class ? (Object) (long) limit : (Object) limit;
                case INVOCATION_ID -> id;
                case REQUESTER -> who;
            };
        }
        return args;
    }

    private static Object call(Object source, Method m, Object[] args) throws Exception {
        try {
            return m.invoke(source, args);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception ex) {
                throw ex;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw e;
        }
    }

    // ------------------------------------------------------------------ the cards

    @Override
    public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
        List<AssetCard> cards = new ArrayList<>();
        for (Served s : model.statics().values()) {
            cards.add(card(s, group, issuer, now));
        }
        for (Served s : refresh().values()) {
            cards.add(card(s, group, issuer, now));
        }
        return cards;
    }

    /** Reads the dynamic assets again (CB-B-06): each a descriptor, a name that repeats a static or an earlier one dropped. */
    private Map<String, Served> refresh() {
        if (model.assets() == null) {
            return Map.of();
        }
        Object returned;
        try {
            returned = call(model.instance(), model.assets(), new Object[0]);
        } catch (Exception | Error e) {
            if (logged.add("@Assets|" + e.getClass().getName())) {
                LOG.log(System.Logger.Level.WARNING, "the @Assets method of " + sourceName() + " failed; its dynamic assets are not described", e);
            }
            return dynamic;   // the last description stands until the next refresh succeeds
        }
        Map<String, Served> next = new LinkedHashMap<>();
        for (Object o : Render.elements(returned)) {
            if (!(o instanceof AssetDescriptor d)) {
                warnOnce("@Assets|type", "the @Assets method of " + sourceName() + " returned a " + (o == null ? "null" : o.getClass().getSimpleName())
                        + " among its descriptors; it is skipped");
                continue;
            }
            if (!ASSET_NAME.matcher(d.name()).matches() || model.statics().containsKey(d.name()) || next.containsKey(d.name())) {
                warnOnce("@Assets|name|" + d.name(), "the dynamic asset '" + d.name() + "' of " + sourceName()
                        + " is not a name or repeats another asset's; it is not described");
                continue;
            }
            next.put(d.name(), served(d));
        }
        for (Map.Entry<String, List<Op>> e : model.pendingOperations().entrySet()) {
            Served s = next.get(e.getKey());
            if (s == null) {
                warnOnce("@Assets|op|" + e.getKey(), "operations of " + sourceName() + " name the asset " + e.getKey() + ", which is not described now");
            } else {
                next.put(e.getKey(), s.withOperations(e.getValue()));
            }
        }
        Map<String, Served> fixed = Map.copyOf(next);
        dynamic = fixed;
        return new LinkedHashMap<>(next);
    }

    private static Served served(AssetDescriptor d) {
        Map<String, Op> ops = new LinkedHashMap<>();
        for (AssetDescriptor.Operation o : d.operations()) {
            AssetDescriptor.OperationHandler h = o.handler();
            ops.putIfAbsent(o.name(), new Op(o.name(), o.parameters(), o.required(), false, o.effects(), o.hitl(), h::invoke));
        }
        AssetDescriptor.QueryHandler q = d.query();
        // A dynamic asset answers typed when its descriptor lists results=items; its handler returns an ItemsResult,
        // or rows, which become items under the first schema its conformsTo names (with no digest unless pinned).
        Typing typing = null;
        String results = d.access().getOrDefault(DataQueryEntries.RESULTS, "");
        if (q != null && List.of(results.split(",")).stream().map(String::strip).anyMatch(DataQueryEntries.ITEMS::equals)) {
            List<DataQueryEntries.SchemaRef> named = DataCard.parse(d.access().getOrDefault(DataQueryEntries.CONFORMS_TO, ""));
            typing = new Typing(named.isEmpty() ? new DataQueryEntries.SchemaRef("", "", "") : named.get(0), null, "", null);
        }
        return new Served(d.name(), d.description(), d.uri(), d.shape().isBlank() ? "query:" + d.name() : d.shape(), d.freshness(), d.ttl(), d.cost(),
                d.parameters(), d.required(), d.open(), d.maxRows(), q == null ? null : q::query, java.util.Collections.unmodifiableMap(ops), d.access(), d.omitted(),
                typing);
    }

    private AssetCard card(Served s, GroupId group, PeerId issuer, Instant now) {
        AssetDeclaration.Source source = model.source();
        Map<String, String> cost = new TreeMap<>();
        cost.put("source", source.name());
        cost.putAll(s.cost());
        Map<String, String> access = new TreeMap<>();
        access.put("mode", s.query() == null ? "invoke" : s.operations().isEmpty() ? "read-only" : "read-invoke");
        if (s.query() != null) {
            access.put("query", QUERY_CAPABILITY);
            if (!s.open()) {
                List<String> listed = new ArrayList<>(s.parameters());
                listed.add(LIMIT);
                access.put("parameters", String.join(",", listed));
                access.put("required", String.join(",", s.parameters().stream().filter(s.required()::contains).toList()));
            }
            if (s.typing() != null) {
                // the data card (D23): results=items, and the schema its items conform to when known before a query
                DataCard.declare(access, s.typing().named() == null ? List.of() : List.of(s.typing().named()));
            }
        }
        if (!s.operations().isEmpty()) {
            access.put(AssetInvocations.INVOKE_OPS, String.join(",", s.operations().keySet()));
            for (Op o : s.operations().values()) {
                if (!o.hitl().isBlank()) {
                    access.put("hitl." + o.name(), o.hitl());
                }
                if (!o.effects().isBlank()) {
                    access.put("effects." + o.name(), o.effects());
                }
            }
        }
        access.putAll(s.access());
        s.omitted().forEach(access::remove);
        Duration freshness = s.freshness() == null ? source.freshness() : s.freshness();
        Duration ttl = s.ttl() == null ? source.ttl() : s.ttl();
        String uri = s.uri().isBlank() ? source.name() + "#" + s.name() : s.uri();
        return new AssetCard("aspace://" + group.value() + "/asset/" + issuer.value() + "/" + s.name(), issuer, group, now, ttl,
                s.name(), uri, s.description(), s.shape(), freshness.toString(), cost, access);
    }

    /** The asset by name: a static one, else a dynamic one as last described, read again once when it is not there. */
    private Served asset(String name) {
        Served s = model.statics().get(name);
        if (s != null) {
            return s;
        }
        s = dynamic.get(name);
        if (s == null && model.assets() != null) {
            s = refresh().get(name);
        }
        return s;
    }

    // ------------------------------------------------------------------ requests

    /** A query's answer as the method returned it, and the capped limit. */
    private record Ran(Object returned, int limit) {
    }

    /** Checks a query against the asset's declaration and runs it. */
    private static Ran run(Served s, Map<String, String> parameters) throws Exception {
        Map<String, String> given = parameters == null ? Map.of() : parameters;
        int limit = s.maxRows();
        Map<String, String> rest = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : given.entrySet()) {
            if (LIMIT.equalsIgnoreCase(e.getKey())) {
                try {
                    limit = (int) Math.min(s.maxRows(), Math.max(1L, Long.parseLong(e.getValue().strip())));
                } catch (NumberFormatException | NullPointerException bad) {
                    throw new Refusal("invalid", "limit must be a number");
                }
            } else {
                rest.put(e.getKey(), e.getValue());
            }
        }
        Map<String, String> checked = check("the asset " + s.name(), s.parameters(), s.required(), s.open(), rest);
        return new Ran(s.query().run(checked, limit), limit);
    }

    @Override
    public QueryResult query(String assetName, Map<String, String> parameters) {
        Served s = asset(assetName);
        if (s == null || s.query() == null) {
            return QueryResult.failed("unknown asset " + assetName);
        }
        try {
            Ran ran = run(s, parameters);
            return QueryResult.of(Render.rows(ran.returned(), ran.limit()));
        } catch (Refusal r) {
            return QueryResult.failed(r.getMessage());
        } catch (IllegalArgumentException e) {
            return QueryResult.failed(e.getMessage() == null ? "the asset " + s.name() + " refused the query" : e.getMessage());
        } catch (Exception | Error e) {
            failedOnce(s.name(), e);
            return QueryResult.failed("the asset " + s.name() + " failed: " + message(e));
        }
    }

    /**
     * Answers a typed asset with items (SPEC §6.1a), checked against the declaration as {@link #query} checks. An asset
     * that is not typed answers {@code null}, so the runtime writes text rows. A refusal carries its code:
     * {@code unknown-parameter} for a parameter the asset does not take, {@code invalid} for a missing or malformed one
     * or a refusal of the method, {@code unavailable} when the method fails.
     */
    @Override
    public ItemsResult queryItems(String assetName, Map<String, String> parameters) {
        Served s = asset(assetName);
        if (s == null || s.query() == null || s.typing() == null) {
            return null;
        }
        Typing typing = s.typing();
        try {
            Ran ran = run(s, parameters);
            if (ran.returned() instanceof ItemsResult typed) {
                return typed.items().size() <= ran.limit() ? typed : new ItemsResult(typed.schema(),
                        typed.items().subList(0, ran.limit()), typed.page(), typed.asOf(), typed.error(), typed.errorCode());
            }
            return ItemsResult.of(typing.ref(), Render.items(ran.returned(), ran.limit(), typing.key()), null, null);
        } catch (Refusal r) {
            return ItemsResult.failed(typing.ref(), r.code, r.getMessage());
        } catch (IllegalArgumentException e) {
            return ItemsResult.failed(typing.ref(), "invalid",
                    e.getMessage() == null ? "the asset " + s.name() + " refused the query" : e.getMessage());
        } catch (Exception | Error e) {
            failedOnce(s.name(), e);
            return ItemsResult.failed(typing.ref(), "unavailable", "the asset " + s.name() + " failed: " + message(e));
        }
    }

    /**
     * The schemas of the typed static assets whose document the binder derived (D23): a connector host publishes and
     * answers a schema card for each ({@link SchemaCards.Server}), so the provider writes no schema code of its own.
     *
     * @return one schema per typed static asset with a derived document
     */
    @Override
    public List<SchemaCards.Schema> schemas() {
        List<SchemaCards.Schema> out = new ArrayList<>();
        for (Served s : model.statics().values()) {
            Typing typing = s.typing();
            if (typing == null || typing.document() == null) {
                continue;
            }
            out.add(new SchemaCards.Schema(s.name(), typing.ref(), typing.document(),
                    typing.key().isEmpty() ? List.of() : List.of(typing.key()), "The items of " + s.name()));
        }
        return out;
    }

    @Override
    public InvokeResult invoke(String assetName, String operation, Map<String, String> params, String invocationId) {
        return invoke(assetName, operation, params, invocationId, null);
    }

    @Override
    public InvokeResult invoke(String assetName, String operation, Map<String, String> params, String invocationId, PeerId requester) {
        Served s = asset(assetName);
        if (s == null) {
            return InvokeResult.failed("unknown-operation", "provider", "no asset named " + assetName);
        }
        Op op = s.operations().get(operation);
        if (op == null) {   // CB-B-05: before any method is looked up
            return InvokeResult.failed("unknown-operation", AssetInvocations.INVOKE_OPS, operation + " is not an operation of " + assetName);
        }
        try {
            Map<String, String> checked = check("the operation " + operation + " of " + assetName, op.parameters(), op.required(), op.open(),
                    params == null ? Map.of() : params);
            return Render.invokeResult(op.run().run(checked, invocationId, requester));
        } catch (Refusal r) {
            return InvokeResult.failed("bad-params", assetName, r.getMessage());
        } catch (IllegalArgumentException e) {
            return InvokeResult.failed("bad-params", assetName, e.getMessage() == null ? operation + " refused its parameters" : e.getMessage());
        } catch (Exception | Error e) {
            failedOnce(assetName + "/" + operation, e);
            return InvokeResult.failed("target-error", assetName, "the operation " + operation + " of " + assetName + " failed: " + message(e));
        }
    }

    /**
     * The request's parameters by their declared names (matched without regard to case, as the JDBC connector matches),
     * refused when a required one is missing or an undeclared one is given (CB-B-02); a declaration that takes any
     * parameter passes the rest through as given.
     */
    static Map<String, String> check(String what, List<String> declared, Set<String> required, boolean open, Map<String, String> given) {
        Map<String, String> out = new LinkedHashMap<>();
        Map<String, String> byLower = new LinkedHashMap<>();
        declared.forEach(n -> byLower.put(n.toLowerCase(Locale.ROOT), n));
        for (Map.Entry<String, String> e : given.entrySet()) {
            String name = byLower.get(e.getKey().toLowerCase(Locale.ROOT));
            if (name != null) {
                if (e.getValue() != null) {
                    out.put(name, e.getValue());
                }
            } else if (open) {
                if (e.getValue() != null) {
                    out.put(e.getKey(), e.getValue());
                }
            } else {
                throw new Refusal("unknown-parameter", what + " takes no parameter " + clip(e.getKey()) + " (it takes " + takes(declared) + ")");
            }
        }
        for (String r : declared) {
            if (required.contains(r) && !out.containsKey(r)) {
                throw new Refusal(what + " needs the parameter " + r + " (it takes " + takes(declared) + ")");
            }
        }
        return out;
    }

    private static String takes(List<String> declared) {
        return declared.isEmpty() ? "none" : String.join(", ", declared);
    }

    /** A name the requester sent, cut to a readable length. */
    private static String clip(String name) {
        return name.length() <= 64 ? name : name.substring(0, 64) + "...";
    }

    private static String message(Throwable e) {
        return e.getMessage() == null || e.getMessage().isBlank() ? e.getClass().getSimpleName() : e.getMessage();
    }

    private void failedOnce(String what, Throwable e) {
        if (logged.add(what + "|" + e.getClass().getName())) {
            LOG.log(System.Logger.Level.WARNING, "the declared connector " + sourceName() + ": " + what + " failed", e);
        }
    }

    private void warnOnce(String key, String text) {
        if (logged.add(key)) {
            LOG.log(System.Logger.Level.WARNING, text);
        }
    }

    // ------------------------------------------------------------------ changes

    /** The provider of a source that declares a change feed (CB-B-01). */
    static final class Materializing extends DeclaredAssetProvider implements MaterializingAssetProvider {

        private final Model model;

        Materializing(Model model) {
            super(model);
            this.model = model;
        }

        @Override
        public AutoCloseable materialize(Consumer<Change> sink) {
            try {
                Object handle = call(model.instance(), model.changes(), new Object[]{sink});
                return handle == null ? () -> { } : (AutoCloseable) handle;
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new IllegalStateException("the change feed of " + sourceName() + " did not start: " + e.getMessage(), e);
            }
        }
    }

    // ------------------------------------------------------------------ derived schemas

    /**
     * The JSON Schema 2020-12 document of a typed query's items, derived from the element type its method declares
     * (SPEC §6.1a, the value rules): a record's components or a bean's getters as properties, each typed as
     * {@link TypedValues} writes it. A primitive component is required, since it is never null. An element type the
     * binder cannot see (a map, {@code Object}, an {@link DataQueryEntries.Item}) gives an object with no properties.
     */
    static final class Derive {

        private static final String DRAFT = "https://json-schema.org/draft/2020-12/schema";

        private Derive() {
        }

        /** The element type of a method's declared return: a collection's, stream's, optional's or array's element. */
        static Type element(Type returned) {
            if (returned instanceof ParameterizedType p && p.getRawType() instanceof Class<?> raw
                    && (Iterable.class.isAssignableFrom(raw) || Stream.class.isAssignableFrom(raw) || raw == Optional.class)) {
                return p.getActualTypeArguments()[0];
            }
            if (returned instanceof Class<?> c && c.isArray()) {
                return c.getComponentType();
            }
            if (returned instanceof java.lang.reflect.GenericArrayType g) {
                return g.getGenericComponentType();
            }
            return returned;
        }

        static Map<String, Object> document(String iri, Type element) {
            Map<String, Object> doc = new LinkedHashMap<>();
            doc.put("$schema", DRAFT);
            doc.put("$id", iri);
            Map<String, Object> body = of(element, new java.util.HashSet<>());
            if ("object".equals(body.get("type"))) {
                doc.putAll(body);
            } else {
                doc.put("type", "object");   // a scalar element is no item; the rows refuse it at query time
            }
            return doc;
        }

        private static Map<String, Object> of(Type t, Set<Class<?>> seen) {
            if (t instanceof ParameterizedType p && p.getRawType() instanceof Class<?> raw) {
                if (raw == Optional.class) {
                    return of(p.getActualTypeArguments()[0], seen);
                }
                if (Iterable.class.isAssignableFrom(raw)) {
                    return Map.of("type", "array", "items", of(p.getActualTypeArguments()[0], seen));
                }
                return of(raw, seen);
            }
            if (t instanceof java.lang.reflect.GenericArrayType g) {
                return Map.of("type", "array", "items", of(g.getGenericComponentType(), seen));
            }
            if (!(t instanceof Class<?> c)) {
                return Map.of();
            }
            if (c == String.class || c == CharSequence.class || c == UUID.class || c == Character.class || c == char.class) {
                return Map.of("type", "string");
            }
            if (c.isEnum()) {
                return Map.of("type", "string", "enum",
                        java.util.Arrays.stream(c.getEnumConstants()).map(e -> ((Enum<?>) e).name()).toList());
            }
            if (c == int.class || c == Integer.class || c == long.class || c == Long.class || c == short.class || c == Short.class
                    || c == byte.class || c == Byte.class || c == BigInteger.class) {
                return Map.of("type", "integer");
            }
            if (c == double.class || c == Double.class || c == float.class || c == Float.class) {
                return Map.of("type", "number");
            }
            if (c == boolean.class || c == Boolean.class) {
                return Map.of("type", "boolean");
            }
            if (c == BigDecimal.class) {
                return Map.of("type", "string", "format", "decimal");
            }
            if (c == Instant.class || c == java.time.OffsetDateTime.class || c == java.time.ZonedDateTime.class
                    || c == java.util.Date.class) {
                return Map.of("type", "string", "format", "date-time");
            }
            if (c == LocalDate.class) {
                return Map.of("type", "string", "format", "date");
            }
            if (c == java.time.LocalTime.class || c == java.time.OffsetTime.class) {
                return Map.of("type", "string", "format", "time");
            }
            if (c == LocalDateTime.class || c == Duration.class) {
                return Map.of("type", "string");   // no zone is known for a local date-time (TypedValues)
            }
            if (c == byte[].class || c == Object.class || DataQueryEntries.Item.class.isAssignableFrom(c)) {
                return c == byte[].class || c == Object.class ? Map.of() : Map.of("type", "object");
            }
            if (c.isArray()) {
                return Map.of("type", "array", "items", of(c.getComponentType(), seen));
            }
            if (Map.class.isAssignableFrom(c)) {
                return Map.of("type", "object");
            }
            if (Iterable.class.isAssignableFrom(c)) {
                return Map.of("type", "array");
            }
            if (c.getName().startsWith("java.") || c.isPrimitive() || c.isInterface() || !seen.add(c)) {
                return c.getName().startsWith("java.") || c.isPrimitive() ? Map.of() : Map.of("type", "object");
            }
            try {
                Map<String, Object> properties = new LinkedHashMap<>();
                List<String> required = new ArrayList<>();
                if (c.isRecord()) {
                    for (RecordComponent component : c.getRecordComponents()) {
                        properties.put(component.getName(), of(component.getGenericType(), seen));
                        if (component.getType().isPrimitive()) {
                            required.add(component.getName());
                        }
                    }
                } else {
                    for (Method g : Render.getters(c)) {
                        properties.put(Render.propertyName(g), of(g.getGenericReturnType(), seen));
                        if (g.getReturnType().isPrimitive()) {
                            required.add(Render.propertyName(g));
                        }
                    }
                }
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("type", "object");
                out.put("properties", properties);
                if (!required.isEmpty()) {
                    out.put("required", required);
                }
                return out;
            } finally {
                seen.remove(c);
            }
        }
    }

    // ------------------------------------------------------------------ text

    /** A request's text to a declared type (CB-B-03); a value that does not convert is refused naming the parameter and the type. */
    static final class Convert {

        private Convert() {
        }

        static boolean supports(Class<?> t) {
            return t == String.class || t == CharSequence.class || t == Object.class || t.isEnum()
                    || t == int.class || t == Integer.class || t == long.class || t == Long.class || t == double.class || t == Double.class
                    || t == float.class || t == Float.class || t == short.class || t == Short.class || t == byte.class || t == Byte.class
                    || t == boolean.class || t == Boolean.class || t == BigDecimal.class || t == BigInteger.class
                    || t == Instant.class || t == LocalDate.class || t == LocalDateTime.class || t == Duration.class || t == UUID.class;
        }

        /** The value of an absent optional parameter: null, or a primitive's zero. */
        static Object absent(Class<?> t) {
            if (t == int.class || t == short.class || t == byte.class) {
                return t == int.class ? 0 : t == short.class ? (short) 0 : (byte) 0;
            }
            if (t == long.class) {
                return 0L;
            }
            if (t == double.class || t == float.class) {
                return t == double.class ? 0d : 0f;
            }
            if (t == boolean.class) {
                return false;
            }
            return null;
        }

        @SuppressWarnings({"unchecked", "rawtypes"})
        static Object to(Class<?> t, String text, String name) {
            String s = text.strip();
            try {
                if (t == String.class || t == CharSequence.class || t == Object.class) {
                    return text;
                }
                if (t == int.class || t == Integer.class) {
                    return Integer.parseInt(s);
                }
                if (t == long.class || t == Long.class) {
                    return Long.parseLong(s);
                }
                if (t == double.class || t == Double.class) {
                    return Double.parseDouble(s);
                }
                if (t == float.class || t == Float.class) {
                    return Float.parseFloat(s);
                }
                if (t == short.class || t == Short.class) {
                    return Short.parseShort(s);
                }
                if (t == byte.class || t == Byte.class) {
                    return Byte.parseByte(s);
                }
                if (t == boolean.class || t == Boolean.class) {
                    if (s.equalsIgnoreCase("true") || s.equalsIgnoreCase("false")) {
                        return Boolean.parseBoolean(s);
                    }
                    throw new IllegalArgumentException();
                }
                if (t == BigDecimal.class) {
                    return new BigDecimal(s);
                }
                if (t == BigInteger.class) {
                    return new BigInteger(s);
                }
                if (t == Instant.class) {
                    return Instant.parse(s);
                }
                if (t == LocalDate.class) {
                    return LocalDate.parse(s);
                }
                if (t == LocalDateTime.class) {
                    return LocalDateTime.parse(s);
                }
                if (t == Duration.class) {
                    return Duration.parse(s);
                }
                if (t == UUID.class) {
                    return UUID.fromString(s);
                }
                if (t.isEnum()) {
                    for (Object c : t.getEnumConstants()) {
                        if (((Enum) c).name().equalsIgnoreCase(s)) {
                            return c;
                        }
                    }
                    throw new IllegalArgumentException();
                }
            } catch (RuntimeException e) {
                throw new Refusal("the parameter " + name + " is not " + article(t));
            }
            throw new Refusal("the parameter " + name + " is not " + article(t));
        }

        private static String article(Class<?> t) {
            String n = t.isPrimitive() ? t.getName() : t.getSimpleName();
            if (t.isEnum()) {
                return "one of " + java.util.Arrays.stream(t.getEnumConstants()).map(c -> ((Enum<?>) c).name()).toList();
            }
            return ("aeiouAEIOU".indexOf(n.charAt(0)) >= 0 ? "an " : "a ") + n;
        }
    }

    /** What a method returns, as the wire's text (CB-B-04): rows of maps, records or beans; a result map. */
    static final class Render {

        private Render() {
        }

        /** The rows of a query's answer, at most {@code limit}. */
        static List<Map<String, String>> rows(Object returned, int limit) {
            if (returned instanceof ItemsResult typed) {
                if (typed.error() != null) {
                    throw new Refusal(typed.errorCode().isEmpty() ? "invalid" : typed.errorCode(), typed.error());
                }
                returned = typed.toRows();
            }
            if (returned instanceof QueryResult r) {
                if (r.error() != null) {
                    throw new Refusal(r.error());
                }
                return r.rows().size() <= limit ? r.rows() : List.copyOf(r.rows().subList(0, limit));
            }
            List<Map<String, String>> out = new ArrayList<>();
            for (Object row : rowsOf(returned)) {
                if (out.size() >= limit) {
                    break;
                }
                out.add(row(row));
            }
            return out;
        }

        private static Iterable<?> rowsOf(Object returned) {
            if (returned == null) {
                return List.of();
            }
            if (returned instanceof Optional<?> o) {
                return o.map(List::of).orElse(List.of());
            }
            if (returned instanceof Map<?, ?> || returned.getClass().isRecord() || !(returned instanceof Iterable<?> || returned instanceof Stream<?>
                    || returned.getClass().isArray())) {
                return List.of(returned);   // one row
            }
            return elements(returned);
        }

        /** The elements of a collection, iterable, stream or array. */
        static Iterable<?> elements(Object returned) {
            if (returned == null) {
                return List.of();
            }
            if (returned instanceof Iterable<?> i) {
                return i;
            }
            if (returned instanceof Stream<?> s) {
                try (s) {
                    return s.toList();
                }
            }
            if (returned instanceof Object[] a) {
                return java.util.Arrays.asList(a);
            }
            throw new IllegalStateException("a " + returned.getClass().getSimpleName() + " is not a collection, iterable, stream or array");
        }

        /** One row as text: a map's entries, a record's components, a bean's getters; a null value left out. */
        static Map<String, String> row(Object row) {
            Map<String, String> out = new LinkedHashMap<>();
            fields(row).forEach((k, v) -> put(out, k, v));
            return out;
        }

        /** One row's fields as the method gave them: a map's entries, a record's components, a bean's getters. */
        static Map<String, Object> fields(Object row) {
            if (row == null) {
                throw new IllegalStateException("a row is null");
            }
            Map<String, Object> out = new LinkedHashMap<>();
            if (row instanceof Map<?, ?> m) {
                m.forEach((k, v) -> out.put(String.valueOf(k), v));
                return out;
            }
            Class<?> type = row.getClass();
            if (scalar(row)) {
                throw new IllegalStateException("a row is a map, record or bean, not a " + type.getSimpleName());
            }
            try {
                if (type.isRecord()) {
                    for (RecordComponent c : type.getRecordComponents()) {
                        Method a = c.getAccessor();
                        a.trySetAccessible();
                        out.put(c.getName(), a.invoke(row));
                    }
                    return out;
                }
                for (Method g : getters(type)) {
                    g.trySetAccessible();
                    out.put(propertyName(g), g.invoke(row));
                }
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException("a row of " + type.getSimpleName() + " could not be read: " + e.getMessage(), e);
            }
            return out;
        }

        /** A getter's property name: {@code getOwner} and {@code isActive} read as {@code owner} and {@code active}. */
        static String propertyName(Method g) {
            String n = g.getName();
            String name = n.startsWith("is") ? n.substring(2) : n.substring(3);
            return Character.toLowerCase(name.charAt(0)) + name.substring(1);
        }

        /**
         * The items of a typed query's answer, at most {@code limit} (SPEC §6.1a): each map, record or bean is one item
         * whose values keep their types under the value rules; an {@link DataQueryEntries.Item} is kept as is.
         */
        static List<DataQueryEntries.Item> items(Object returned, int limit, String key) {
            if (returned instanceof QueryResult r && r.error() != null) {
                throw new Refusal(r.error());
            }
            Iterable<?> rows = returned instanceof QueryResult r ? r.rows() : rowsOf(returned);
            List<DataQueryEntries.Item> out = new ArrayList<>();
            int position = 0;
            for (Object row : rows) {
                if (out.size() >= limit) {
                    break;
                }
                position++;
                if (row instanceof DataQueryEntries.Item item) {
                    out.add(item);
                    continue;
                }
                Map<String, Object> value = new LinkedHashMap<>();
                fields(row).forEach((k, v) -> value.put(k, v instanceof Optional<?> o ? o.orElse(null) : v));
                out.add(new DataQueryEntries.Item(keyOf(value, key, position), "", null, false, value));
            }
            return out;
        }

        /** An item's key: the named field, else {@code key}, else {@code id}, else its position. */
        private static String keyOf(Map<String, Object> value, String key, int position) {
            String field = !key.isEmpty() ? key : value.get("key") != null ? "key" : value.get("id") != null ? "id" : null;
            String text = field == null ? null : text(value.get(field));
            return text == null ? Integer.toString(position) : text;
        }

        private static final Map<Class<?>, List<Method>> GETTERS = new ConcurrentHashMap<>();

        private static List<Method> getters(Class<?> type) {
            return GETTERS.computeIfAbsent(type, t -> {
                List<Method> out = new ArrayList<>();
                for (Method m : t.getMethods()) {
                    String n = m.getName();
                    boolean get = n.startsWith("get") && n.length() > 3 && m.getReturnType() != void.class;
                    boolean is = n.startsWith("is") && n.length() > 2 && (m.getReturnType() == boolean.class || m.getReturnType() == Boolean.class);
                    if ((get || is) && m.getParameterCount() == 0 && !Modifier.isStatic(m.getModifiers()) && m.getDeclaringClass() != Object.class) {
                        out.add(m);
                    }
                }
                out.sort(java.util.Comparator.comparing(Method::getName));
                return List.copyOf(out);
            });
        }

        private static void put(Map<String, String> out, String key, Object value) {
            String text = text(value);
            if (text != null) {
                out.put(key, text);
            }
        }

        private static boolean scalar(Object v) {
            return v instanceof CharSequence || v instanceof Number || v instanceof Boolean || v instanceof Character || v instanceof Enum<?>
                    || v instanceof java.time.temporal.TemporalAccessor || v instanceof Duration || v instanceof UUID;
        }

        /** A value as the text the wire carries, or null for none. */
        static String text(Object v) {
            if (v == null) {
                return null;
            }
            if (v instanceof Optional<?> o) {
                return o.map(Render::text).orElse(null);
            }
            if (v instanceof BigDecimal d) {
                return d.toPlainString();
            }
            if (v instanceof Enum<?> e) {
                return e.name();
            }
            if (v instanceof byte[] b) {
                return java.util.Base64.getEncoder().encodeToString(b);
            }
            return v.toString();
        }

        /** An operation's answer as an {@link InvokeResult}: as returned, a map, record or bean as text, a scalar as {@code result}, none as empty. */
        static InvokeResult invokeResult(Object returned) {
            if (returned instanceof InvokeResult r) {
                return r;
            }
            if (returned == null) {
                return InvokeResult.of(Map.of());
            }
            if (scalar(returned)) {
                return InvokeResult.of(Map.of("result", text(returned)));
            }
            return InvokeResult.of(row(returned));
        }
    }
}
