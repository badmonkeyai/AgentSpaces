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
import ai.badmonkey.agentspaces.common.codec.Multibase;
import ai.badmonkey.agentspaces.common.crypto.Digests;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The {@code aspace:cap/data-query} entry types (spec §6.1a): agents write
 * {@link DataQuery} entries, connectors take them and complete with
 * {@link DataResult} entries, and the space gives both sides retries,
 * observability, and decoupling for free. The canonical query hash is the key
 * to the economics (ENTERPRISE §3): identical queries share one hash, so one
 * result under its freshness lease serves every asker in the window, and the
 * source system sees one execution instead of one per agent per poll.
 *
 * <p>Typed results (SPEC §6.1a): an asker that names
 * {@link #ITEMS} in {@link DataQuery#accepts()} gets {@link Item}s whose values
 * keep their types, named by a {@link SchemaRef} to a schema card
 * ({@link SchemaCard}, resolved by {@link SchemaCards}) that the asset's {@link DataCard} lists; an asker that names nothing gets today's text rows under
 * today's hash. The new fields are real record components: an old reader
 * decodes the records leniently and ignores them, and a new reader of an old
 * record finds them empty.
 */
public final class DataQueryEntries {

    /** The result form of typed items, the value an asker names in {@link DataQuery#accepts()}. */
    public static final String ITEMS = "items";

    /**
     * The prefix of an {@code accepts} entry that names the schema an asker wants its items in (SPEC §6.1a,
     * srad/a2ui-remix.md §6.3.6 L4): {@code schema:<iri>@<version>}, one of the schemas the data card lists in
     * {@code conformsTo}. With none, a provider answers in the first schema of its {@code conformsTo}.
     */
    public static final String SCHEMA_ACCEPT = "schema:";

    /** The {@code errorCode} of a provider that cannot answer in the schema the asker named in {@code accepts}. */
    public static final String UNKNOWN_SCHEMA = "unknown-schema";

    /**
     * The {@code accepts} entry that names a schema: {@code schema:<iri>@<version>}.
     *
     * @param schema the schema (its digest is not part of the entry)
     * @return the entry
     */
    public static String acceptSchema(SchemaRef schema) {
        Objects.requireNonNull(schema, "schema");
        return SCHEMA_ACCEPT + schema.iri() + "@" + schema.version();
    }

    /**
     * The AssetCard {@code access} key that lists, as a comma list, the result forms the asset's
     * provider answers beyond text rows ({@code items}). An asker sends {@code accepts} only to a card
     * that lists the form, so a provider that predates typed results never sees a query it would
     * refuse by its hash (SPEC §6.1a).
     */
    public static final String RESULTS = "results";

    /**
     * The AssetCard {@code access} key of a data card (D23) that lists the schemas an asset's data conforms to, as a comma
     * list of {@code <iri>@<version>}, each optionally pinned as {@code <iri>@<version>#<digest>}; zero or more. The name
     * follows DCAT's {@code dct:conformsTo}. Each names a schema card a reader resolves (SPEC §6.1a), so a binding finds
     * the asset by its schema whatever shape its card keeps. {@link DataCard} reads and writes it.
     */
    public static final String CONFORMS_TO = "conformsTo";

    /** The {@link AssetChange#op()} of a change that writes or replaces an item. */
    public static final String UPSERT = "upsert";

    /** The {@link AssetChange#op()} of a change that deletes an item (its item is a tombstone). */
    public static final String DELETE = "delete";

    /**
     * One query awaiting a connector.
     *
     * @param queryHash  the canonical hash of (asset, parameters, accepts)
     * @param asset      the asset name from the card
     * @param parameters the query parameters
     * @param requester  the asking agent, for the audit trail
     * @param accepts    the result forms the asker reads beyond text rows, such as
     *                   {@code ["items"]}; empty asks for text rows under today's hash
     */
    public record DataQuery(String queryHash, String asset,
                            Map<String, String> parameters, String requester,
                            List<String> accepts) {

        public DataQuery {
            accepts = accepts == null ? List.of() : List.copyOf(accepts);
        }

        /** A query for text rows, the form before typed results. */
        public DataQuery(String queryHash, String asset, Map<String, String> parameters, String requester) {
            this(queryHash, asset, parameters, requester, List.of());
        }

        /** Whether the asker reads typed items. */
        public boolean acceptsItems() {
            return accepts.contains(ITEMS);
        }

        /**
         * The schema the asker named in {@code accepts} as {@code schema:<iri>@<version>} (L4), with no digest; empty
         * when it named none. The IRI may hold {@code @}: the version follows the last one.
         *
         * @return the named schema
         * @throws IllegalArgumentException when {@code accepts} names two schemas, or one with no version
         */
        public java.util.Optional<SchemaRef> acceptedSchema() {
            SchemaRef found = null;
            for (String entry : accepts) {
                if (entry == null || !entry.strip().startsWith(SCHEMA_ACCEPT)) {
                    continue;
                }
                String named = entry.strip().substring(SCHEMA_ACCEPT.length());
                int at = named.lastIndexOf('@');
                if (at <= 0 || at == named.length() - 1) {
                    throw new IllegalArgumentException("accepts names " + entry + ", which is not schema:<iri>@<version>");
                }
                if (found != null) {
                    throw new IllegalArgumentException("accepts names two schemas; an asker names at most one");
                }
                found = new SchemaRef(named.substring(0, at), named.substring(at + 1), "");
            }
            return java.util.Optional.ofNullable(found);
        }
    }

    /**
     * One answered query, leased for its freshness window.
     *
     * @param queryHash the canonical hash the result answers
     * @param asset     the asset name
     * @param rows      result rows, column name to value; written only for an asker
     *                  that accepts no other form, empty otherwise
     * @param error     an error message when the query failed
     * @param servedBy  the connector that executed against the source
     * @param schema    the schema the items follow; {@code null} with text rows
     * @param items     the typed items, for an asker that accepts {@code items}
     * @param page      the keyset paging of the items; {@code null} when the provider
     *                  pages nothing
     * @param asOf      the source time the result reflects; {@code null} when unknown
     * @param errorCode a code for the failure ({@code unknown-parameter},
     *                  {@code invalid-filter}, {@code invalid}, {@code stale-revision},
     *                  {@code too-large}, {@code unknown-schema} (the asker named a schema in
     *                  {@code accepts} the provider cannot answer in), ...); empty when none
     */
    public record DataResult(String queryHash, String asset,
                             List<Map<String, String>> rows, String error,
                             String servedBy,
                             SchemaRef schema, List<Item> items, Page page,
                             Instant asOf, String errorCode) {

        public DataResult {
            items = items == null ? List.of() : List.copyOf(items);
            errorCode = errorCode == null ? "" : errorCode;
        }

        /** A text-row result, the form before typed results. */
        public DataResult(String queryHash, String asset, List<Map<String, String>> rows, String error,
                          String servedBy) {
            this(queryHash, asset, rows, error, servedBy, null, List.of(), null, null, "");
        }

        /** Whether the result carries typed items (it may carry none when the query matched nothing). */
        public boolean typed() {
            return schema != null;
        }
    }

    /**
     * The schema a typed value follows, named by its schema card (SPEC §6.1a): the schema's IRI, its
     * version, and the digest of its canonical JSON Schema document.
     *
     * @param iri     the schema IRI
     * @param version the schema's version, or the first 12 hex digits of the digest
     * @param digest  {@code sha256:} and the hex SHA-256 of the canonical document's
     *                canonical-JSON bytes
     */
    public record SchemaRef(String iri, String version, String digest) {

        public SchemaRef {
            iri = iri == null ? "" : iri;
            version = version == null ? "" : version;
            digest = digest == null ? "" : digest;
        }

        /** The schema card's shape, {@code schema:<iri>@<version>}. */
        public String shape() {
            return SchemaCard.SHAPE_PREFIX + iri + "@" + version;
        }
    }

    /**
     * One typed item (SPEC §6.1a): a record's key, revision, time, tombstone flag,
     * and its value, whose fields keep their types under the value rules of {@link TypedValues}.
     *
     * @param key     the item's key within the asset
     * @param rev     the item's revision, empty when the source keeps none
     * @param at      when the source last changed the item; {@code null} when unknown
     * @param deleted whether the item is a tombstone
     * @param value   the item's fields; a null field is left out
     */
    public record Item(String key, String rev, Instant at, boolean deleted, Map<String, Object> value) {

        public Item {
            key = key == null ? "" : key;
            rev = rev == null ? "" : rev;
            value = value == null ? Map.of() : TypedValues.normalize(value);
        }

        /** A live item with no revision or time. */
        public static Item of(String key, Map<String, Object> value) {
            return new Item(key, "", null, false, value);
        }

        /** The tombstone of a deleted item. */
        public static Item tombstone(String key, String rev, Instant at) {
            return new Item(key, rev, at, true, Map.of());
        }

        /**
         * The value as a Java type, such as a record whose components name the fields: dates from
         * their RFC 3339 text, decimals from their text, nested maps into nested records. Fields the
         * type does not name are ignored.
         *
         * @param type the type to read the value as
         * @param <T>  the type
         * @return the value as {@code type}
         */
        public <T> T as(Class<T> type) {
            CborCodec codec = CborCodec.defaultCodec();
            return codec.fromDocument(codec.toBytes(value), type);
        }

        /** The value as a text row, under the value rules (numbers and booleans as text, nested values as JSON). */
        public Map<String, String> row() {
            return TypedValues.toRow(value);
        }
    }

    /**
     * The keyset paging of a typed result.
     *
     * @param after the keyset of the last item, which the next query passes as {@code after};
     *              empty when the provider gives none
     * @param more  whether more items follow
     * @param total the number of matching items, or {@code null} when not counted
     */
    public record Page(String after, boolean more, Long total) {

        public Page {
            after = after == null ? "" : after;
        }
    }

    /**
     * One change a materializing provider pushed (spec §6.1a), leased for the
     * asset's freshness window so the lease is the retention policy. Subscribe
     * with {@code Template.of(AssetChange.class).where("asset", eq(name))} for
     * complex event processing over the source's events.
     *
     * @param asset     the asset name from its card
     * @param key       the changed record's key within the asset
     * @param row       the changed record; column name to value
     * @param servedBy  the connector that materialized the change
     * @param schema    the schema the item follows; {@code null} for a text-only change
     * @param item      the changed record as a typed item, a tombstone for a delete;
     *                  {@code null} for a text-only change
     * @param op        {@code upsert} or {@code delete}; empty for a text-only change
     */
    public record AssetChange(String asset, String key, Map<String, String> row,
                              String servedBy, SchemaRef schema, Item item, String op) {

        public AssetChange {
            op = op == null ? "" : op;
        }

        /** A text-only change, the form before typed results. */
        public AssetChange(String asset, String key, Map<String, String> row, String servedBy) {
            this(asset, key, row, servedBy, null, null, "");
        }
    }

    private DataQueryEntries() {
    }

    /**
     * The canonical query hash: multibase(sha-256) over the asset name and the
     * parameters in sorted key order, so parameter ordering never splits the
     * cache.
     *
     * @param asset      the asset name
     * @param parameters the query parameters
     * @return the canonical hash
     */
    public static String canonicalHash(String asset, Map<String, String> parameters) {
        return Multibase.base58btc(Digests.sha256(
                canonicalText(asset, parameters).getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * The canonical query hash with the asker's result forms (SPEC §6.1a): with no
     * forms, exactly {@link #canonicalHash(String, Map)}; otherwise the same text followed by a line
     * feed, {@code accepts=}, and the distinct forms in sorted order joined by commas, so askers that
     * read different forms never share a result.
     *
     * @param asset      the asset name
     * @param parameters the query parameters
     * @param accepts    the result forms the asker reads; empty or {@code null} for text rows
     * @return the canonical hash
     */
    public static String canonicalHash(String asset, Map<String, String> parameters, List<String> accepts) {
        List<String> forms = canonicalAccepts(accepts);
        if (forms.isEmpty()) {
            return canonicalHash(asset, parameters);
        }
        String canonical = canonicalText(asset, parameters) + "\naccepts=" + String.join(",", forms);
        return Multibase.base58btc(Digests.sha256(canonical.getBytes(StandardCharsets.UTF_8)));
    }

    /** The canonical hash of a query, recomputed from its fields. */
    public static String canonicalHash(DataQuery query) {
        Objects.requireNonNull(query, "query");
        return canonicalHash(query.asset(), query.parameters(), query.accepts());
    }

    /** The distinct, non-blank forms in sorted order: the part of {@code accepts} the hash covers. */
    static List<String> canonicalAccepts(List<String> accepts) {
        if (accepts == null || accepts.isEmpty()) {
            return List.of();
        }
        TreeSet<String> forms = new TreeSet<>();
        for (String form : accepts) {
            if (form != null && !form.isBlank()) {
                forms.add(form.trim());
            }
        }
        return List.copyOf(forms);
    }

    private static String canonicalText(String asset, Map<String, String> parameters) {
        StringBuilder canonical = new StringBuilder(asset);
        new TreeMap<>(parameters).forEach((key, value) ->
                canonical.append('|').append(key).append('=').append(value));
        return canonical.toString();
    }
}
