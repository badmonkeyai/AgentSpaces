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
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * A schema card (SPEC §6.1a, srad/a2ui-remix.md §6.3.5, D23): the view of a schema asset's AssetCard, shape
 * {@code schema:<iri>@<version>}, which names the schema by the digest of its canonical document (JSON Schema 2020-12, or
 * since release 2 another canonical form named in {@code access.form}, {@link SchemaForms}) and serves the document by query ({@code access.query}, a {@code DataQuery} with an optional {@code format}), as a bundle
 * on the content swarm ({@code access.root}), or both. It is a profile of the AssetCard's open {@code access} map, not
 * an advertisement of its own. Its id carries its issuer ({@code aspace://<group>/asset/schema.<name>@<version>~<issuer>}),
 * so two publishers of one schema are two assets; cards of one IRI, version and digest are interchangeable.
 * {@link SchemaCards} resolves and verifies them; {@link DataCard}s name them in {@code conformsTo}.
 *
 * @param card       the AssetCard
 * @param iri        the schema IRI
 * @param version    the schema version
 * @param digest     {@code sha256:} and the hex SHA-256 of the canonical document's canonical bytes
 * @param form       the canonical form's media type
 * @param renderings the forms it serves, the canonical one first
 * @param query      the capability its documents are queried through, empty when it serves none by query
 * @param parameters the query's parameters ({@code format})
 * @param root       the bundle's content root, empty when it has none
 * @param size       the bundle's size in bytes, 0 without one
 * @param identity   the key fields
 */
public record SchemaCard(AssetCard card, String iri, String version, String digest, String form, List<String> renderings,
                         String query, List<String> parameters, String root, long size, List<String> identity) {

    /** The prefix of a schema card's shape: {@code schema:<iri>@<version>}. */
    public static final String SHAPE_PREFIX = "schema:";
    /** The {@code access.kind} of a schema card. */
    public static final String KIND = "schema";
    /** The canonical form's media type, JSON Schema 2020-12. */
    public static final String CANONICAL = "application/schema+json";
    /** The JSON-LD rendering's media type. */
    public static final String JSON_LD = "application/ld+json";
    /** The Malli rendering's media type, the EDN schema of Clojure programs (D24). */
    public static final String MALLI = "application/edn;profile=malli";
    /** EDN data's media type, one map per line on an export stream (D24, {@code format=edn}). */
    public static final String EDN = "application/edn";
    /** The RDF/OWL with SHACL rendering's media type. */
    public static final String TURTLE = "text/turtle";
    /** The Java rendering's name. */
    public static final String JAVA = "java";
    /** The TypeScript rendering's name. */
    public static final String TYPESCRIPT = "typescript";
    /** The XML Schema rendering's name. */
    public static final String XSD = "xsd";
    /** The Avro form's media type; canonical as the Avro Parsing Canonical Form with logical types kept (release 2, L10). */
    public static final String AVRO = "application/vnd.apache.avro+json";
    /** The Iceberg schema form's media type; canonical as canonical JSON (release 2). */
    public static final String ICEBERG = "application/vnd.apache.iceberg.schema+json";
    /** The CSVW metadata form's media type; canonical as canonical JSON (release 2). */
    public static final String CSVW = "application/csvm+json";
    /** The Parquet message type form's media type; canonical as the parsed and re-printed message type (release 2). */
    public static final String PARQUET = "application/vnd.apache.parquet.schema";

    /** The {@code access} keys of a schema card (SPEC §6.1a). */
    public static final String ACCESS_KIND = "kind";
    public static final String ACCESS_IRI = "iri";
    public static final String ACCESS_VERSION = "version";
    public static final String ACCESS_FORM = "form";
    public static final String ACCESS_DIGEST = "digest";
    public static final String ACCESS_QUERY = "query";
    public static final String ACCESS_PARAMETERS = "parameters";
    public static final String ACCESS_ROOT = "root";
    public static final String ACCESS_SIZE = "size";
    public static final String ACCESS_RENDERINGS = "renderings";
    public static final String ACCESS_IDENTITY = "identity";
    public static final String ACCESS_EXTENDS = "extends";
    public static final String ACCESS_SUPERSEDES = "supersedes";

    /** The query parameter that names a rendering; the canonical form when absent. */
    public static final String FORMAT = "format";
    /** The capability a schema card's documents are queried through. */
    public static final String QUERY_CAPABILITY = "aspace:cap/data-query";
    /** A schema card's freshness: long, since a version never changes. */
    public static final String FRESHNESS = "P30D";

    public SchemaCard {
        Objects.requireNonNull(card, "card");
        renderings = renderings == null ? List.of() : List.copyOf(renderings);
        parameters = parameters == null ? List.of() : List.copyOf(parameters);
        identity = identity == null ? List.of() : List.copyOf(identity);
    }

    /**
     * The schema card view of an AssetCard: one whose {@code access.kind} is {@code schema} and whose shape is
     * {@code schema:<iri>@<version>}; empty for any other card.
     *
     * @param card the AssetCard
     * @return the view, or empty
     */
    public static Optional<SchemaCard> of(AssetCard card) {
        if (card == null || !KIND.equals(card.access().get(ACCESS_KIND)) || card.shape() == null
                || !card.shape().startsWith(SHAPE_PREFIX)) {
            return Optional.empty();
        }
        Map<String, String> a = card.access();
        long size;
        try {
            size = Long.parseLong(a.getOrDefault(ACCESS_SIZE, "0").strip());
        } catch (NumberFormatException e) {
            size = 0;
        }
        return Optional.of(new SchemaCard(card, a.getOrDefault(ACCESS_IRI, ""), a.getOrDefault(ACCESS_VERSION, ""),
                a.getOrDefault(ACCESS_DIGEST, ""), a.getOrDefault(ACCESS_FORM, CANONICAL), list(a.get(ACCESS_RENDERINGS)),
                a.getOrDefault(ACCESS_QUERY, ""), list(a.get(ACCESS_PARAMETERS)), a.getOrDefault(ACCESS_ROOT, ""), size,
                list(a.get(ACCESS_IDENTITY))));
    }

    private static List<String> list(String text) {
        List<String> out = new ArrayList<>();
        if (text != null) {
            // a media type may carry parameters after ';' but never a ',': the lists split on commas
            for (String s : text.split(",")) {
                if (!s.isBlank()) {
                    out.add(s.strip());
                }
            }
        }
        return out;
    }

    /** The schema it names. */
    public SchemaRef ref() {
        return new SchemaRef(iri, version, digest);
    }

    /** Whether it serves its documents by query. */
    public boolean servedByQuery() {
        return !query.isBlank();
    }

    /** Whether it holds a bundle on the content swarm. */
    public boolean bundled() {
        return !root.isBlank();
    }

    /**
     * A schema card's asset name: {@code schema.<name>@<version>~<issuer>}. The publisher is part of the name, so a query
     * to the card reaches its issuer alone, and a new version is a new asset whose answers never mix with the old one's.
     *
     * @param name    the type's short name
     * @param version the schema version
     * @param issuer  the publishing peer
     * @return the asset name
     */
    public static String asset(String name, String version, PeerId issuer) {
        return "schema." + name + "@" + version + "~" + issuer.value();
    }

    /**
     * A schema card that serves its documents from a bundle only (no {@code access.query}).
     *
     * @see #card(GroupId, PeerId, Instant, Duration, String, String, SchemaRef, String, long, List, List, boolean, Map)
     */
    public static AssetCard card(GroupId group, PeerId issuer, Instant now, Duration ttl, String name,
                                 String description, SchemaRef ref, String root, long size,
                                 List<String> renderings, List<String> identity, Map<String, String> extras) {
        return card(group, issuer, now, ttl, name, description, ref, root, size, renderings, identity, false, extras);
    }

    /**
     * A schema card (SPEC §6.1a): id {@code aspace://<group>/asset/schema.<name>@<version>~<issuer>}, shape
     * {@code schema:<iri>@<version>}, canonical form JSON Schema 2020-12.
     *
     * @param group       the group
     * @param issuer      the publishing peer
     * @param now         the issue instant
     * @param ttl         the card's time to live
     * @param name        the type's short name
     * @param description what the type is
     * @param ref         the schema's IRI, version and digest
     * @param root        the bundle's content root, or empty when the publisher puts none on a swarm (then {@code query} must
     *                    be true)
     * @param size        the bundle's size in bytes
     * @param renderings  the forms the card serves, the canonical one first
     * @param identity    the key fields
     * @param query       whether the publisher answers {@code DataQuery} to the card ({@code access.query})
     * @param extras      further {@code access} keys, such as {@code extends} and {@code supersedes}
     * @return the card
     * @throws IllegalArgumentException when the card would name neither a query nor a bundle root
     */
    public static AssetCard card(GroupId group, PeerId issuer, Instant now, Duration ttl, String name,
                                 String description, SchemaRef ref, String root, long size,
                                 List<String> renderings, List<String> identity, boolean query,
                                 Map<String, String> extras) {
        return build(group, issuer, now, ttl, name, description, ref, CANONICAL, root, size, renderings, identity, query, extras);
    }

    /**
     * A schema card whose canonical form is any canonical {@link SchemaForms form} (srad/a2ui-remix.md §6.3.6 L2): the
     * digest is computed here from the document's canonical bytes in that form, and the version, when none is named, is
     * the digest's first 12 hex digits.
     *
     * @param group       the group
     * @param issuer      the publishing peer
     * @param now         the issue instant
     * @param ttl         the card's time to live
     * @param name        the type's short name
     * @param description what the type is
     * @param iri         the schema IRI
     * @param version     the schema version, or empty for one from the digest
     * @param form        the canonical form's media type ({@code access.form}), such as {@link #AVRO} or {@link #MALLI}
     * @param document    the canonical document's text in that form
     * @param root        the bundle's content root, or empty (then {@code query} must be true)
     * @param size        the bundle's size in bytes
     * @param renderings  the other forms the card serves
     * @param identity    the key fields
     * @param query       whether the publisher answers {@code DataQuery} to the card
     * @param extras      further {@code access} keys
     * @return the card
     * @throws IllegalArgumentException when the form is not canonical on this peer, the document is not of the form, or
     *                                  the card would name neither a query nor a root
     */
    public static AssetCard card(GroupId group, PeerId issuer, Instant now, Duration ttl, String name,
                                 String description, String iri, String version, String form, String document,
                                 String root, long size, List<String> renderings, List<String> identity, boolean query,
                                 Map<String, String> extras) {
        String digest = SchemaForms.digest(form, document);
        SchemaRef ref = new SchemaRef(iri, version == null || version.isBlank() ? SchemaCards.versionOf(digest) : version, digest);
        return build(group, issuer, now, ttl, name, description, ref, form, root, size, renderings, identity, query, extras);
    }

    /**
     * A schema card whose canonical form is {@code form}, with the digest the reference names (a server that computed it
     * from the document already).
     */
    static AssetCard build(GroupId group, PeerId issuer, Instant now, Duration ttl, String name,
                           String description, SchemaRef ref, String form, String root, long size,
                           List<String> renderings, List<String> identity, boolean query,
                           Map<String, String> extras) {
        if (!query && (root == null || root.isBlank())) {
            // §10.17 (the survey-suite FIT after it): a card that names neither a query nor a bundle root can be read by no
            // one, and a reader that meets it first would give up on the schema; a publisher that cannot serve one publishes none
            throw new IllegalArgumentException("the schema card of " + ref.iri() + "@" + ref.version()
                    + " names neither a query nor a bundle root: a publisher that serves neither publishes no schema card");
        }
        Map<String, String> access = new LinkedHashMap<>();
        access.put("mode", "read-only");
        access.put(ACCESS_KIND, KIND);
        access.put(ACCESS_IRI, ref.iri());
        access.put(ACCESS_VERSION, ref.version());
        access.put(ACCESS_FORM, form);
        access.put(ACCESS_DIGEST, ref.digest());
        if (query) {
            access.put(ACCESS_QUERY, QUERY_CAPABILITY);
            access.put(ACCESS_PARAMETERS, FORMAT);
            access.put(DataQueryEntries.RESULTS, DataQueryEntries.ITEMS);
        }
        if (root != null && !root.isBlank()) {
            access.put(ACCESS_ROOT, root);
            access.put(ACCESS_SIZE, Long.toString(size));
        }
        List<String> forms = new ArrayList<>();
        forms.add(form);
        (renderings == null ? List.<String>of() : renderings).stream().filter(f -> !form.equals(f)).distinct().forEach(forms::add);
        access.put(ACCESS_RENDERINGS, String.join(",", forms));
        if (identity != null && !identity.isEmpty()) {
            access.put(ACCESS_IDENTITY, String.join(",", identity));
        }
        if (extras != null) {
            extras.forEach(access::putIfAbsent);
        }
        String asset = asset(name, ref.version(), issuer);
        return new AssetCard("aspace://" + group.value() + "/asset/" + asset, issuer, group, now,
                ttl, asset, ref.iri(), description == null ? "" : description, ref.shape(), FRESHNESS, Map.of(), access);
    }
}
