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
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * A data card (SPEC §6.1a, srad/a2ui-remix.md §6.3.5, D23): the view of a data asset's AssetCard (a record set, a table,
 * a saved query, a declared typed asset) that names the schemas its data conforms to. It is a profile of the AssetCard's
 * open {@code access} map, not an advertisement of its own: {@code access.conformsTo} lists zero or more schema
 * references, {@code <iri>@<version>}, each optionally pinned as {@code <iri>@<version>#<digest>}, and
 * {@code access.results} lists {@code items} when the provider answers typed results. The data card links to its
 * {@link SchemaCard}s through {@code conformsTo}; nothing links the other way.
 *
 * @param card       the AssetCard
 * @param conformsTo the schemas it names, in order; a reference with an empty digest is not pinned
 * @param typed      whether its provider answers typed items ({@code access.results} lists {@code items})
 */
public record DataCard(AssetCard card, List<SchemaRef> conformsTo, boolean typed) {

    /** The {@code access} key that names the schemas: DCAT's {@code dct:conformsTo}. */
    public static final String CONFORMS_TO = DataQueryEntries.CONFORMS_TO;

    /** A digest pin's form: an algorithm, a colon and hex digits, after the last {@code #}. */
    private static final Pattern PIN = Pattern.compile("[a-z0-9-]+:[0-9a-fA-F]+");

    public DataCard {
        Objects.requireNonNull(card, "card");
        conformsTo = conformsTo == null ? List.of() : List.copyOf(conformsTo);
    }

    /**
     * The data card view of any AssetCard; one that names no schema is a valid data card with none.
     *
     * @param card the AssetCard
     * @return the view
     */
    public static DataCard of(AssetCard card) {
        Objects.requireNonNull(card, "card");
        return new DataCard(card, parse(card.access().getOrDefault(CONFORMS_TO, "")), DataQueryClient.answersItems(card));
    }

    /**
     * Parses a {@code conformsTo} list: comma separated {@code <iri>@<version>[#<digest>]}, blanks skipped. An entry
     * without a version is kept with an empty one.
     *
     * @param text the list
     * @return the references, in order
     */
    public static List<SchemaRef> parse(String text) {
        List<SchemaRef> out = new ArrayList<>();
        if (text == null || text.isBlank()) {
            return out;
        }
        for (String raw : text.split(",")) {
            String entry = raw.strip();
            if (entry.isEmpty()) {
                continue;
            }
            String digest = "";
            int hash = entry.lastIndexOf('#');
            if (hash > 0 && PIN.matcher(entry.substring(hash + 1)).matches()) {
                digest = entry.substring(hash + 1);
                entry = entry.substring(0, hash);
            }
            String iri = entry;
            String version = "";
            int at = entry.lastIndexOf('@');
            if (at > 0 && at < entry.length() - 1 && entry.indexOf('/', at) < 0 && entry.indexOf(':', at) < 0) {
                iri = entry.substring(0, at);
                version = entry.substring(at + 1);
            }
            out.add(new SchemaRef(iri, version, digest));
        }
        return out;
    }

    /**
     * Writes references as a {@code conformsTo} list, each pinned when it carries a digest.
     *
     * @param refs the references
     * @return the list text
     */
    public static String format(List<SchemaRef> refs) {
        List<String> out = new ArrayList<>();
        for (SchemaRef r : refs) {
            out.add(r.iri() + (r.version().isEmpty() ? "" : "@" + r.version()) + (r.digest().isEmpty() ? "" : "#" + r.digest()));
        }
        return String.join(",", out);
    }

    /**
     * Writes a typed asset's keys into the access map of the card a provider builds: {@code results=items}, and
     * {@code conformsTo} when it names any schema.
     *
     * @param access     the card's access map, changed in place
     * @param conformsTo the schemas its items conform to; empty when not known before a query
     */
    public static void declare(Map<String, String> access, List<SchemaRef> conformsTo) {
        Objects.requireNonNull(access, "access");
        access.put(DataQueryEntries.RESULTS, DataQueryEntries.ITEMS);
        List<SchemaRef> named = conformsTo == null ? List.of() : conformsTo.stream().filter(r -> !r.iri().isEmpty()).toList();
        if (!named.isEmpty()) {
            access.put(CONFORMS_TO, format(named));
        }
    }

    /** {@link #declare(Map, List)} with references. */
    public static void declare(Map<String, String> access, SchemaRef... conformsTo) {
        declare(access, Arrays.asList(conformsTo));
    }

    /**
     * The reference this card declares for a schema: same IRI and version, and the same digest when the card pins one.
     *
     * @param ref a result's schema reference
     * @return the declared reference, or empty when the card does not list it
     */
    public Optional<SchemaRef> declared(SchemaRef ref) {
        Objects.requireNonNull(ref, "ref");
        return conformsTo.stream()
                .filter(r -> r.iri().equals(ref.iri()) && r.version().equals(ref.version()))
                .filter(r -> r.digest().isEmpty() || r.digest().equals(ref.digest()))
                .findFirst();
    }

    /**
     * Whether the card names a schema by its shape, {@code <iri>@<version>}.
     *
     * @param shape {@code <iri>@<version>}
     * @return whether {@code conformsTo} lists it
     */
    public boolean conformsTo(String shape) {
        return conformsTo.stream().anyMatch(r -> (r.iri() + "@" + r.version()).equals(shape));
    }
}
