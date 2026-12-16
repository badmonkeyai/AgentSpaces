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
import ai.badmonkey.agentspaces.common.crypto.Digests;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataResult;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.Item;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;
import ai.badmonkey.agentspaces.connect.spi.SchemaForm;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The schema card service (SPEC §6.1a, srad/a2ui-remix.md §6.3.5, D23): resolves the schemas a {@link DataCard} names in
 * {@code conformsTo} to verified {@link SchemaCard}s, and checks typed results against them. Data and schema are both
 * assets, as in RDF/OWL; the data card links to its schema cards, and nothing links the other way.
 *
 * <p>An instance resolves a reference by IRI and version across every trusted publisher: local first through the
 * advertisement cache, then a scoped discovery query. A schema card that names {@code access.query} is read by a
 * {@code DataQuery} to it ({@link Querier}, through {@link DataQueryClient}, so one answer serves every reader in the group
 * by its hash); one that names {@code access.root} is read from its bundle ({@link Fetcher}). Either way the canonical
 * document is checked against the card's digest and cached by digest, and a {@link Finding} is reported when one IRI and
 * version carry two digests, when a document fails its digest, when a result names a schema its data card does not
 * declare, or when an item fails its schema. The reads are functions, so this module needs neither a content swarm nor a
 * data space.
 *
 * <p>The static half holds the digest rules: {@link #digest} over the canonical-JSON bytes ({@link #canonicalJson}) and
 * the bundle ({@link #bundle}). {@link SchemaCard#card} builds a card.
 *
 * <p>{@link Server} is the serving half: an {@link AssetProvider} that publishes a schema card for each distinct schema of
 * a {@link Source} (a provider's typing documents) and answers its queries, with an optional {@code format} parameter
 * naming a rendering ({@link SchemaRenderings}). A connector host runs it beside its provider, so no provider writes
 * schema code of its own and none needs a content swarm.
 */
public final class SchemaCards {

    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    /**
     * The bytes behind a content root: the content swarm's fetch on a peer that runs one.
     */
    @FunctionalInterface
    public interface Fetcher {
        /**
         * Fetches a bundle.
         *
         * @param root the content root from the card's {@code access.root}
         * @return the bundle's bytes, or empty when nobody serves the root in time
         */
        Optional<byte[]> fetch(String root);

        /** No content swarm: every fetch is empty. */
        static Fetcher none() {
            return root -> Optional.empty();
        }
    }

    /**
     * A schema card's document by query (SPEC §6.1a): a {@code DataQuery} to the card, with {@code format} when a
     * rendering is wanted, answered by the card's issuer only.
     */
    @FunctionalInterface
    public interface Querier {
        /**
         * Queries one document.
         *
         * @param card   the schema card
         * @param format the form wanted: the card's {@code access.form} for the canonical document
         * @return the document's text, or empty when the issuer did not answer in time or refused
         */
        Optional<String> document(AssetCard card, String format);

        /** No data space: every query is empty. */
        static Querier none() {
            return (card, format) -> Optional.empty();
        }

        /**
         * Queries through a data query client: typed items when the card lists them, from the card's issuer only, and
         * shared with every other reader of the same query by its canonical hash.
         *
         * @param client the client over the space the card's queries flow through
         * @param wait   how long to wait for the issuer
         * @return the querier
         */
        static Querier of(DataQueryClient client, Duration wait) {
            Objects.requireNonNull(client, "client");
            Objects.requireNonNull(wait, "wait");
            return (card, format) -> {
                // the canonical form is asked for with no format: a card names it in access.form (JSON Schema when absent)
                String canonical = card.access().getOrDefault(SchemaCard.ACCESS_FORM, SchemaCard.CANONICAL);
                Map<String, String> parameters = format == null || format.isBlank() || canonical.equals(format)
                        ? Map.of() : Map.of(SchemaCard.FORMAT, format);
                // unchecked (Phase C decision 2's opt-out): a schema card's answer names the schema it serves, which its own
                // card does not list in conformsTo, and checking it would resolve the very card being read
                return client.items(card, parameters, wait, false)
                        .filter(f -> f.result().error() == null || f.result().error().isBlank())
                        .flatMap(f -> documentOf(f.items(), format));
            };
        }
    }

    /** The document an answer holds: its one item whose {@code format} is the one asked for. */
    static Optional<String> documentOf(List<Item> items, String format) {
        String wanted = format == null || format.isBlank() ? SchemaCard.CANONICAL : format;
        for (Item item : items) {
            Object f = item.value().get("format");
            Object text = item.value().get("text");
            if (text instanceof String t && (wanted.equals(f) || wanted.equals(item.key()))) {
                return Optional.of(t);
            }
        }
        return Optional.empty();
    }

    /**
     * Where cards are found: the local cache, then a scoped query of the group.
     */
    public interface Cards {
        /** The cached cards of one shape, never the network. */
        List<AssetCard> local(String shape);

        /** The cards of one shape after a scoped discovery query. */
        List<AssetCard> remote(String shape);

        /** The cards of a discovery service: its cache, then {@code remoteFind} on {@code shape}. */
        static Cards of(DiscoveryService discovery, Duration wait) {
            Objects.requireNonNull(discovery, "discovery");
            Objects.requireNonNull(wait, "wait");
            return new Cards() {
                @Override
                public List<AssetCard> local(String shape) {
                    return discovery.find(AssetCard.class, card -> shape.equals(card.shape()));
                }

                @Override
                public List<AssetCard> remote(String shape) {
                    return discovery.remoteFind(AssetCard.class, Map.of("shape", shape), wait);
                }
            };
        }
    }

    /**
     * What a reader found wrong, reported and never guessed past (SPEC §6.1a).
     *
     * @param kind    {@code conflict} (one IRI and version, two digests), {@code digest} (a document or a result that
     *                fails the card's digest), {@code issuer} (a result from another peer than the card's issuer),
     *                {@code schema} (an item that fails its schema), or {@code unresolved} (no card answers)
     * @param iri     the schema IRI
     * @param version the schema version
     * @param detail  what was found, for a person
     * @param digests the digests involved
     * @param key     the item's key for a {@code schema} finding, else empty
     */
    public record Finding(String kind, String iri, String version, String detail, List<String> digests,
                          String key) {
        public Finding {
            digests = digests == null ? List.of() : List.copyOf(digests);
            key = key == null ? "" : key;
        }
    }

    /**
     * A resolved and verified schema card.
     *
     * @param card       the card
     * @param ref        its schema reference
     * @param schema     the JSON Schema the items are checked against: the canonical document, the one a lossless
     *                   canonical form maps to (Malli, Avro, Iceberg, CSVW, Parquet), or empty for a form that only
     *                   describes data (Turtle)
     * @param renderings the renderings at hand, media type or name to text: the canonical form, and a bundle's renderings
     *                   whose digests held; ask {@link #rendering} for one a card serves by query
     */
    public record Resolved(SchemaCard card, SchemaRef ref, Map<String, Object> schema, Map<String, String> renderings) {

        /**
         * Whether items are checked against this card (srad/a2ui-remix.md §6.3.6 L3): false for a canonical form that
         * describes data (Turtle), whose {@link #schema()} is empty.
         */
        public boolean checks() {
            return !schema.isEmpty();
        }
    }

    private final Cards cards;
    private final Fetcher fetcher;
    private final Querier querier;
    private final Consumer<Finding> findings;
    private final Predicate<PeerId> trustedIssuer;
    /**
     * The verified cards, by IRI, version and digest (the adversarial review's T5: one digest under another IRI or version
     * is never reused for this one).
     */
    private final Map<String, Resolved> byDigest = new ConcurrentHashMap<>();
    private final Map<String, String> renderingsByDigest = new ConcurrentHashMap<>();
    private final Set<String> reported = ConcurrentHashMap.newKeySet();
    private final List<Finding> seen = Collections.synchronizedList(new ArrayList<>());

    /**
     * A resolver.
     *
     * @param cards         where cards are found
     * @param fetcher       the bytes behind a content root
     * @param querier       a card's document by query
     * @param findings      receives each finding once, beside {@link #findings()}
     * @param trustedIssuer whose cards count; {@code peer -> true} counts every admitted peer's
     */
    public SchemaCards(Cards cards, Fetcher fetcher, Querier querier, Consumer<Finding> findings,
                       Predicate<PeerId> trustedIssuer) {
        this.cards = Objects.requireNonNull(cards, "cards");
        this.fetcher = fetcher == null ? Fetcher.none() : fetcher;
        this.querier = querier == null ? Querier.none() : querier;
        this.findings = findings == null ? f -> { } : findings;
        this.trustedIssuer = trustedIssuer == null ? p -> true : trustedIssuer;
    }

    /** A resolver that reads bundles only. */
    public SchemaCards(Cards cards, Fetcher fetcher, Consumer<Finding> findings, Predicate<PeerId> trustedIssuer) {
        this(cards, fetcher, null, findings, trustedIssuer);
    }

    /** A resolver over a discovery service that counts every admitted peer's cards and reads bundles only. */
    public SchemaCards(DiscoveryService discovery, Fetcher fetcher) {
        this(Cards.of(discovery, Duration.ofSeconds(2)), fetcher, null, null, null);
    }

    /** A resolver over a discovery service that counts every admitted peer's cards, by query and by bundle. */
    public SchemaCards(DiscoveryService discovery, Fetcher fetcher, Querier querier) {
        this(Cards.of(discovery, Duration.ofSeconds(2)), fetcher, querier, null, null);
    }

    /** Every finding so far, in order. */
    public List<Finding> findings() {
        synchronized (seen) {
            return List.copyOf(seen);
        }
    }

    /**
     * Resolves a result's schema reference: the card of that IRI and version whose digest equals the reference's,
     * verified against its document.
     *
     * @param ref the reference from a result, a change, an invocation result or a data card's {@code conformsTo}; an
     *            empty digest takes any one digest the trusted cards agree on
     * @return the verified card, or empty (with a finding) when none answers or none verifies
     */
    public Optional<Resolved> resolve(SchemaRef ref) {
        Objects.requireNonNull(ref, "ref");
        if (ref.digest().isEmpty()) {
            return resolve(ref.iri(), ref.version(), null);
        }
        Resolved cached = byDigest.get(cacheKey(ref.iri(), ref.version(), ref.digest()));
        if (cached != null && cached.ref().iri().equals(ref.iri()) && cached.ref().version().equals(ref.version())) {
            return Optional.of(cached);
        }
        return resolve(ref.iri(), ref.version(), ref.digest());
    }

    /**
     * Resolves a schema card by IRI and version: local first, then a scoped query. One IRI and version with two digests
     * is a conflict: it is reported, and this answers nothing rather than pick one.
     *
     * @param iri     the schema IRI
     * @param version the schema version
     * @return the verified card, or empty (with a finding)
     */
    public Optional<Resolved> resolve(String iri, String version) {
        return resolve(iri, version, null);
    }

    private Optional<Resolved> resolve(String iri, String version, String digest) {
        String shape = SchemaCard.SHAPE_PREFIX + iri + "@" + version;
        String id = iri + "@" + version;
        List<AssetCard> listed = cards.local(shape);
        int untrusted = untrusted(listed, iri, version);
        List<AssetCard> found = candidates(listed, iri, version);
        boolean askedRemote = false;
        if (found.isEmpty() || (digest != null && found.stream().noneMatch(c -> digest.equals(digestOf(c))))) {
            listed = cards.remote(shape);
            untrusted = untrusted(listed, iri, version);
            found = candidates(listed, iri, version);
            askedRemote = true;
        }
        List<AssetCard> chosen = choose(found, iri, version, digest);
        if (chosen == null) {
            return Optional.empty();   // one IRI and version under two digests, and the reference names none
        }
        Map<String, String> tried = new LinkedHashMap<>();   // card id -> issuer
        Optional<Resolved> verified = firstVerified(chosen, tried);
        if (verified.isPresent()) {
            return verified;
        }
        if (!askedRemote) {
            // §10.17 (the survey-suite FIT after it): the cache held a card of the digest that cannot be read (it names
            // neither a query nor a root, or its issuer does not answer), while another publisher's card of the same IRI,
            // version and digest was not cached yet. Ask the group before giving up, skipping the cards already tried.
            listed = cards.remote(shape);
            untrusted = Math.max(untrusted, untrusted(listed, iri, version));
            List<AssetCard> more = candidates(listed, iri, version).stream().filter(c -> !tried.containsKey(c.id())).toList();
            chosen = choose(more, iri, version, digest);
            if (chosen == null) {
                return Optional.empty();
            }
            verified = firstVerified(chosen, tried);
            if (verified.isPresent()) {
                return verified;
            }
        }
        String detail = tried.isEmpty()
                ? "no schema card answers for " + id + (digest == null ? "" : " with digest " + digest)
                : "no schema card of " + id + " could be read; tried " + tried.size() + " (" + String.join(", ", tried.values()) + ")";
        if (untrusted > 0) {
            detail += "; " + untrusted + " card(s) from issuers this reader does not trust were left out";
        }
        if (reported.add("unresolved:" + id + ":" + (digest == null ? "" : digest) + ":" + tried.keySet() + ":" + untrusted)) {
            report(new Finding("unresolved", iri, version, detail, digest == null ? List.of() : List.of(digest), ""));
        }
        return Optional.empty();
    }

    /**
     * The cards to try: those of the reference's digest, or, with no digest named, all of them unless the group publishes
     * the IRI and version under two digests (a conflict, reported once; then {@code null}, as no card is picked).
     *
     * <p>The adversarial review's T2: the digests counted are those of the cards live now (the ones {@link Cards} lists,
     * which lapse with their leases), and only the digests whose card verifies, judged again on each resolve. A conflict
     * clears once the stale card lapses, and an unreadable or forged card of a trusted issuer raises no conflict of its own.
     */
    private List<AssetCard> choose(List<AssetCard> found, String iri, String version, String digest) {
        String id = iri + "@" + version;
        if (digest != null) {
            return found.stream().filter(c -> digest.equals(digestOf(c))).toList();
        }
        Map<String, List<AssetCard>> byDigestOf = new LinkedHashMap<>();
        found.forEach(card -> byDigestOf.computeIfAbsent(digestOf(card), k -> new ArrayList<>()).add(card));
        if (byDigestOf.size() <= 1) {
            reported.removeIf(k -> k.startsWith("conflict:" + id + ":"));   // a conflict that cleared is reported again if it comes back
            return found;
        }
        Map<String, String> tried = new LinkedHashMap<>();
        java.util.TreeSet<String> verified = new java.util.TreeSet<>();
        List<AssetCard> chosen = null;
        for (Map.Entry<String, List<AssetCard>> e : byDigestOf.entrySet()) {
            if (firstVerified(e.getValue(), tried).isPresent()) {
                verified.add(e.getKey());
                chosen = e.getValue();
            }
        }
        if (verified.size() > 1) {
            if (reported.add("conflict:" + id + ":" + String.join(",", verified))) {
                report(new Finding("conflict", iri, version, "the schema " + id + " is published with "
                        + verified.size() + " digests", List.copyOf(verified), ""));
            }
            return null;
        }
        reported.removeIf(k -> k.startsWith("conflict:" + id + ":"));
        return chosen != null ? chosen : found;
    }

    /**
     * The digests of the IRI and version that a trusted card live now publishes and verifies (T2): what a result's
     * digest is judged against when it resolves to none of them.
     */
    private Set<String> verifiedDigests(String iri, String version) {
        String shape = SchemaCard.SHAPE_PREFIX + iri + "@" + version;
        Map<String, List<AssetCard>> byDigestOf = new LinkedHashMap<>();
        candidates(cards.local(shape), iri, version).forEach(card -> byDigestOf.computeIfAbsent(digestOf(card), k -> new ArrayList<>()).add(card));
        Set<String> out = new java.util.TreeSet<>();
        Map<String, String> tried = new LinkedHashMap<>();
        byDigestOf.forEach((d, list) -> {
            if (firstVerified(list, tried).isPresent()) {
                out.add(d);
            }
        });
        return out;
    }

    /** The first card that verifies; every card tried is noted with its issuer. */
    private Optional<Resolved> firstVerified(List<AssetCard> chosen, Map<String, String> tried) {
        for (AssetCard card : chosen) {
            if (tried.putIfAbsent(card.id(), card.issuer().value()) != null) {
                continue;
            }
            Optional<Resolved> verified = verify(card);
            if (verified.isPresent()) {
                return verified;
            }
        }
        return Optional.empty();
    }

    /** How many schema cards of the IRI and version come from issuers this reader does not trust. */
    private int untrusted(List<AssetCard> cards, String iri, String version) {
        return (int) cards.stream()
                .filter(card -> SchemaCard.KIND.equals(card.access().get(SchemaCard.ACCESS_KIND)))
                .filter(card -> iri.equals(card.access().get(SchemaCard.ACCESS_IRI)) && version.equals(card.access().get(SchemaCard.ACCESS_VERSION)))
                .filter(card -> !trustedIssuer.test(card.issuer()))
                .count();
    }

    private List<AssetCard> candidates(List<AssetCard> cards, String iri, String version) {
        return cards.stream()
                .filter(card -> SchemaCard.KIND.equals(card.access().get(SchemaCard.ACCESS_KIND)))
                .filter(card -> iri.equals(card.access().get(SchemaCard.ACCESS_IRI)) && version.equals(card.access().get(SchemaCard.ACCESS_VERSION)))
                .filter(card -> trustedIssuer.test(card.issuer()))
                .filter(card -> !digestOf(card).isEmpty())
                .toList();
    }

    private static String digestOf(AssetCard card) {
        return card.access().getOrDefault(SchemaCard.ACCESS_DIGEST, "");
    }

    /**
     * Reads a schema card's canonical document and checks it against the card's digest: by query when the card names
     * {@code access.query}, else (or when the query goes unanswered) from its bundle when it names {@code access.root}.
     * A bundle's other renderings are checked against their own digests, and one that fails is left out with a finding.
     * A verified card is cached by digest, so cards with one IRI, version and digest share it.
     *
     * @param card a schema card's AssetCard
     * @return the verified card, or empty (with a finding)
     */
    public Optional<Resolved> verify(AssetCard card) {
        Objects.requireNonNull(card, "card");
        Optional<SchemaCard> view = SchemaCard.of(card);
        if (view.isEmpty()) {
            report(new Finding("unresolved", card.uri(), "", "the card " + card.id() + " is no schema card", List.of(), ""));
            return Optional.empty();
        }
        return verify(view.get());
    }

    /**
     * Reads a schema card's canonical document and checks it against the card's digest.
     *
     * @param card the schema card
     * @return the verified card, or empty (with a finding)
     * @see #verify(AssetCard)
     */
    public Optional<Resolved> verify(SchemaCard card) {
        Objects.requireNonNull(card, "card");
        String digest = card.digest();
        String iri = card.iri();
        String version = card.version();
        // T5: a document verified for another IRI or version, or in another form, is never this card's
        Resolved cached = byDigest.get(cacheKey(iri, version, digest));
        if (cached != null && cached.ref().iri().equals(iri) && cached.ref().version().equals(version)
                && formOf(cached.card()).equals(formOf(card))) {
            return Optional.of(new Resolved(card, cached.ref(), cached.schema(), cached.renderings()));
        }
        if (!card.servedByQuery() && !card.bundled()) {
            report(new Finding("unresolved", iri, version, "the schema card names neither a query nor a bundle root",
                    List.of(digest), ""));
            return Optional.empty();
        }
        String form = card.form().isBlank() ? SchemaCard.CANONICAL : card.form();
        Optional<SchemaForm> canonical = SchemaForms.find(form).filter(SchemaForm::canonical);
        if (canonical.isEmpty()) {
            // srad/a2ui-remix.md §6.3.6 L1: a reader holds the forms its classpath gives it; one it does not hold, it
            // cannot verify, so the data stands unchecked as with any card that cannot be read
            report(new Finding("unresolved", iri, version, "the schema card's canonical form " + form
                    + " is not a canonical form this reader holds", List.of(digest), ""));
            return Optional.empty();
        }
        if (!SchemaCard.CANONICAL.equals(form)) {
            if (!card.servedByQuery()) {
                report(new Finding("unresolved", iri, version, "a schema card whose canonical form is " + form
                        + " is read by query; a bundle carries a JSON Schema canonical form only", List.of(digest), ""));
                return Optional.empty();
            }
            return verifyForm(card, canonical.get());
        }
        if (card.servedByQuery()) {
            Optional<String> text = querier.document(card.card(), SchemaCard.CANONICAL);
            if (text.isPresent()) {
                Map<String, Object> schema;
                try {
                    schema = parse(text.get());
                } catch (IllegalArgumentException e) {
                    report(new Finding("digest", iri, version, "the schema card's answer is not a JSON Schema document: "
                            + e.getMessage(), List.of(digest), ""));
                    return Optional.empty();
                }
                String actual = digest(schema);
                if (!actual.equals(digest)) {
                    report(new Finding("digest", iri, version, "the queried canonical document has digest " + actual
                            + " where the card names " + digest, List.of(digest, actual), ""));
                    return Optional.empty();
                }
                Map<String, String> renderings = new LinkedHashMap<>();
                renderings.put(SchemaCard.CANONICAL, canonicalJson(schema));
                return Optional.of(remember(new Resolved(card, card.ref(), schema, Collections.unmodifiableMap(renderings))));
            }
            if (!card.bundled()) {
                report(new Finding("unresolved", iri, version, "the issuer of " + card.card().asset() + " did not answer its query",
                        List.of(digest), ""));
                return Optional.empty();
            }
        }
        String root = card.root();
        Optional<byte[]> bytes = fetcher.fetch(root);
        if (bytes.isEmpty()) {
            report(new Finding("unresolved", iri, version, "nobody served the bundle " + root, List.of(digest), ""));
            return Optional.empty();
        }
        Bundle bundle;
        try {
            bundle = Bundle.parse(bytes.get());
        } catch (IllegalArgumentException e) {
            report(new Finding("digest", iri, version, "the bundle " + root + " is not a schema bundle: " + e.getMessage(),
                    List.of(digest), ""));
            return Optional.empty();
        }
        String actual = digest(bundle.schema());
        if (!actual.equals(digest)) {
            report(new Finding("digest", iri, version, "the bundle's canonical document has digest " + actual
                    + " where the card names " + digest, List.of(digest, actual), ""));
            return Optional.empty();
        }
        Map<String, String> renderings = new LinkedHashMap<>();
        renderings.put(SchemaCard.CANONICAL, canonicalJson(bundle.schema()));
        bundle.renderings().forEach((name, rendering) -> {
            if (SchemaCard.CANONICAL.equals(name)) {
                return;
            }
            String held = textDigest(rendering.text());
            if (held.equals(rendering.digest())) {
                renderings.put(name, rendering.text());
            } else {
                report(new Finding("digest", iri, version, "the rendering " + name + " has digest " + held
                        + " where the manifest names " + rendering.digest(), List.of(rendering.digest(), held), ""));
            }
        });
        return Optional.of(remember(new Resolved(card, card.ref(), bundle.schema(), Collections.unmodifiableMap(renderings))));
    }

    /**
     * Reads a card whose canonical form is not JSON Schema (srad/a2ui-remix.md §6.3.6 L2, L3) by query, checks the
     * document's digest over the form's canonical bytes, and derives the JSON Schema its items are checked through. A form
     * that describes data (Turtle) derives none: the resolved schema is empty, so nothing is checked and nothing reported.
     */
    private Optional<Resolved> verifyForm(SchemaCard card, SchemaForm form) {
        String digest = card.digest();
        String iri = card.iri();
        String version = card.version();
        Optional<String> text = querier.document(card.card(), form.mediaType());
        if (text.isEmpty()) {
            report(new Finding("unresolved", iri, version, "the issuer of " + card.card().asset() + " did not answer its query",
                    List.of(digest), ""));
            return Optional.empty();
        }
        String actual;
        try {
            actual = "sha256:" + HexFormat.of().formatHex(Digests.sha256(form.canonicalBytes(text.get())));
        } catch (IllegalArgumentException e) {
            report(new Finding("digest", iri, version, "the schema card's answer is not a " + form.mediaType() + " document: "
                    + e.getMessage(), List.of(digest), ""));
            return Optional.empty();
        }
        if (!actual.equals(digest)) {
            report(new Finding("digest", iri, version, "the queried canonical " + form.mediaType() + " document has digest "
                    + actual + " where the card names " + digest, List.of(digest, actual), ""));
            return Optional.empty();
        }
        Map<String, Object> schema;
        try {
            schema = form.jsonSchema(text.get()).orElse(Map.of());
        } catch (IllegalArgumentException e) {
            // the digest holds, but the document says what JSON Schema cannot: the data stands unchecked (unresolved)
            report(new Finding("unresolved", iri, version, "the canonical " + form.mediaType()
                    + " document maps to no JSON Schema, so its items stand unchecked: " + e.getMessage(), List.of(digest), ""));
            return Optional.empty();
        }
        Map<String, String> renderings = new LinkedHashMap<>();
        renderings.put(form.mediaType(), text.get());
        if (!schema.isEmpty()) {
            renderings.put(SchemaCard.CANONICAL, canonicalJson(schema));
        }
        return Optional.of(remember(new Resolved(card, card.ref(), Collections.unmodifiableMap(schema),
                Collections.unmodifiableMap(renderings))));
    }

    private Resolved remember(Resolved resolved) {
        byDigest.put(cacheKey(resolved.ref().iri(), resolved.ref().version(), resolved.ref().digest()), resolved);
        return resolved;
    }

    /** The key of a verified card: its IRI, version and digest (T5). */
    private static String cacheKey(String iri, String version, String digest) {
        return iri + "@" + version + "#" + digest;
    }

    /** A card's canonical form, JSON Schema when it names none. */
    private static String formOf(SchemaCard card) {
        return card.form().isBlank() ? SchemaCard.CANONICAL : card.form();
    }

    /**
     * One rendering of a verified card: from its bundle when it held one, else by query to the card's issuer, kept by
     * the canonical digest. A rendering is derived from the canonical form, so it never changes the type; a reader that
     * needs certainty derives it itself from the verified canonical document.
     *
     * @param resolved the verified card
     * @param format   the rendering's media type or name; the card's canonical form when blank
     * @return the rendering's text, or empty when the card serves none of that form
     */
    public Optional<String> rendering(Resolved resolved, String format) {
        Objects.requireNonNull(resolved, "resolved");
        String canonical = resolved.card().form().isBlank() ? SchemaCard.CANONICAL : resolved.card().form();
        String wanted = format == null || format.isBlank() ? canonical : format;
        String held = resolved.renderings().get(wanted);
        if (held != null) {
            return Optional.of(held);
        }
        String key = resolved.ref().digest() + "|" + wanted;
        String kept = renderingsByDigest.get(key);
        if (kept != null) {
            return Optional.of(kept);
        }
        if (!resolved.card().servedByQuery() || !resolved.card().renderings().contains(wanted)) {
            return Optional.empty();
        }
        Optional<String> text = querier.document(resolved.card().card(), wanted);
        text.ifPresent(t -> renderingsByDigest.put(key, t));
        return text;
    }

    /**
     * Checks a typed result against the schema it names (SPEC §6.1a, D23):
     * <ul>
     *   <li>the result must come from the issuer of the data card ({@code issuer});</li>
     *   <li>the schema it names must be one the data card lists in {@code conformsTo}, with the pinned digest when the
     *       card pins one ({@code not-declared} otherwise, which a reader treats as untrusted, as {@code digest});</li>
     *   <li>its digest must be one a trusted schema card of its IRI and version publishes ({@code digest} when only
     *       other digests are published);</li>
     *   <li>each item that fails the verified schema is reported, its key named, without guessing a type
     *       ({@code schema}); the result's other items stand.</li>
     * </ul>
     * When no schema card resolves at all ({@code unresolved}), the result stands unchecked against its schema: a reader
     * keeps it, as it would an untyped result, and raises the finding.
     *
     * @param result   the typed result
     * @param dataCard the data card of the asset that was queried, or null to skip the issuer and declaration checks
     * @param issuer   the peer that wrote the result, as the space verified it
     * @return the findings, empty when the result holds
     */
    public List<Finding> check(DataResult result, DataCard dataCard, PeerId issuer) {
        return check(result, dataCard, issuer, false);
    }

    /**
     * Whether a query's parameters ask for an aggregate ({@code groupBy} or {@code metrics}, the query parameter convention):
     * its items hold the group fields and the metrics, not records of the schema the result names.
     */
    public static boolean aggregate(Map<String, String> parameters) {
        return parameters != null && (parameters.containsKey("groupBy") || parameters.containsKey("metrics"));
    }

    /**
     * {@link #check(DataResult, DataCard, PeerId)} for a result that may answer an aggregate query (SPEC §6.1a). An aggregate's
     * result names, in {@code schema}, the record schema it was computed over, but its items are groups and metrics, so they
     * are not checked as records of that schema. The issuer, the declaration and the digest are checked as for any result.
     *
     * @param aggregate whether the query was an aggregate ({@link #aggregate(Map)} of its parameters)
     */
    public List<Finding> check(DataResult result, DataCard dataCard, PeerId issuer, boolean aggregate) {
        Objects.requireNonNull(result, "result");
        List<Finding> out = new ArrayList<>();
        SchemaRef ref = result.schema();
        if (ref == null) {
            return out;
        }
        if (dataCard != null && issuer != null && !dataCard.card().issuer().equals(issuer)) {
            out.add(report(new Finding("issuer", ref.iri(), ref.version(), "the result came from " + issuer.value()
                    + ", not the card's issuer " + dataCard.card().issuer().value(), List.of(ref.digest()), "")));
            return out;
        }
        if (dataCard != null && dataCard.declared(ref).isEmpty()) {
            out.add(report(new Finding("not-declared", ref.iri(), ref.version(), "the result names " + ref.iri() + "@"
                    + ref.version() + " (" + ref.digest() + "), which the data card " + dataCard.card().asset()
                    + " does not list in conformsTo " + DataCard.format(dataCard.conformsTo()), List.of(ref.digest()), "")));
            return out;
        }
        Optional<Resolved> card = resolve(ref);
        if (card.isEmpty()) {
            // A trusted card of this IRI and version names another digest: the result's schema is not the
            // published one, and the result does not hold. No card at all, or one whose document cannot be
            // read now, is another matter: nothing contradicts the result, which came from the card's
            // issuer, so it stands unchecked against its schema, as an untyped result would (unresolved).
            Set<String> published = verifiedDigests(ref.iri(), ref.version());
            if (!published.isEmpty() && !published.contains(ref.digest())) {
                out.add(new Finding("digest", ref.iri(), ref.version(), "no verified schema card has the result's digest "
                        + ref.digest() + "; the schema is published with " + new java.util.TreeSet<>(published),
                        List.of(ref.digest()), ""));
            } else {
                out.add(new Finding("unresolved", ref.iri(), ref.version(), "no schema card for " + ref.iri() + "@"
                        + ref.version() + " could be resolved; the result's items stand unchecked against their schema",
                        List.of(ref.digest()), ""));
            }
            return out;
        }
        if (!aggregate) {
            out.addAll(check(card.get(), result.items()));
        }
        return out;
    }

    /**
     * {@link #check(DataResult, DataCard, PeerId)} with the data card read from the queried asset's AssetCard.
     *
     * @param result    the typed result
     * @param assetCard the card of the asset that was queried, or null
     * @param issuer    the peer that wrote the result
     * @return the findings, empty when the result holds
     */
    public List<Finding> check(DataResult result, AssetCard assetCard, PeerId issuer) {
        return check(result, assetCard == null ? null : DataCard.of(assetCard), issuer);
    }

    /**
     * Checks items against a verified schema, reporting each that fails.
     *
     * @param card  the verified card
     * @param items the items
     * @return a finding per failing item
     */
    public List<Finding> check(Resolved card, List<Item> items) {
        List<Finding> out = new ArrayList<>();
        if (!card.checks()) {
            return out;   // L3: a form that describes data (Turtle) checks nothing and reports nothing
        }
        for (Item item : items) {
            if (item.deleted()) {
                continue;
            }
            List<String> problems = new ArrayList<>();
            Schemas.check(card.schema(), item.value(), "", problems);
            if (!problems.isEmpty()) {
                out.add(report(new Finding("schema", card.ref().iri(), card.ref().version(),
                        String.join("; ", problems), List.of(card.ref().digest()), item.key())));
            }
        }
        return out;
    }

    /**
     * The finding kinds that make a whole typed result untrusted (srad/a2ui-remix.md §6.8, Phase C decision 2): it came from
     * another issuer than its data card's, it names a schema its data card does not declare, or its digest is not the one a
     * verified schema card publishes.
     */
    public static final Set<String> UNTRUSTED = Set.of("issuer", "not-declared", "digest");

    /** The error code of a typed result a reader refused ({@link #checked}); never written to a space. */
    public static final String UNTRUSTED_RESULT = "untrusted-result";

    /**
     * A typed result as a reader's default check left it, and what the check found.
     *
     * @param result   the result to use: as it came, refused (no items, {@link #UNTRUSTED_RESULT}), or without the items that
     *                 failed their schema
     * @param findings the findings of {@link #check(DataResult, DataCard, PeerId, boolean)}, empty when it held
     */
    public record Checked(DataResult result, List<Finding> findings) {
        public Checked {
            Objects.requireNonNull(result, "result");
            findings = findings == null ? List.of() : List.copyOf(findings);
        }

        /** Whether the check refused the whole result. */
        public boolean refused() {
            return UNTRUSTED_RESULT.equals(result.errorCode());
        }
    }

    /**
     * The default check of a reader of typed results (srad/a2ui-remix.md §6.8, Phase C decision 2; the rule of the app feed):
     * {@link #check(DataResult, DataCard, PeerId, boolean)} with the result entry's verified writer as the issuer and an
     * aggregate's items ({@link #aggregate(Map)} of the query's parameters) not checked as records. A result with an
     * {@code issuer}, {@code not-declared} or {@code digest} finding is refused whole: no items, its error saying why and its
     * error code {@link #UNTRUSTED_RESULT}. An item with a {@code schema} finding is left out and the others stand. An
     * {@code unresolved} result stands, unchecked against its schema. A text-row or failed result passes as it came.
     *
     * @param result     the result read
     * @param dataCard   the data card of the asset queried, or null when the read named an asset only (no issuer or
     *                   declaration check)
     * @param writer     the peer that wrote the result entry, as the space verified it, or null when not known (no issuer
     *                   check)
     * @param parameters the query's parameters
     * @return the result to use, with the findings
     */
    public Checked checked(DataResult result, DataCard dataCard, PeerId writer, Map<String, String> parameters) {
        Objects.requireNonNull(result, "result");
        if (!result.typed() || result.error() != null && !result.error().isBlank()) {
            return new Checked(result, List.of());
        }
        List<Finding> found = check(result, dataCard, writer, aggregate(parameters));
        for (Finding f : found) {
            if (UNTRUSTED.contains(f.kind())) {
                return new Checked(new DataResult(result.queryHash(), result.asset(), List.of(),
                        "the result of " + result.asset() + " does not hold: " + f.detail(), result.servedBy(), result.schema(),
                        List.of(), null, result.asOf(), UNTRUSTED_RESULT), found);
            }
        }
        Set<String> bad = new java.util.HashSet<>();
        found.stream().filter(f -> "schema".equals(f.kind())).forEach(f -> bad.add(f.key()));
        if (bad.isEmpty()) {
            return new Checked(result, found);
        }
        return new Checked(new DataResult(result.queryHash(), result.asset(), result.rows(), result.error(), result.servedBy(),
                result.schema(), result.items().stream().filter(i -> !bad.contains(i.key())).toList(), result.page(),
                result.asOf(), result.errorCode()), found);
    }

    private Finding report(Finding finding) {
        seen.add(finding);
        findings.accept(finding);
        return finding;
    }

    // ------------------------------------------------------------------ building

    /**
     * The digest a schema card names: {@code sha256:} and the lower-case hex SHA-256 of the canonical document's
     * canonical-JSON bytes ({@link #canonicalJson}).
     *
     * @param schema the canonical JSON Schema document, as maps, lists, text, numbers and booleans
     * @return the digest
     */
    public static String digest(Object schema) {
        return "sha256:" + HexFormat.of().formatHex(Digests.sha256(
                canonicalJson(schema).getBytes(StandardCharsets.UTF_8)));
    }

    /** The digest of a rendering's text: {@code sha256:} and the hex SHA-256 of its UTF-8 bytes. */
    public static String textDigest(String text) {
        return "sha256:" + HexFormat.of().formatHex(Digests.sha256(text.getBytes(StandardCharsets.UTF_8)));
    }

    /** A version from a digest, for a schema that names none: the first 12 hex digits. */
    public static String versionOf(String digest) {
        String hex = digest.startsWith("sha256:") ? digest.substring(7) : digest;
        return hex.substring(0, Math.min(12, hex.length()));
    }

    /** A schema document from its JSON text. */
    @SuppressWarnings("unchecked")
    public static Map<String, Object> parse(String json) {
        try {
            Object value = JSON.readValue(json, Object.class);
            if (!(value instanceof Map<?, ?>)) {
                throw new IllegalArgumentException("a schema is a JSON object");
            }
            return (Map<String, Object>) value;
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("not JSON: " + e.getOriginalMessage(), e);
        }
    }

    /**
     * Canonical JSON (RFC 8785, JCS): object members sorted by the UTF-16 code units of their names,
     * no whitespace, strings escaped with {@code \"}, {@code \\}, {@code \b}, {@code \f},
     * {@code \n}, {@code \r}, {@code \t} and {@code \}{@code u00xx} (lower-case hex) for the other
     * characters below U+0020, every other character as itself, and numbers as ECMAScript prints
     * them (an integral number without a fraction).
     *
     * @param value maps, lists, text, numbers, booleans and nulls
     * @return the canonical text
     */
    public static String canonicalJson(Object value) {
        StringBuilder out = new StringBuilder();
        write(value, out);
        return out.toString();
    }

    private static void write(Object value, StringBuilder out) {
        if (value == null) {
            out.append("null");
        } else if (value instanceof Boolean b) {
            out.append(b ? "true" : "false");
        } else if (value instanceof String s) {
            writeString(s, out);
        } else if (value instanceof Integer || value instanceof Long || value instanceof Short
                || value instanceof Byte || value instanceof BigInteger) {
            out.append(value);
        } else if (value instanceof Number n) {
            out.append(number(n instanceof BigDecimal d ? d.doubleValue() : n.doubleValue()));
        } else if (value instanceof Map<?, ?> map) {
            TreeMap<String, Object> sorted = new TreeMap<>();
            map.forEach((k, v) -> sorted.put(String.valueOf(k), v));
            out.append('{');
            boolean first = true;
            for (Map.Entry<String, Object> e : sorted.entrySet()) {
                if (!first) {
                    out.append(',');
                }
                first = false;
                writeString(e.getKey(), out);
                out.append(':');
                write(e.getValue(), out);
            }
            out.append('}');
        } else if (value instanceof Iterable<?> list) {
            out.append('[');
            boolean first = true;
            for (Object element : list) {
                if (!first) {
                    out.append(',');
                }
                first = false;
                write(element, out);
            }
            out.append(']');
        } else {
            throw new IllegalArgumentException("no JSON form for " + value.getClass().getName());
        }
    }

    private static void writeString(String s, StringBuilder out) {
        out.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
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

    /** A double as ECMAScript's Number.prototype.toString prints it (RFC 8785 §3.2.2.3). */
    static String number(double d) {
        if (Double.isNaN(d) || Double.isInfinite(d)) {
            throw new IllegalArgumentException("JSON holds no NaN or infinity");
        }
        if (d == 0) {
            return "0";
        }
        BigDecimal exact = new BigDecimal(Double.toString(Math.abs(d))).stripTrailingZeros();
        String digits = exact.unscaledValue().toString();
        int k = digits.length();
        int n = k - exact.scale(); // the value is 0.digits x 10^n
        StringBuilder out = new StringBuilder(d < 0 ? "-" : "");
        if (k <= n && n <= 21) {
            out.append(digits).append("0".repeat(n - k));
        } else if (0 < n && n <= 21) {
            out.append(digits, 0, n).append('.').append(digits.substring(n));
        } else if (-6 < n && n <= 0) {
            out.append("0.").append("0".repeat(-n)).append(digits);
        } else {
            int e = n - 1;
            out.append(digits.charAt(0));
            if (k > 1) {
                out.append('.').append(digits.substring(1));
            }
            out.append('e').append(e < 0 ? "-" : "+").append(Math.abs(e));
        }
        return out.toString();
    }

    /**
     * A schema bundle (SPEC §6.1a): a manifest naming each rendering with its own digest, the canonical
     * JSON Schema document first. On the content swarm it is one JSON document:
     * {@code {"iri", "version", "canonical": "application/schema+json", "renderings": {<name>:
     * {"digest", "text"}}}}, where the canonical rendering's digest is {@link #digest} of its
     * document and every other rendering's is {@link #textDigest} of its text.
     *
     * @param iri        the schema IRI
     * @param version    the version
     * @param schema     the canonical document
     * @param renderings the other renderings, name to text
     */
    public record Bundle(String iri, String version, Map<String, Object> schema, Map<String, Rendering> renderings) {

        /** One rendering in a bundle. */
        public record Rendering(String digest, String text) {
        }

        /** The bundle's JSON bytes. */
        public byte[] toBytes() {
            Map<String, Object> manifest = new LinkedHashMap<>();
            manifest.put("iri", iri);
            manifest.put("version", version);
            manifest.put("canonical", SchemaCard.CANONICAL);
            Map<String, Object> files = new LinkedHashMap<>();
            files.put(SchemaCard.CANONICAL, Map.of("digest", digest(schema), "text", canonicalJson(schema)));
            renderings.forEach((name, r) -> {
                if (!SchemaCard.CANONICAL.equals(name)) {
                    files.put(name, Map.of("digest", r.digest(), "text", r.text()));
                }
            });
            manifest.put("renderings", files);
            return canonicalJson(manifest).getBytes(StandardCharsets.UTF_8);
        }

        /** Reads a bundle; the digests are checked by {@link SchemaCards#verify}. */
        public static Bundle parse(byte[] bytes) {
            Map<String, Object> manifest = SchemaCards.parse(new String(bytes, StandardCharsets.UTF_8));
            Object files = manifest.get("renderings");
            if (!(files instanceof Map<?, ?> named)) {
                throw new IllegalArgumentException("no renderings");
            }
            Object canonical = named.get(SchemaCard.CANONICAL);
            if (!(canonical instanceof Map<?, ?> c) || !(c.get("text") instanceof String text)) {
                throw new IllegalArgumentException("no canonical rendering");
            }
            Map<String, Rendering> renderings = new LinkedHashMap<>();
            named.forEach((name, r) -> {
                if (r instanceof Map<?, ?> m && m.get("text") instanceof String t && m.get("digest") instanceof String d) {
                    renderings.put(String.valueOf(name), new Rendering(d, t));
                }
            });
            return new Bundle(String.valueOf(manifest.getOrDefault("iri", "")),
                    String.valueOf(manifest.getOrDefault("version", "")), SchemaCards.parse(text), renderings);
        }
    }

    /**
     * A bundle from a canonical document and other renderings given as text; each rendering's digest
     * is computed here.
     *
     * @param iri        the schema IRI
     * @param version    the version
     * @param schema     the canonical JSON Schema document
     * @param renderings other renderings, name or media type to text
     * @return the bundle
     */
    public static Bundle bundle(String iri, String version, Map<String, Object> schema, Map<String, String> renderings) {
        Map<String, Bundle.Rendering> out = new LinkedHashMap<>();
        (renderings == null ? Map.<String, String>of() : renderings)
                .forEach((name, text) -> out.put(name, new Bundle.Rendering(textDigest(text), text)));
        return new Bundle(iri, version, schema, out);
    }

    // ------------------------------------------------------------------ serving

    /**
     * One schema a provider types its assets with (D23): the document the host serves on its schema card.
     *
     * <p>Since release 2 (srad/a2ui-remix.md §6.3.6 L2) its canonical form may be any canonical {@link SchemaForms form}:
     * {@code form} names it and {@code text} holds the document in it, and the digest is taken over that form's canonical
     * bytes. {@code document} is then the JSON Schema the form maps to without loss (Malli, Avro, Iceberg, CSVW, Parquet),
     * from which the other renderings are derived and through which items are checked, or empty for a form that describes
     * data (Turtle).
     *
     * @param name        the type's short name, the schema card's {@code schema.<name>}
     * @param ref         the IRI, version and digest; an empty digest is computed from the canonical document, and an empty
     *                    version is then the digest's first 12 hex digits
     * @param document    the JSON Schema 2020-12 document: the canonical document itself when {@code form} is JSON Schema
     * @param identity    the key fields
     * @param description what the type is
     * @param form        the canonical form's media type, {@link SchemaCard#CANONICAL} when null or blank
     * @param text        the canonical document's text in {@code form}; canonical JSON of {@code document} for JSON Schema
     */
    public record Schema(String name, SchemaRef ref, Map<String, Object> document, List<String> identity, String description,
                         String form, String text) {
        public Schema {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(ref, "ref");
            identity = identity == null ? List.of() : List.copyOf(identity);
            description = description == null ? "" : description;
            form = form == null || form.isBlank() ? SchemaCard.CANONICAL : form.strip();
            String held;
            if (SchemaCard.CANONICAL.equals(form)) {
                Objects.requireNonNull(document, "document");
                text = canonicalJson(document);
                held = digest(document);
            } else {
                Objects.requireNonNull(text, "text");
                SchemaForm canonical = SchemaForms.canonical(form);
                held = SchemaForms.digest(form, text);
                if (document == null) {
                    document = canonical.jsonSchema(text).orElse(Map.of());
                }
            }
            if (ref.digest().isEmpty()) {
                ref = new SchemaRef(ref.iri(), ref.version().isEmpty() ? versionOf(held) : ref.version(), held);
            } else if (!ref.digest().equals(held)) {
                throw new IllegalArgumentException("the schema " + ref.iri() + "@" + ref.version() + " names the digest "
                        + ref.digest() + " where its document has " + held);
            }
        }

        /** A schema whose canonical form is JSON Schema 2020-12, the form of release 1. */
        public Schema(String name, SchemaRef ref, Map<String, Object> document, List<String> identity, String description) {
            this(name, ref, document, identity, description, SchemaCard.CANONICAL, null);
        }

        /**
         * A schema whose canonical form is any canonical form (release 2): its digest is computed over the form's canonical
         * bytes, and its JSON Schema derived from it when the form maps to one.
         *
         * @param name        the type's short name
         * @param iri         the schema IRI
         * @param version     the version, or empty for the digest's first 12 hex digits
         * @param form        the canonical form's media type
         * @param text        the document in that form
         * @param identity    the key fields
         * @param description what the type is
         * @return the schema
         * @throws IllegalArgumentException when the form is not canonical on this peer or the text is not of it
         */
        public static Schema of(String name, String iri, String version, String form, String text, List<String> identity,
                                String description) {
            return new Schema(name, new SchemaRef(iri, version, ""), null, identity, description, form, text);
        }
    }

    /**
     * A provider's typing documents (D23): the schemas its typed assets conform to, which a connector host publishes and
     * answers as schema cards. A provider that wraps another passes them on.
     */
    @FunctionalInterface
    public interface Source {
        /** The schemas the provider's typed assets conform to now; a schema it no longer uses lapses with its card. */
        List<Schema> schemas();

        /** The schemas of a provider: its own when it is a {@link Source}, else none. */
        static List<Schema> of(Object provider) {
            return provider instanceof Source s ? s.schemas() : List.of();
        }
    }

    /**
     * The schema cards of a {@link Source}, served (D23): an {@link AssetProvider} that publishes one schema card per
     * distinct schema (by IRI, version and digest) and answers a {@code DataQuery} to it with one item, keyed by the
     * format, whose value holds {@code format}, {@code text} and {@code digest}. The result names the schema itself in
     * {@code schema}. With no {@code format}, or the canonical media type, it answers the canonical document as canonical
     * JSON; with another, the rendering a renderer derives from the canonical document. A renderer that cannot derive a
     * schema's rendering is left off that card's {@code renderings}. Run it in a {@link ConnectorRuntime} of its own
     * beside the provider's, under the same peer and data space.
     */
    public static final class Server implements AssetProvider {

        private final Supplier<List<Schema>> schemas;
        private final Duration ttl;
        private final Map<String, Function<Map<String, Object>, String>> renderers;
        private final Map<String, Schema> byAsset = new ConcurrentHashMap<>();
        private final Map<String, Optional<String>> derived = new ConcurrentHashMap<>();

        /**
         * A server.
         *
         * @param schemas   the provider's schemas, read at every card refresh
         * @param ttl       the cards' time to live; the host renews them sooner
         * @param renderers the renderings it derives, media type or name to a function of the canonical document that
         *                  answers the text, or throws {@link IllegalArgumentException} when it cannot map the document
         */
        public Server(Supplier<List<Schema>> schemas, Duration ttl, Map<String, Function<Map<String, Object>, String>> renderers) {
            this.schemas = Objects.requireNonNull(schemas, "schemas");
            this.ttl = Objects.requireNonNull(ttl, "ttl");
            this.renderers = renderers == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(renderers));   // in order: the card lists them so
        }

        /** A server of a source's schemas with the renderings of {@link SchemaForms#renderers()}. */
        public static Server of(Source source, Duration ttl) {
            Objects.requireNonNull(source, "source");
            return new Server(source::schemas, ttl, SchemaForms.renderers());
        }

        /** The distinct schemas now, the first name of each reference kept. */
        private List<Schema> distinct() {
            Map<String, Schema> out = new LinkedHashMap<>();
            List<Schema> all;
            try {
                all = schemas.get();
            } catch (RuntimeException e) {
                return List.of();   // a source that cannot say now keeps its cards until they lapse
            }
            for (Schema s : all == null ? List.<Schema>of() : all) {
                out.putIfAbsent(s.ref().iri() + "@" + s.ref().version() + "#" + s.ref().digest(), s);
            }
            return List.copyOf(out.values());
        }

        @Override
        public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
            List<AssetCard> out = new ArrayList<>();
            Map<String, Schema> next = new LinkedHashMap<>();
            for (Schema s : distinct()) {
                String asset = SchemaCard.asset(s.name(), s.ref().version(), issuer);
                if (next.containsKey(asset)) {
                    continue;   // one name and version with two digests: the first one stands, readers see one card
                }
                next.put(asset, s);
                String description = s.description().isBlank() ? "The schema " + s.ref().iri() + "@" + s.ref().version() : s.description();
                out.add(SchemaCard.build(group, issuer, now, ttl, s.name(), description, s.ref(), s.form(), "", 0, forms(s),
                        s.identity(), true, Map.of()));
            }
            byAsset.keySet().retainAll(next.keySet());
            byAsset.putAll(next);
            return out;
        }

        /**
         * The forms a schema's card serves beside its canonical one, in the renderers' order: JSON Schema first when the
         * canonical form is another one that maps to it, then every rendering derived from the JSON Schema.
         */
        private List<String> forms(Schema s) {
            List<String> forms = new ArrayList<>();
            if (!SchemaCard.CANONICAL.equals(s.form()) && !s.document().isEmpty()) {
                forms.add(SchemaCard.CANONICAL);
            }
            for (String form : renderers.keySet()) {
                if (!form.equals(s.form()) && render(s, form).isPresent()) {
                    forms.add(form);
                }
            }
            return forms;
        }

        private Optional<String> render(Schema s, String form) {
            if (s.document().isEmpty()) {
                return Optional.empty();   // a form that describes data (Turtle) derives no JSON Schema, so no renderings
            }
            if (SchemaCard.CANONICAL.equals(form)) {
                return Optional.of(canonicalJson(s.document()));
            }
            return derived.computeIfAbsent(s.ref().digest() + "|" + form, k -> {
                Function<Map<String, Object>, String> renderer = renderers.get(form);
                if (renderer == null) {
                    return Optional.empty();
                }
                try {
                    return Optional.ofNullable(renderer.apply(s.document()));
                } catch (IllegalArgumentException cannot) {
                    return Optional.empty();
                }
            });
        }

        @Override
        public QueryResult query(String asset, Map<String, String> parameters) {
            ItemsResult typed = queryItems(asset, parameters);
            return typed == null ? QueryResult.failed("no schema card " + asset + " is served here") : typed.toRows();
        }

        @Override
        public ItemsResult queryItems(String asset, Map<String, String> parameters) {
            Schema s = byAsset.get(asset);
            if (s == null) {
                return null;
            }
            Map<String, String> given = parameters == null ? Map.of() : parameters;
            for (String name : given.keySet()) {
                if (!SchemaCard.FORMAT.equals(name)) {
                    return ItemsResult.failed(s.ref(), "unknown-parameter", "a schema card takes only " + SchemaCard.FORMAT + ", not " + name);
                }
            }
            String format = given.getOrDefault(SchemaCard.FORMAT, "").strip();
            if (format.isEmpty() || s.form().equals(format)) {
                // the canonical document: canonical JSON for JSON Schema, the publisher's text for another form (a reader
                // takes the digest over the form's canonical bytes, so the text keeps its comments and layout)
                return ItemsResult.of(s.ref(), List.of(Item.of(s.form(),
                        Map.of("format", s.form(), "text", s.text(), "digest", s.ref().digest()))), null, null);
            }
            Optional<String> text = render(s, format);
            if (text.isEmpty()) {
                List<String> served = new ArrayList<>(List.of(s.form()));
                served.addAll(forms(s));
                return ItemsResult.failed(s.ref(), "invalid", "the schema card serves no " + format + "; it serves " + served);
            }
            return ItemsResult.of(s.ref(), List.of(Item.of(format,
                    Map.of("format", format, "text", text.get(), "digest", textDigest(text.get())))), null, null);
        }
    }

    // ------------------------------------------------------------------ checking items

    /**
     * The subset of JSON Schema 2020-12 a reader checks an item against: {@code type},
     * {@code required}, {@code properties}, {@code items}, {@code enum}, and the formats of the value
     * rules ({@code date}, {@code date-time}, {@code time}, {@code decimal}). Anything else is not
     * checked here, so a check never refuses what the schema allows.
     */
    static final class Schemas {

        private Schemas() {
        }

        @SuppressWarnings("unchecked")
        static void check(Map<String, Object> schema, Object value, String path, List<String> problems) {
            Object type = schema.get("type");
            if (type != null && !typeHolds(type, value)) {
                problems.add((path.isEmpty() ? "the item" : path) + " is not " + type);
                return;
            }
            Object choices = schema.get("enum");
            if (choices instanceof List<?> list && list.stream().noneMatch(c -> sameValue(c, value))) {
                problems.add((path.isEmpty() ? "the item" : path) + " is not one of " + list);
            }
            if (value instanceof String text && schema.get("format") instanceof String format && !formatHolds(format, text)) {
                problems.add(path + " is not a " + format + ": " + text);
            }
            if (value instanceof Map<?, ?> map) {
                if (schema.get("required") instanceof List<?> required) {
                    for (Object field : required) {
                        if (!map.containsKey(String.valueOf(field))) {
                            problems.add(join(path, String.valueOf(field)) + " is required");
                        }
                    }
                }
                if (schema.get("properties") instanceof Map<?, ?> properties) {
                    properties.forEach((name, sub) -> {
                        Object field = map.get(String.valueOf(name));
                        if (field != null && sub instanceof Map<?, ?> s) {
                            check((Map<String, Object>) s, field, join(path, String.valueOf(name)), problems);
                        }
                    });
                }
            }
            if (value instanceof List<?> list && schema.get("items") instanceof Map<?, ?> itemSchema) {
                for (int i = 0; i < list.size(); i++) {
                    check((Map<String, Object>) itemSchema, list.get(i), path + "[" + i + "]", problems);
                }
            }
        }

        private static String join(String path, String field) {
            return path.isEmpty() ? field : path + "." + field;
        }

        private static boolean typeHolds(Object type, Object value) {
            if (type instanceof List<?> types) {
                return types.stream().anyMatch(t -> typeHolds(t, value));
            }
            return switch (String.valueOf(type)) {
                case "string" -> value instanceof String;
                case "integer" -> value instanceof Long || value instanceof Integer || value instanceof BigInteger
                        || (value instanceof Double d && d == Math.rint(d) && !d.isInfinite());
                case "number" -> value instanceof Number;
                case "boolean" -> value instanceof Boolean;
                case "object" -> value instanceof Map<?, ?>;
                case "array" -> value instanceof List<?>;
                case "null" -> value == null;
                default -> true;
            };
        }

        private static boolean sameValue(Object a, Object b) {
            if (a instanceof Number x && b instanceof Number y) {
                return new BigDecimal(x.toString()).compareTo(new BigDecimal(y.toString())) == 0;
            }
            return Objects.equals(a, b);
        }

        private static boolean formatHolds(String format, String text) {
            try {
                switch (format) {
                    case "date" -> LocalDate.parse(text);
                    case "date-time" -> {
                        if (text.endsWith("Z") || text.endsWith("z")) {
                            Instant.parse(text.toUpperCase(java.util.Locale.ROOT));
                        } else {
                            OffsetDateTime.parse(text);
                        }
                    }
                    case "time" -> {
                        if (!text.matches("\\d{2}:\\d{2}(:\\d{2}(\\.\\d+)?)?([zZ]|[+-]\\d{2}:\\d{2})?")) {
                            return false;
                        }
                        LocalTime.parse(text.replaceAll("([zZ]|[+-]\\d{2}:\\d{2})$", ""));
                    }
                    case "decimal" -> new BigDecimal(text);
                    default -> {
                        return true;
                    }
                }
                return true;
            } catch (DateTimeParseException | NumberFormatException e) {
                return false;
            }
        }
    }
}
