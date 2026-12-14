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
import java.util.function.Predicate;

/**
 * Data cards (srad/a2ui-remix.md §6.3.5, D21, D22, RMX-T-05, RMX-T-08): an AssetCard of shape
 * {@code schema:<iri>@<version>} that names a schema by the digest of its canonical JSON Schema
 * 2020-12 document and serves the schema bundle on the content swarm. It is one more documented
 * convention of the card's open {@code access} map (SPEC §6.1a), like the component catalog card.
 *
 * <p>The static half builds the parts: {@link #digest} over the canonical-JSON bytes
 * ({@link #canonicalJson}), the bundle ({@link #bundle}), and the card ({@link #card}).
 *
 * <p>An instance resolves cards: local first through the advertisement cache, then a scoped
 * discovery query; it fetches the bundle through the fetch function it is given, checks the
 * canonical document against the card's digest, caches it by digest, and reports a
 * {@link Finding} when one IRI and version carry two digests, when a bundle fails its digest,
 * or when an item fails its schema. The fetch is a function so this module needs no content
 * swarm: {@code agentspaces-content} builds on this module, so a peer that runs a swarm passes
 * {@code root -> content.fetch(root)}'s bytes.
 */
public final class DataCards {

    /** The prefix of a data card's shape: {@code schema:<iri>@<version>}. */
    public static final String SHAPE_PREFIX = "schema:";
    /** The {@code access.kind} of a data card. */
    public static final String KIND = "schema";
    /** The canonical rendering's media type, JSON Schema 2020-12 (D22). */
    public static final String CANONICAL = "application/schema+json";
    /** The JSON-LD rendering's media type. */
    public static final String JSON_LD = "application/ld+json";
    /** The RDF/OWL with SHACL rendering's media type. */
    public static final String TURTLE = "text/turtle";
    /** The Java rendering's name. */
    public static final String JAVA = "java";
    /** The TypeScript rendering's name. */
    public static final String TYPESCRIPT = "typescript";
    /** The XML Schema rendering's name. */
    public static final String XSD = "xsd";
    /** The Avro rendering's media type. */
    public static final String AVRO = "application/vnd.apache.avro+json";

    /** The {@code access} keys of a data card (§6.3.5). */
    public static final String ACCESS_KIND = "kind";
    public static final String ACCESS_IRI = "iri";
    public static final String ACCESS_VERSION = "version";
    public static final String ACCESS_DIGEST = "digest";
    public static final String ACCESS_ROOT = "root";
    public static final String ACCESS_SIZE = "size";
    public static final String ACCESS_RENDERINGS = "renderings";
    public static final String ACCESS_IDENTITY = "identity";
    public static final String ACCESS_EXTENDS = "extends";
    public static final String ACCESS_SUPERSEDES = "supersedes";

    /** A data card's freshness: long, since a version never changes. */
    public static final String FRESHNESS = "P30D";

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
     * What a reader found wrong, reported and never guessed past (RMX-T-08, RMX-Q-SEC-09).
     *
     * @param kind    {@code conflict} (one IRI and version, two digests), {@code digest} (a bundle
     *                or a result that fails the card's digest), {@code issuer} (a result from
     *                another peer than the card's issuer), {@code schema} (an item that fails its
     *                schema), or {@code unresolved} (no card answers)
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
     * A resolved and verified data card.
     *
     * @param card       the card
     * @param ref        its schema reference
     * @param schema     the canonical JSON Schema document
     * @param renderings the bundle's renderings whose digests held, media type or name to text
     */
    public record Resolved(AssetCard card, SchemaRef ref, Map<String, Object> schema, Map<String, String> renderings) {
    }

    private final Cards cards;
    private final Fetcher fetcher;
    private final Consumer<Finding> findings;
    private final Predicate<PeerId> trustedIssuer;
    private final Map<String, Resolved> byDigest = new ConcurrentHashMap<>();
    private final Map<String, Set<String>> digestsById = new ConcurrentHashMap<>();
    private final Set<String> reported = ConcurrentHashMap.newKeySet();
    private final List<Finding> seen = Collections.synchronizedList(new ArrayList<>());

    /**
     * A resolver.
     *
     * @param cards         where cards are found
     * @param fetcher       the bytes behind a content root
     * @param findings      receives each finding once, beside {@link #findings()}
     * @param trustedIssuer whose cards count; {@code peer -> true} counts every admitted peer's
     */
    public DataCards(Cards cards, Fetcher fetcher, Consumer<Finding> findings, Predicate<PeerId> trustedIssuer) {
        this.cards = Objects.requireNonNull(cards, "cards");
        this.fetcher = Objects.requireNonNull(fetcher, "fetcher");
        this.findings = findings == null ? f -> { } : findings;
        this.trustedIssuer = trustedIssuer == null ? p -> true : trustedIssuer;
    }

    /** A resolver over a discovery service that counts every admitted peer's cards. */
    public DataCards(DiscoveryService discovery, Fetcher fetcher) {
        this(Cards.of(discovery, Duration.ofSeconds(2)), fetcher, null, null);
    }

    /** Every finding so far, in order. */
    public List<Finding> findings() {
        synchronized (seen) {
            return List.copyOf(seen);
        }
    }

    /**
     * Resolves a result's schema reference: the card of that IRI and version whose digest equals
     * the reference's, verified against its bundle.
     *
     * @param ref the reference from a result, a change or an invocation result
     * @return the verified card, or empty (with a finding) when none answers or none verifies
     */
    public Optional<Resolved> resolve(SchemaRef ref) {
        Objects.requireNonNull(ref, "ref");
        Resolved cached = byDigest.get(ref.digest());
        if (cached != null && cached.ref().iri().equals(ref.iri()) && cached.ref().version().equals(ref.version())) {
            return Optional.of(cached);
        }
        return resolve(ref.iri(), ref.version(), ref.digest());
    }

    /**
     * Resolves a data card by IRI and version: local first, then a scoped query. One IRI and version
     * with two digests is a conflict: it is reported, and this answers nothing rather than pick one.
     *
     * @param iri     the schema IRI
     * @param version the schema version
     * @return the verified card, or empty (with a finding)
     */
    public Optional<Resolved> resolve(String iri, String version) {
        return resolve(iri, version, null);
    }

    private Optional<Resolved> resolve(String iri, String version, String digest) {
        String shape = SHAPE_PREFIX + iri + "@" + version;
        List<AssetCard> found = candidates(cards.local(shape), iri, version);
        if (found.isEmpty() || (digest != null && found.stream().noneMatch(c -> digest.equals(digestOf(c))))) {
            found = candidates(cards.remote(shape), iri, version);
        }
        Set<String> digests = new LinkedHashSet<>();
        found.forEach(card -> digests.add(digestOf(card)));
        String id = iri + "@" + version;
        Set<String> known = digestsById.computeIfAbsent(id, k -> ConcurrentHashMap.newKeySet());
        known.addAll(digests);
        if (known.size() > 1 && reported.add("conflict:" + id + ":" + String.join(",", new java.util.TreeSet<>(known)))) {
            report(new Finding("conflict", iri, version, "the schema " + id + " is published with "
                    + known.size() + " digests", List.copyOf(new java.util.TreeSet<>(known)), ""));
        }
        List<AssetCard> chosen;
        if (digest != null) {
            chosen = found.stream().filter(c -> digest.equals(digestOf(c))).toList();
        } else if (known.size() > 1) {
            return Optional.empty();
        } else {
            chosen = found;
        }
        if (chosen.isEmpty()) {
            report(new Finding("unresolved", iri, version, "no data card answers for " + id
                    + (digest == null ? "" : " with digest " + digest), digest == null ? List.of() : List.of(digest), ""));
            return Optional.empty();
        }
        for (AssetCard card : chosen) {
            Optional<Resolved> verified = verify(card);
            if (verified.isPresent()) {
                return verified;
            }
        }
        return Optional.empty();
    }

    private List<AssetCard> candidates(List<AssetCard> cards, String iri, String version) {
        return cards.stream()
                .filter(card -> KIND.equals(card.access().get(ACCESS_KIND)))
                .filter(card -> iri.equals(card.access().get(ACCESS_IRI)) && version.equals(card.access().get(ACCESS_VERSION)))
                .filter(card -> trustedIssuer.test(card.issuer()))
                .filter(card -> !digestOf(card).isEmpty())
                .toList();
    }

    private static String digestOf(AssetCard card) {
        return card.access().getOrDefault(ACCESS_DIGEST, "");
    }

    /**
     * Fetches a card's bundle and checks it: the canonical document's digest must equal the card's,
     * and each other rendering's its own; a rendering that fails is left out with a finding. A
     * verified card is cached by digest, so cards with one IRI, version and digest share it.
     *
     * @param card a data card
     * @return the verified card, or empty (with a finding)
     */
    public Optional<Resolved> verify(AssetCard card) {
        Objects.requireNonNull(card, "card");
        String digest = digestOf(card);
        String iri = card.access().getOrDefault(ACCESS_IRI, "");
        String version = card.access().getOrDefault(ACCESS_VERSION, "");
        Resolved cached = byDigest.get(digest);
        if (cached != null) {
            return Optional.of(new Resolved(card, cached.ref(), cached.schema(), cached.renderings()));
        }
        String root = card.access().get(ACCESS_ROOT);
        if (root == null || root.isBlank()) {
            report(new Finding("unresolved", iri, version, "the data card names no bundle root", List.of(digest), ""));
            return Optional.empty();
        }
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
        renderings.put(CANONICAL, canonicalJson(bundle.schema()));
        bundle.renderings().forEach((name, rendering) -> {
            if (CANONICAL.equals(name)) {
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
        Resolved resolved = new Resolved(card, new SchemaRef(iri, version, digest), bundle.schema(),
                Collections.unmodifiableMap(renderings));
        byDigest.put(digest, resolved);
        digestsById.computeIfAbsent(iri + "@" + version, k -> ConcurrentHashMap.newKeySet()).add(digest);
        return Optional.of(resolved);
    }

    /**
     * Checks a typed result against the card it names (RMX-Q-SEC-09): the result must come from the
     * issuer of the asset's card, its schema must resolve to a verified data card with the same
     * digest, and each item that fails the schema is reported, its key named, without guessing a
     * type. The result's other items stand.
     *
     * @param result    the typed result
     * @param assetCard the card of the asset that was queried
     * @param issuer    the peer that wrote the result, as the space verified it
     * @return the findings, empty when the result holds
     */
    public List<Finding> check(DataResult result, AssetCard assetCard, PeerId issuer) {
        Objects.requireNonNull(result, "result");
        List<Finding> out = new ArrayList<>();
        SchemaRef ref = result.schema();
        if (ref == null) {
            return out;
        }
        if (assetCard != null && issuer != null && !assetCard.issuer().equals(issuer)) {
            out.add(report(new Finding("issuer", ref.iri(), ref.version(), "the result came from " + issuer.value()
                    + ", not the card's issuer " + assetCard.issuer().value(), List.of(ref.digest()), "")));
            return out;
        }
        Optional<Resolved> card = resolve(ref);
        if (card.isEmpty()) {
            out.add(new Finding("digest", ref.iri(), ref.version(), "no verified data card has the result's digest "
                    + ref.digest(), List.of(ref.digest()), ""));
            return out;
        }
        out.addAll(check(card.get(), result.items()));
        return out;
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

    private Finding report(Finding finding) {
        seen.add(finding);
        findings.accept(finding);
        return finding;
    }

    // ------------------------------------------------------------------ building

    /**
     * The digest a data card names: {@code sha256:} and the lower-case hex SHA-256 of the canonical
     * document's canonical-JSON bytes ({@link #canonicalJson}).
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
     * A schema bundle (§6.3.5): a manifest naming each rendering with its own digest, the canonical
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
            manifest.put("canonical", CANONICAL);
            Map<String, Object> files = new LinkedHashMap<>();
            files.put(CANONICAL, Map.of("digest", digest(schema), "text", canonicalJson(schema)));
            renderings.forEach((name, r) -> {
                if (!CANONICAL.equals(name)) {
                    files.put(name, Map.of("digest", r.digest(), "text", r.text()));
                }
            });
            manifest.put("renderings", files);
            return canonicalJson(manifest).getBytes(StandardCharsets.UTF_8);
        }

        /** Reads a bundle; the digests are checked by {@link DataCards#verify}. */
        @SuppressWarnings("unchecked")
        public static Bundle parse(byte[] bytes) {
            Map<String, Object> manifest = DataCards.parse(new String(bytes, StandardCharsets.UTF_8));
            Object files = manifest.get("renderings");
            if (!(files instanceof Map<?, ?> named)) {
                throw new IllegalArgumentException("no renderings");
            }
            Object canonical = named.get(CANONICAL);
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
                    String.valueOf(manifest.getOrDefault("version", "")), DataCards.parse(text), renderings);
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

    /**
     * A data card (§6.3.5).
     *
     * @param group       the group
     * @param issuer      the publishing peer
     * @param now         the issue instant
     * @param ttl         the card's time to live
     * @param name        the type's short name; the asset is {@code schema.<name>}
     * @param description what the type is
     * @param ref         the schema's IRI, version and digest
     * @param root        the bundle's content root, or empty when the group runs no swarm
     * @param size        the bundle's size in bytes
     * @param renderings  the forms in the bundle, the canonical one first
     * @param identity    the key fields
     * @param extras      further {@code access} keys, such as {@code extends} and {@code supersedes}
     * @return the card
     */
    public static AssetCard card(GroupId group, PeerId issuer, Instant now, Duration ttl, String name,
                                 String description, SchemaRef ref, String root, long size,
                                 List<String> renderings, List<String> identity, Map<String, String> extras) {
        Map<String, String> access = new LinkedHashMap<>();
        access.put("mode", "read-only");
        access.put(ACCESS_KIND, KIND);
        access.put(ACCESS_IRI, ref.iri());
        access.put(ACCESS_VERSION, ref.version());
        access.put(ACCESS_DIGEST, ref.digest());
        if (root != null && !root.isBlank()) {
            access.put(ACCESS_ROOT, root);
            access.put(ACCESS_SIZE, Long.toString(size));
        }
        List<String> forms = new ArrayList<>();
        forms.add(CANONICAL);
        (renderings == null ? List.<String>of() : renderings).stream().filter(f -> !CANONICAL.equals(f)).forEach(forms::add);
        access.put(ACCESS_RENDERINGS, String.join(",", forms));
        if (identity != null && !identity.isEmpty()) {
            access.put(ACCESS_IDENTITY, String.join(",", identity));
        }
        if (extras != null) {
            extras.forEach(access::putIfAbsent);
        }
        String asset = "schema." + name;
        return new AssetCard("aspace://" + group.value() + "/asset/" + asset + "@" + ref.version(), issuer, group, now,
                ttl, asset, ref.iri(), description == null ? "" : description, ref.shape(), FRESHNESS, Map.of(), access);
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
