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
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.SpaceEvent;
import ai.badmonkey.agentspaces.api.space.Subscription;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataQuery;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataResult;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;

/**
 * The agent side of {@code aspace:cap/data-query} (ENTERPRISE §3): fetch data
 * by asset name and parameters, local-first. A live result under the same
 * canonical hash answers immediately and costs the source system nothing;
 * otherwise the client writes a query entry and awaits the connector's result.
 * The counters make the economics observable: {@code cacheHits} is money the
 * abstraction returned.
 */
public final class DataQueryClient {

    /**
     * One fetch's answer.
     *
     * @param result       the result entry
     * @param fromCache    whether a live space result answered with no new query
     * @param confirmation whether the result stands (PT-Q-03)
     * @param writer       who wrote the result entry, as the space verified it (its signer), so a reader checks the issuer
     *                     of a typed result against its data card with the entry's own writer (srad/a2ui-remix.md D23,
     *                     RMX-Q-SEC-09); null when the answer was made without a space entry
     * @param findings     what the default check of a typed result found ({@link SchemaCards#checked}, srad/a2ui-remix.md
     *                     §6.8, Phase C decision 2): empty when it held, when the result is text rows, or when the read
     *                     opted out of the check
     */
    public record Fetched(DataResult result, boolean fromCache, java.util.concurrent.CompletionStage<Confirmation> confirmation,
                          AgentId writer, List<SchemaCards.Finding> findings) {

        public Fetched {
            findings = findings == null ? List.of() : List.copyOf(findings);
        }

        /** A fetch with its writer, before any check. */
        public Fetched(DataResult result, boolean fromCache, java.util.concurrent.CompletionStage<Confirmation> confirmation,
                       AgentId writer) {
            this(result, fromCache, confirmation, writer, List.of());
        }

        /** A result that needs no confirmation: written by a guarded take, or read before provisional takes. */
        public Fetched(DataResult result, boolean fromCache) {
            this(result, fromCache, CompletableFuture.completedFuture(Confirmation.CONFIRMED));
        }

        /** A result whose writer is not known to the caller. */
        public Fetched(DataResult result, boolean fromCache, java.util.concurrent.CompletionStage<Confirmation> confirmation) {
            this(result, fromCache, confirmation, null);
        }

        /**
         * The result's items (SPEC §6.1a): the typed items when the provider answered
         * typed, else one item per text row, with an empty key and the row's text as its value, so a
         * reader of a mixed fleet reads both alike. Tombstones are kept; filter on
         * {@link DataQueryEntries.Item#deleted()}.
         */
        public java.util.List<DataQueryEntries.Item> items() {
            if (result.typed() || result.rows() == null) {
                return result.items();
            }
            return result.rows().stream()
                    .map(row -> DataQueryEntries.Item.of("", new java.util.LinkedHashMap<String, Object>(row)))
                    .toList();
        }

        /**
         * Each live item's value as a Java type, such as a record whose components name the fields
         * ({@link DataQueryEntries.Item#as(Class)}); tombstones are left out.
         */
        public <T> java.util.List<T> as(Class<T> type) {
            return items().stream().filter(item -> !item.deleted()).map(item -> item.as(type)).toList();
        }
    }

    /**
     * Whether a result stands (srad/provisional-take.md PT-Q-03). A connector that answers provisionally writes its
     * result before its take's race is judged; if the take lost, the connector withdraws the result, and the caller
     * that used it drops it and asks again (the winner's answer of the same query is then found by its hash).
     */
    public enum Confirmation {
        /** No withdrawal within the retraction window: the result stands. */
        CONFIRMED,
        /** The connector's take lost its race and withdrew this result: drop what was taken from it and ask again. */
        RETRACTED
    }

    /** The settle window plus a margin for the withdrawal to arrive (decision 2: the default 200 ms window and 100 ms). */
    public static final Duration DEFAULT_RETRACTION_WINDOW = Duration.ofMillis(300);
    private volatile Duration retractionWindow = DEFAULT_RETRACTION_WINDOW;
    /** How the confirmation waits its window: the system's time unless a test's virtual time is given (thread policy, EL-X-07). */
    private volatile ai.badmonkey.agentspaces.common.time.TimeSource time = ai.badmonkey.agentspaces.common.time.TimeSource.system();

    /** Sets the time the confirmation waits by: a test's virtual time; the system's by default. */
    public DataQueryClient timeSource(ai.badmonkey.agentspaces.common.time.TimeSource time) {
        this.time = Objects.requireNonNull(time, "time");
        return this;
    }

    /** Sets the retraction window: the data space's settle window plus a margin. */
    public DataQueryClient retractionWindow(Duration window) {
        this.retractionWindow = Objects.requireNonNull(window, "window");
        return this;
    }

    /** How long the default schema card resolver waits for a schema card's issuer to answer its query. */
    public static final Duration DEFAULT_SCHEMA_WAIT = Duration.ofSeconds(5);
    /** The resolver of the default check; null until set or first needed. */
    private volatile SchemaCards schemaCards;
    /** Whether typed results are checked by default (srad/a2ui-remix.md §6.8, Phase C decision 2). */
    private volatile boolean checkSchemas = true;

    /**
     * Sets the schema card resolver the default check of typed results uses (srad/a2ui-remix.md §6.8, Phase C decision 2).
     * A client given none resolves no schema card: it still checks a result's issuer and declaration, and every digest is
     * {@code unresolved}, so the result stands unchecked against its schema. Give it one, or {@link #schemaCards(DiscoveryService)},
     * to check digests and items too.
     *
     * @param resolver the resolver
     * @return this client
     */
    public DataQueryClient schemaCards(SchemaCards resolver) {
        this.schemaCards = Objects.requireNonNull(resolver, "resolver");
        return this;
    }

    /**
     * Sets the default check's resolver to one over a discovery service: every admitted peer's schema cards, local first,
     * read by query through this client (unchecked, as a schema card's own answer is), waiting
     * {@link #DEFAULT_SCHEMA_WAIT} for an issuer.
     *
     * @param discovery the group's discovery service
     * @return this client
     */
    public DataQueryClient schemaCards(ai.badmonkey.agentspaces.discovery.DiscoveryService discovery) {
        Objects.requireNonNull(discovery, "discovery");
        return schemaCards(new SchemaCards(SchemaCards.Cards.of(discovery, Duration.ofSeconds(2)), null,
                SchemaCards.Querier.of(this, DEFAULT_SCHEMA_WAIT), null, null));
    }

    /** The resolver of the default check: the one set, else one that resolves no card. */
    public SchemaCards schemaCards() {
        SchemaCards resolver = schemaCards;
        if (resolver == null) {
            synchronized (this) {
                if (schemaCards == null) {
                    schemaCards = new SchemaCards(new SchemaCards.Cards() {
                        @Override
                        public List<AssetCard> local(String shape) {
                            return List.of();
                        }

                        @Override
                        public List<AssetCard> remote(String shape) {
                            return List.of();
                        }
                    }, null, null, null, null);
                }
                resolver = schemaCards;
            }
        }
        return resolver;
    }

    /**
     * Turns the default check of typed results off or on for every read of this client (the opt-out of srad/a2ui-remix.md
     * §6.8, Phase C decision 2); a single read opts out with the {@code check} argument of {@code items}.
     *
     * @param check false to return typed results as they came
     * @return this client
     */
    public DataQueryClient checkSchemas(boolean check) {
        this.checkSchemas = check;
        return this;
    }

    private final Space dataSpace;
    private final String requester;
    /** Whether a result written by {@code issuer} for {@code asset} is trusted. */
    private final BiPredicate<AgentId, String> trust;
    private final AtomicInteger cacheHits = new AtomicInteger();
    private final AtomicInteger queriesSent = new AtomicInteger();

    /**
     * Creates a client that accepts a result from any admitted peer. Suitable
     * for a fleet where every member is trusted to answer honestly; a fleet
     * that is not should name its connectors via
     * {@link #DataQueryClient(Space, String, Set)}.
     *
     * @param dataSpace the space queries and results flow through
     * @param requester the asking agent's name, stamped into queries
     */
    public DataQueryClient(Space dataSpace, String requester) {
        this(dataSpace, requester, Set.of());
    }

    /**
     * Creates a client that consumes only results written by the named
     * connector peers (ASF-009): a result forged by any other admitted peer is
     * ignored, for both the cache check and the awaited answer. The trusted
     * peers come from the connectors' signed {@code AssetCard}s
     * ({@code card.issuer()}), discovered through the group's discovery
     * service.
     *
     * @param dataSpace         the space queries and results flow through
     * @param requester         the asking agent's name, stamped into queries
     * @param trustedConnectors connector peers whose results to accept; empty
     *                          accepts any peer's result
     */
    public DataQueryClient(Space dataSpace, String requester, Set<PeerId> trustedConnectors) {
        this(dataSpace, requester, trustOf(Set.copyOf(trustedConnectors)));
    }

    /**
     * Creates a client whose trust in a result is the fleet's {@link Authorizer}
     * (TODO-EFG §4, TODO item 6): a {@code DataResult} counts — for the cache
     * check and for the awaited answer — only when its space-authenticated
     * issuer's peer is permitted {@code CONNECTOR_SERVE} for
     * {@code result.asset()}. Under the OIDC profiles that is the identity
     * provider's {@code aspace:connector-serve:<asset>} scope; under the
     * membership profiles it is admission plus any {@code connector-serve}
     * grant. The trusted-set constructor remains for fleets that name their
     * connectors directly.
     *
     * @param dataSpace  the space queries and results flow through
     * @param requester  the asking agent's name, stamped into queries
     * @param authorizer decides {@code CONNECTOR_SERVE} per result issuer and asset
     */
    public DataQueryClient(Space dataSpace, String requester, Authorizer authorizer) {
        this(dataSpace, requester, authorizedBy(Objects.requireNonNull(authorizer, "authorizer")));
    }

    private DataQueryClient(Space dataSpace, String requester,
                            BiPredicate<AgentId, String> trust) {
        this.dataSpace = Objects.requireNonNull(dataSpace, "dataSpace");
        this.requester = Objects.requireNonNull(requester, "requester");
        this.trust = trust;
    }

    private static BiPredicate<AgentId, String> trustOf(Set<PeerId> trustedConnectors) {
        return (issuer, asset) -> trustedConnectors.isEmpty()
                || trustedConnectors.contains(issuer.peer());
    }

    private static BiPredicate<AgentId, String> authorizedBy(Authorizer authorizer) {
        return (issuer, asset) -> authorizer.permits(issuer.peer(),
                Authorizer.Operation.CONNECTOR_SERVE, asset == null ? "" : asset);
    }

    /**
     * Fetches one asset query, pull-once.
     *
     * @param asset      the asset name from its card
     * @param parameters the query parameters
     * @param timeout    how long to wait for a connector when the cache misses
     * @return the answer, or empty when no connector answered in time
     */
    public Optional<Fetched> fetch(String asset, Map<String, String> parameters,
                                   Duration timeout) {
        return fetch(asset, parameters, List.of(), null, timeout);
    }

    /**
     * Fetches one asset query asking for typed items (SPEC §6.1a): the query
     * names {@code items} in {@code accepts}, so a provider that answers typed returns items under a
     * hash of their own. Use it for an asset whose card lists {@code items} in its {@code results}
     * key; {@link #items(AssetCard, Map, Duration)} checks the card for you, and a provider that
     * predates typed results drops a query whose hash covers {@code accepts}.
     *
     * @param asset      the asset name from its card
     * @param parameters the query parameters
     * @param timeout    how long to wait for a connector when the cache misses
     * @return the answer, or empty when no connector answered in time
     */
    public Optional<Fetched> items(String asset, Map<String, String> parameters, Duration timeout) {
        return items(asset, parameters, timeout, checkSchemas);
    }

    /**
     * {@link #items(String, Map, Duration)}, checked or not. With no card there is no issuer or declaration check: the
     * digest and the items are checked ({@link SchemaCards#checked}).
     *
     * @param check false to return the result as it came (the opt-out of srad/a2ui-remix.md §6.8, Phase C decision 2)
     */
    public Optional<Fetched> items(String asset, Map<String, String> parameters, Duration timeout, boolean check) {
        Optional<Fetched> f = fetch(asset, parameters, List.of(DataQueryEntries.ITEMS), null, timeout);
        return check ? f.map(got -> checked(got, null, parameters)) : f;
    }

    /**
     * Fetches one asset query through its card (SPEC §6.1a): asks
     * for typed items when the card lists {@code items} in its {@code results} key, and text rows
     * otherwise, so a provider that predates typed results still answers; and accepts a result only
     * from the card's issuer, on top of this client's own trust rule. Read the answer with
     * {@link Fetched#items()} or {@link Fetched#as(Class)}, which read both forms.
     *
     * <p>A typed answer is checked by default (srad/a2ui-remix.md §6.8, Phase C decision 2; {@link SchemaCards#checked}):
     * the result entry's verified writer against the card's issuer, the result's schema against the card's
     * {@code conformsTo}, its digest against a verified schema card ({@link #schemaCards(SchemaCards)}), and each item
     * against the schema, an aggregate's excepted. A result that fails is refused (no items, error code
     * {@code untrusted-result}); an item that fails its schema is left out; {@link Fetched#findings()} says what was found.
     * {@link #checkSchemas(boolean)} or {@link #items(AssetCard, Map, Duration, boolean)} opts out.
     *
     * @param card       the asset's card
     * @param parameters the query parameters
     * @param timeout    how long to wait for a connector when the cache misses
     * @return the answer, or empty when no connector answered in time
     */
    public Optional<Fetched> items(AssetCard card, Map<String, String> parameters, Duration timeout) {
        return items(card, parameters, timeout, checkSchemas);
    }

    /**
     * {@link #items(AssetCard, Map, Duration)}, checked or not.
     *
     * @param check false to return the result as it came (the opt-out of srad/a2ui-remix.md §6.8, Phase C decision 2)
     */
    public Optional<Fetched> items(AssetCard card, Map<String, String> parameters, Duration timeout, boolean check) {
        Objects.requireNonNull(card, "card");
        List<String> accepts = answersItems(card) ? List.of(DataQueryEntries.ITEMS) : List.of();
        Optional<Fetched> f = fetch(card.asset(), parameters, accepts, card.issuer(), timeout);
        return check ? f.map(got -> checked(got, card, parameters)) : f;
    }

    /**
     * Fetches one asset query in one of the schemas its data card lists (SPEC §6.1a, srad/a2ui-remix.md §6.3.6 L4): the
     * query names {@code items} and {@code schema:<iri>@<version>} in {@code accepts}, so the provider answers in that
     * schema or refuses with {@code unknown-schema}; and the answer is accepted from the card's issuer only. A card whose
     * {@code results} key does not list {@code items} answers no typed results, so it is asked as
     * {@link #items(AssetCard, Map, Duration)} asks it, for text rows, whose result names no schema (T3 of the 2026-12-15
     * review: a provider that predates typed results drops a query whose hash covers {@code accepts}, so the asker waited
     * out its timeout for nothing).
     *
     * @param card       the asset's data card
     * @param parameters the query parameters
     * @param schema     the schema wanted, one of the card's {@code conformsTo} (its digest is not sent)
     * @param timeout    how long to wait for a connector when the cache misses
     * @return the answer, or empty when no connector answered in time
     */
    public Optional<Fetched> items(AssetCard card, Map<String, String> parameters, DataQueryEntries.SchemaRef schema,
                                   Duration timeout) {
        return items(card, parameters, schema, timeout, checkSchemas);
    }

    /**
     * {@link #items(AssetCard, Map, DataQueryEntries.SchemaRef, Duration)}, checked or not.
     *
     * @param check false to return the result as it came (the opt-out of srad/a2ui-remix.md §6.8, Phase C decision 2)
     */
    public Optional<Fetched> items(AssetCard card, Map<String, String> parameters, DataQueryEntries.SchemaRef schema,
                                   Duration timeout, boolean check) {
        Objects.requireNonNull(card, "card");
        if (!answersItems(card)) {
            return items(card, parameters, timeout, check);   // the results gate: text rows, never a hash the provider drops
        }
        List<String> accepts = List.of(DataQueryEntries.ITEMS, DataQueryEntries.acceptSchema(schema));
        Optional<Fetched> f = fetch(card.asset(), parameters, accepts, card.issuer(), timeout);
        return check ? f.map(got -> checked(got, card, parameters)) : f;
    }

    /** A fetch as the default check leaves it: the result to use and the findings (srad/a2ui-remix.md §6.8, decision 2). */
    private Fetched checked(Fetched got, AssetCard card, Map<String, String> parameters) {
        if (!got.result().typed()) {
            return got;
        }
        SchemaCards.Checked c = schemaCards().checked(got.result(), card == null ? null : DataCard.of(card),
                got.writer() == null ? null : got.writer().peer(), parameters);
        return new Fetched(c.result(), got.fromCache(), got.confirmation(), got.writer(), c.findings());
    }

    /** Whether a card's {@code results} key lists typed items. */
    public static boolean answersItems(AssetCard card) {
        String listed = card.access().get(DataQueryEntries.RESULTS);
        if (listed == null || listed.isBlank()) {
            return false;
        }
        return java.util.Arrays.stream(listed.split(",")).map(String::trim).anyMatch(DataQueryEntries.ITEMS::equals);
    }

    private Optional<Fetched> fetch(String asset, Map<String, String> parameters, List<String> accepts,
                                    PeerId issuer, Duration timeout) {
        Objects.requireNonNull(asset, "asset");
        Objects.requireNonNull(parameters, "parameters");
        String hash = DataQueryEntries.canonicalHash(asset, parameters, accepts);
        Template<DataResult> results =
                Template.of(DataResult.class).where("queryHash", eq(hash));
        BiPredicate<AgentId, DataResult> from = issuer == null
                ? this::trusted : (by, result) -> by.peer().equals(issuer) && trusted(by, result);
        Optional<Space.Entry<DataResult>> live = readTrustedEntry(results, from);
        if (live.isPresent()) {
            cacheHits.incrementAndGet();
            return Optional.of(new Fetched(live.get().value(), true, confirmationOf(live.get(), results), live.get().issuer()));
        }
        // Subscribe before writing the query so the answer cannot slip between
        // the write and the wait; the listener applies the same issuer filter.
        CompletableFuture<Space.Entry<DataResult>> answer = new CompletableFuture<>();
        try (Subscription sub = dataSpace.notify(results, event -> {
            if (event.kind() == SpaceEvent.Kind.WRITTEN
                    && from.test(event.issuer(), event.entry())) {
                readTrustedEntry(results, from).ifPresent(answer::complete);   // the entry with its id and tags
            }
        }, Lease.of(timeout.plus(Duration.ofMinutes(1))))) {
            queriesSent.incrementAndGet();
            dataSpace.write(new DataQuery(hash, asset, Map.copyOf(parameters), requester, accepts),
                    Lease.of(Duration.ofMinutes(1)));
            // The result may have landed between the cache check and the
            // subscription; re-check once now that we are subscribed.
            readTrustedEntry(results, from).ifPresent(answer::complete);
            Space.Entry<DataResult> got = await(answer, results, from, timeout);
            return Optional.of(new Fetched(got.value(), false, confirmationOf(got, results), got.issuer()));
        } catch (TimeoutException e) {
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        } catch (java.util.concurrent.ExecutionException e) {
            return Optional.empty(); // cannot happen: only complete() is used
        }
    }

    /** How often the wait re-reads the space for a result whose block has not yet arrived. */
    private static final Duration READ_THROUGH_INTERVAL = Duration.ofMillis(100);

    /**
     * Waits for the subscription to deliver the result, re-reading the space
     * between checks. A bulk result travels content-addressed (spec §6.1a):
     * its record arrives before its block, and the event stream only fires
     * once the block is held locally, so the periodic read is what pulls the
     * block through the {@code BlockExchange} and completes the answer.
     */
    private Space.Entry<DataResult> await(CompletableFuture<Space.Entry<DataResult>> answer,
                             Template<DataResult> results, BiPredicate<AgentId, DataResult> from, Duration timeout)
            throws InterruptedException, TimeoutException,
            java.util.concurrent.ExecutionException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                throw new TimeoutException("no connector answered within " + timeout);
            }
            try {
                return answer.get(Math.min(remaining, READ_THROUGH_INTERVAL.toNanos()),
                        TimeUnit.NANOSECONDS);
            } catch (TimeoutException slice) {
                readTrustedEntry(results, from).ifPresent(answer::complete);
            }
        }
    }

    private Optional<Space.Entry<DataResult>> readTrustedEntry(Template<DataResult> template,
                                                               BiPredicate<AgentId, DataResult> from) {
        try {
            return dataSpace.readAllEntries(template, 16).stream()
                    .filter(r -> from.test(r.issuer(), r.value()))
                    .findFirst();
        } catch (UnsupportedOperationException noEntries) {
            // a space that offers no entry view (a wrapper of the older API): its results carry no tags, so none is
            // provisional to this client, and each is confirmed at once
            return dataSpace.readAllIssued(template, 16).stream()
                    .filter(r -> from.test(r.issuer(), r.entry()))
                    .findFirst()
                    .map(r -> (Space.Entry<DataResult>) new Plain(r.entry(), r.issuer(), r.attestation()));
        }
    }

    /** A result read through a space with no entry view: no id, no tags, so never provisional to this client. */
    private record Plain(DataResult value, AgentId issuer, Space.Attestation attestation) implements Space.Entry<DataResult> {
        @Override
        public ai.badmonkey.agentspaces.api.entry.EntryId entryId() {
            return null;
        }

        @Override
        public Map<String, String> tags() {
            return Map.of();
        }

        @Override
        public ai.badmonkey.agentspaces.api.entry.LeaseInfo lease() {
            return null;
        }

        @Override
        public ai.badmonkey.agentspaces.common.hlc.HlcTimestamp issued() {
            return null;
        }
    }

    /**
     * PT-Q-03: a result a connector wrote provisionally is confirmed once the retraction window passes with it still
     * there, off the caller's path; any other is confirmed at once.
     */
    private java.util.concurrent.CompletionStage<Confirmation> confirmationOf(Space.Entry<DataResult> got, Template<DataResult> results) {
        if (!"provisional".equals(got.tags().get("aspace.take"))) {
            return CompletableFuture.completedFuture(Confirmation.CONFIRMED);
        }
        CompletableFuture<Confirmation> confirmed = new CompletableFuture<>();
        Duration window = retractionWindow;
        Thread.ofVirtual().name("confirm-" + requester).start(() -> {
            try {
                time.sleep(window);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            boolean stands = dataSpace.readAllEntries(results, 64).stream().anyMatch(e -> e.entryId().equals(got.entryId()));
            confirmed.complete(stands ? Confirmation.CONFIRMED : Confirmation.RETRACTED);
        });
        return confirmed;
    }

    /**
     * PT-Q-04: a result the caller may act on irreversibly. Waits for the answer's confirmation; if it was withdrawn,
     * asks once more, which finds the winner's answer of the same query by its hash.
     */
    public Optional<Fetched> fetchConfirmed(String asset, Map<String, String> parameters, Duration timeout) {
        for (int attempt = 0; attempt < 2; attempt++) {
            Optional<Fetched> f = fetch(asset, parameters, timeout);
            if (f.isEmpty()) {
                return f;
            }
            Confirmation c = f.get().confirmation().toCompletableFuture().join();
            if (c == Confirmation.CONFIRMED) {
                return f;
            }
        }
        return Optional.empty();
    }

    private boolean trusted(AgentId issuer, DataResult result) {
        return trust.test(issuer, result == null ? null : result.asset());
    }

    /** Fetches answered by a live space result, with no source execution. */
    public int cacheHits() {
        return cacheHits.get();
    }

    /** Fetches that wrote a query entry for a connector to execute. */
    public int queriesSent() {
        return queriesSent.get();
    }
}
