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
import ai.badmonkey.agentspaces.api.space.Matchers;
import ai.badmonkey.agentspaces.api.space.EntryHandle;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.SpaceEvent;
import ai.badmonkey.agentspaces.api.space.Subscription;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocation;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocationResult;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.AssetChange;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataQuery;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataResult;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.AdvertisementSigner;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;

/**
 * Runs one connector (ENTERPRISE §6): publishes the provider's AssetCards
 * under leases so agents can discover the holdings, and serves the
 * {@code aspace:cap/data-query} protocol from the data space with pull-once
 * semantics: before executing against the source, the runtime checks whether a
 * live result for the same canonical hash already exists, and an existing
 * result costs the source nothing. Each asset's card declares its freshness
 * window, and that window is the result entry's lease, so staleness policy is
 * data the connector operator sets per asset rather than code. A window of zero
 * or less ({@code PT0S}) declares the asset always live: each of its queries
 * reads the source, and its results live a few seconds, long enough to arrive.
 *
 * <p>A provider that is also a {@link MaterializingAssetProvider} gets the
 * push style too (spec §6.1a): the runtime writes each change the provider
 * emits into the change space as an {@link AssetChange} under the same
 * per-asset freshness lease, so the lease is the retention policy and
 * subscribers see the source's events through {@code Space.notify}.
 *
 * <p>The runtime also serves {@code aspace:cap/asset-invoke}
 * (srad/agentspaces-js.md JS-C-03, appendix F) from the invocation space
 * (the data space unless {@link #invocationSpace(Space)} names another): an
 * {@link AssetInvocation} for an advertised asset is taken under the claim
 * lattice with a lease, run through {@link AssetProvider#invoke} only when
 * the asset's card lists the operation in {@code invoke-ops} (JS-C-07) and,
 * under an authorizer, only when the requesting peer is permitted
 * {@code CONNECTOR_INVOKE} in {@code <asset>:<operation>} (JS-C-02); the
 * {@link AssetInvocationResult} is written and the take completed. An
 * invocation answered once is remembered for {@link #invocationRetention}
 * so a retry under the same id never runs the target here a second time.
 */
public final class ConnectorRuntime implements AutoCloseable {

    private static final System.Logger LOG =
            System.getLogger(ConnectorRuntime.class.getName());

    private final Space dataSpace;
    private final Space changeSpace;
    private final DiscoveryService discovery;
    private final PeerIdentity identity;
    private final String connectorName;
    private final AssetProvider provider;
    private final GroupId group;
    private final InstantSource clock;
    /**
     * Move when this connector's advertised assets change (srad/agentspaces-event-loop.md §10.35): the serve loop and
     * the invoke loop, with no asset to take for, each wait on its own, on the clock's time source, instead of
     * sleeping a second at a time. One each, so one loop's deadline never wakes the other.
     */
    private final ai.badmonkey.agentspaces.common.time.ChangeSignal serveAssets;
    private final ai.badmonkey.agentspaces.common.time.ChangeSignal invokeAssets;
    private final Duration defaultFreshness;
    private final AdvertisementSigner signer = new AdvertisementSigner();
    private final Map<String, Duration> freshnessByAsset = new java.util.concurrent.ConcurrentHashMap<>();
    private final AtomicInteger executed = new AtomicInteger();
    private final AtomicInteger typedAnswers = new AtomicInteger();
    private final AtomicInteger servedFromSpace = new AtomicInteger();
    private final AtomicInteger materialized = new AtomicInteger();
    private final AtomicInteger invoked = new AtomicInteger();
    private final AtomicInteger refused = new AtomicInteger();
    private final AtomicInteger repeated = new AtomicInteger();
    private final AtomicInteger mirrored = new AtomicInteger();
    private final AtomicInteger renewals = new AtomicInteger();
    private final AtomicInteger withdrawn = new AtomicInteger();
    /** How many cards close() withdrew. */
    private final AtomicInteger cardsWithdrawn = new AtomicInteger();
    /** Orders card publication against the withdrawal on close, so no refresh republishes a withdrawn card. */
    private final Object cardLock = new Object();
    /**
     * Serializes {@link #refreshCards()}: hosts call it from several paths (a scheduler, ContentStore), and an older
     * refresh finishing after a newer one must not leave its asset list in {@link #currentAssets} (review ca809187).
     * Taken before {@link #cardLock}, never while holding it.
     */
    private final Object refreshLock = new Object();
    /** This connector's live query results by asset, so a source change can withdraw them (CC-L-09). */
    private final Map<String, List<Issued>> resultsByAsset = new ConcurrentHashMap<>();
    /** When set, the peers that serve the same assets as replicas of this connector (CC-L-08). */
    private volatile Predicate<PeerId> replicas;
    private Subscription mirror;
    /** The operations each advertised asset's card allows (appendix F {@code invoke-ops}). */
    private final Map<String, Set<String>> invokeOpsByAsset = new ConcurrentHashMap<>();
    /** The cards this connector advertises, by asset, for the source gate's {@code hitl.<operation>} (SPEC §6.1a conventions). */
    private final Map<String, AssetCard> cardsByAsset = new ConcurrentHashMap<>();
    /**
     * The assets the last {@link #refreshCards()} described and was permitted to advertise: the only cards the replica
     * watch may republish. {@link #cardsByAsset} keeps every card ever published (close withdraws a refused card that is
     * still live), so an asset refused or no longer described must not come back from it (review 255e0b99).
     */
    private volatile Set<String> currentAssets = Set.of();
    /** Set once close() has withdrawn the cards, so a second close does not list them again (review 255e0b99). */
    private boolean cardsClosed;
    private volatile ai.badmonkey.agentspaces.connect.hitl.ApprovalGate approvalGate;
    /** Operations the owner serves itself (a desk's {@code ask}, answered hours later); the invoke loop never takes them. */
    private volatile Set<String> selfServed = Set.of();
    /** Answered invocations by id, kept for {@link #invocationRetention} so a retry never re-runs the target. */
    private final Map<String, Answered> answered = new ConcurrentHashMap<>();
    /**
     * Answered invocations whose completion the space refused, so this connector wrote no result for them: a
     * replica's result for one of these is still mirrored, although the id is answered here (R2, 2026-11-16).
     */
    private final Set<String> owedMirror = ConcurrentHashMap.newKeySet();
    /** Orders a mirror written by the event thread against one written by the invoke loop, so an id gets one. */
    private final Object mirrorLock = new Object();
    /** Optional (TODO-EFG §4): when set, only assets this connector's own peer is
     * permitted {@code CONNECTOR_SERVE} for are advertised. */
    private volatile Authorizer authorizer;
    private volatile Space invocationSpace;
    /**
     * The default claim lease of a running invocation (srad/agentspaces-event-loop.md EL-E-08): renewed at half the
     * lease while the operation runs ({@code runHeld}), so 30 s exceeds the 15 s cycle that renews it.
     */
    public static final Duration DEFAULT_INVOKE_LEASE = Duration.ofSeconds(30);
    /**
     * The lease of a failed query's or invocation's result (EL-E-09): never renewed, a short life so a retry reaches
     * the source again soon; not a liveness TTL.
     */
    public static final Duration FAILURE_RESULT_LEASE = Duration.ofSeconds(30);
    /**
     * The lease of a result that is not final ({@link #notFinal}: {@code approval-pending}, {@code unavailable}): a few
     * seconds, long enough to reach a requester on a replica, short enough that a retry under the same id reaches the
     * source again soon (task 13982aba).
     */
    public static final Duration NOT_FINAL_RESULT_LEASE = Duration.ofSeconds(5);
    /**
     * The lease of a result or change of an always-live asset, one whose card declares a freshness of zero or less
     * ({@code PT0S}), which no lease can carry: a few seconds, long enough to reach a requester on a replica. Such an
     * asset's queries are never answered from an earlier result: each one reads the source.
     */
    static final Duration MIN_RESULT_LEASE = Duration.ofSeconds(5);
    /** The take lease of a query this connector answers (srad/agentspaces-event-loop.md §3.11). */
    public static final Duration QUERY_TAKE_LEASE = Duration.ofMinutes(1);
    /** How many times a query is answered again when its asset changed while it was answered (§10.22). */
    private static final int ANSWER_RETRIES = 3;
    /**
     * The longest lease of the answer that stands after {@link #ANSWER_RETRIES}, when its
     * asset changed while each answer was read. A burst of changes then leaves no stale answer beyond it.
     */
    public static final Duration CAPPED_ANSWER_LEASE = Duration.ofSeconds(2);
    /**
     * Each asset's change count, against the race of a change landing during a read, bumped by {@link #withdrawResults(String)}. An answer notes
     * it before it reads the source and looks again once its result is registered: a change that landed in between
     * found nothing yet to withdraw, so the answer withdraws its own result and answers again.
     */
    private final Map<String, java.util.concurrent.atomic.AtomicLong> changesByAsset = new ConcurrentHashMap<>();
    private volatile Duration invokeLease = DEFAULT_INVOKE_LEASE;
    private volatile Duration invocationRetention = Duration.ofHours(24);
    /** Default concurrent invocation limit per connector (task f6a559fc; pure JDK, Spring TaskExecutor injectable). */
    public static final int DEFAULT_INVOKE_CONCURRENCY = 8;
    private static final int KEY_STRIPES = 64;
    private static final Set<String> READ_OPS = Set.of("read", "query", "search", "find", "list");
    private volatile int invokeConcurrency = DEFAULT_INVOKE_CONCURRENCY;
    private volatile java.util.concurrent.Executor invokeExecutor;
    private java.util.concurrent.ExecutorService ownedInvokeExecutor;
    private volatile java.util.concurrent.Semaphore invokePermits;
    private volatile int invokePermitsMax;
    private volatile boolean externalInvokeDispatch;
    /** In-flight invocations by id, preventing concurrent duplicate execution of the same invocationId (P1). */
    private final Map<String, java.util.concurrent.CompletableFuture<AssetInvocationResult>> inFlight = new ConcurrentHashMap<>();
    /** Per-stripe serial queues for mutating invocations; queued writes release their concurrency permit (P2 hot key). */
    private final StripeLane[] keyStripes = initKeyStripes();
    /** Count of mutating invocations currently queued across {@link #keyStripes}; capped at {@link #maxQueuedWrites()}. */
    private final AtomicInteger queuedWrites = new AtomicInteger();
    /** Signals when a queued mutating invocation leaves a stripe queue so take loops may resume taking writes. */
    private final ai.badmonkey.agentspaces.common.time.ChangeSignal stripeQueueSpace;
    private volatile boolean running = true;
    private Thread loop;
    /**
     * The take loops (task 8122c42f): up to {@code invokeConcurrency} at once. A guarded take on a replicated space waits
     * its settle window, so one loop answered about five invocations a second whatever the permits allowed; the loops'
     * windows overlap, each loop holding the permit its take dispatches under.
     */
    private List<Thread> invokeLoops;

    private static final class StripeLane {
        boolean active;
        final java.util.ArrayDeque<StripeItem> queue = new java.util.ArrayDeque<>();
    }

    private static StripeLane[] initKeyStripes() {
        StripeLane[] lanes = new StripeLane[KEY_STRIPES];
        for (int i = 0; i < lanes.length; i++) {
            lanes[i] = new StripeLane();
        }
        return lanes;
    }

    private static final class StripeItem {
        final Space space;
        final TakenEntry<AssetInvocation> taken;
        final Map<String, PeerId> requesters;
        final java.util.concurrent.CompletableFuture<AssetInvocationResult> future;
        final long arrivedNanos;
        volatile HeldInvocation held;

        StripeItem(Space space, TakenEntry<AssetInvocation> taken, Map<String, PeerId> requesters,
                   java.util.concurrent.CompletableFuture<AssetInvocationResult> future,
                   long arrivedNanos, HeldInvocation held) {
            this.space = space;
            this.taken = taken;
            this.requesters = requesters;
            this.future = future;
            this.arrivedNanos = arrivedNanos;
            this.held = held;
        }
    }

    /** Caps how many invocations this connector runs concurrently (1 runs inline on the loop thread). */
    public ConnectorRuntime invokeConcurrency(int max) {
        if (max < 1) {
            throw new IllegalArgumentException("invokeConcurrency must be >= 1");
        }
        this.invokeConcurrency = max;
        return this;
    }

    /** Supplies an external executor (such as Spring's VirtualThreadTaskExecutor) for invocation dispatch. */
    public ConnectorRuntime invokeExecutor(java.util.concurrent.Executor executor) {
        this.invokeExecutor = Objects.requireNonNull(executor, "executor");
        return this;
    }

    /** Package-private seam for {@link StreamConnectorRuntime}, which drives asset-invoke through stream-source. */
    ConnectorRuntime externalInvokeDispatch(boolean external) {
        this.externalInvokeDispatch = external;
        return this;
    }

    boolean isRunning() {
        return running;
    }

    /** Stops new work and claim renewals during an external runtime's close() before draining permits. */
    void stopRunning() {
        running = false;
        stripeQueueSpace.run();
    }

    boolean isAnswered(String invocationId) {
        return answered.containsKey(invocationId);
    }

    /** Starts renewing a taken invocation's claim immediately (for buffered or queued entries, before target execution). */
    HeldInvocation startClaimRenewal(TakenEntry<AssetInvocation> taken) {
        return startHeld(taken, false);
    }

    int maxQueuedWrites() {
        return Math.max(1, invokeConcurrency);
    }

    boolean isStripeQueueFull() {
        return queuedWrites.get() >= maxQueuedWrites();
    }

    long stripeQueueSpaceSeen() {
        return stripeQueueSpace.seen();
    }

    void awaitStripeQueueSpace(long seen) throws InterruptedException {
        stripeQueueSpace.await(seen, ai.badmonkey.agentspaces.common.time.Waits.deadline(
                stripeQueueSpace.time(), ai.badmonkey.agentspaces.common.time.Waits.BACKSTOP));
    }

    /** Waits up to {@link #WITHDRAWAL_WAIT} for all in-flight invocation permits to return during close(). */
    boolean drainPermits(java.util.concurrent.Semaphore permits, int max) {
        if (permits == null || max <= 0) {
            return true;
        }
        try {
            boolean ok = permits.tryAcquire(max, WITHDRAWAL_WAIT.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
            if (ok) {
                permits.release(max);
            } else {
                LOG.log(System.Logger.Level.WARNING, "connector " + connectorName
                        + " still has invocations running after " + WITHDRAWAL_WAIT + " during close");
            }
            return ok;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    String connectorName() {
        return connectorName;
    }

    Space invocationSpace() {
        return invocationSpace;
    }

    Duration invokeLease() {
        return invokeLease;
    }

    Object[] advertisedAssets() {
        return freshnessByAsset.keySet().toArray();
    }

    Set<String> selfServedOps() {
        return selfServed;
    }

    long invokeAssetsSeen() {
        return invokeAssets.seen();
    }

    void awaitInvokeAssets(long seen) throws InterruptedException {
        awaitAssets(invokeAssets, seen);
    }
    /** With replicas: watches the ad cache for a replica's withdrawal of a card this connector also serves. */
    private Thread replicaWatch;
    private AutoCloseable adWatch;
    private final AtomicInteger replicaRestores = new AtomicInteger();
    private AutoCloseable feed;

    /** One remembered answer. */
    private record Answered(AssetInvocationResult result, Instant at) {
    }

    /** One query result this connector wrote, with the instant its lease lapses. */
    private record Issued(EntryHandle handle, Instant until) {
    }

    /**
     * Creates the runtime.
     *
     * @param dataSpace        the space queries and results flow through
     * @param discovery        the group's discovery service for card publication
     * @param identity         the connector's peer identity
     * @param connectorName    the connector's agent name, stamped into results
     * @param provider         the source-system adapter
     * @param group            the group the cards are scoped to
     * @param clock            the time source
     * @param defaultFreshness the result lease when a card declares no
     *                         parseable freshness window
     */
    public ConnectorRuntime(Space dataSpace, DiscoveryService discovery,
                            PeerIdentity identity, String connectorName,
                            AssetProvider provider, GroupId group,
                            InstantSource clock, Duration defaultFreshness) {
        this(dataSpace, dataSpace, discovery, identity, connectorName, provider, group,
                clock, defaultFreshness);
    }

    /**
     * Creates the runtime with a separate space for materialized changes
     * (spec §6.1a): a {@link MaterializingAssetProvider}'s changes are written
     * there as {@link AssetChange} entries, each leased for its asset's
     * freshness window.
     *
     * @param dataSpace        the space queries and results flow through
     * @param changeSpace      the space materialized changes are pushed into
     * @param discovery        the group's discovery service for card publication
     * @param identity         the connector's peer identity
     * @param connectorName    the connector's agent name, stamped into results
     * @param provider         the source-system adapter
     * @param group            the group the cards are scoped to
     * @param clock            the time source
     * @param defaultFreshness the result and change lease when a card declares
     *                         no parseable freshness window
     */
    public ConnectorRuntime(Space dataSpace, Space changeSpace, DiscoveryService discovery,
                            PeerIdentity identity, String connectorName,
                            AssetProvider provider, GroupId group,
                            InstantSource clock, Duration defaultFreshness) {
        this.dataSpace = Objects.requireNonNull(dataSpace, "dataSpace");
        this.changeSpace = Objects.requireNonNull(changeSpace, "changeSpace");
        this.discovery = Objects.requireNonNull(discovery, "discovery");
        this.identity = Objects.requireNonNull(identity, "identity");
        this.connectorName = Objects.requireNonNull(connectorName, "connectorName");
        this.provider = Objects.requireNonNull(provider, "provider");
        this.group = Objects.requireNonNull(group, "group");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.serveAssets = new ai.badmonkey.agentspaces.common.time.ChangeSignal(
                ai.badmonkey.agentspaces.common.time.Waits.base(clock));
        this.invokeAssets = new ai.badmonkey.agentspaces.common.time.ChangeSignal(
                ai.badmonkey.agentspaces.common.time.Waits.base(clock));
        this.stripeQueueSpace = new ai.badmonkey.agentspaces.common.time.ChangeSignal(
                ai.badmonkey.agentspaces.common.time.Waits.base(clock));
        this.defaultFreshness = Objects.requireNonNull(defaultFreshness, "defaultFreshness");
        this.invocationSpace = dataSpace;
    }

    /**
     * Names the space invocations and their results flow through (appendix
     * F: the connector's task space); the data space unless set. Call before
     * {@link #start()}.
     *
     * @param space the invocation space
     * @return this runtime
     */
    public ConnectorRuntime invocationSpace(Space space) {
        this.invocationSpace = Objects.requireNonNull(space, "space");
        return this;
    }

    /**
     * Sets the take lease on an invocation (appendix F: 30 s by default).
     *
     * @param lease the lease; the operation must finish within it
     * @return this runtime
     */
    public ConnectorRuntime invokeLease(Duration lease) {
        this.invokeLease = Objects.requireNonNull(lease, "lease");
        return this;
    }

    /**
     * Sets how long an answered invocation's result is remembered so a retry
     * under the same id is answered without a second run (24 h by default).
     *
     * @param retention the retention
     * @return this runtime
     */
    public ConnectorRuntime invocationRetention(Duration retention) {
        this.invocationRetention = Objects.requireNonNull(retention, "retention");
        return this;
    }

    /**
     * Names the peers that run as replicas of this connector: they serve the same assets from the
     * same source under their own identities (CC-L-08). Before running an invocation, the runtime
     * looks for a result a replica already wrote for the same id and answers with it; and it
     * mirrors each replica's result under its own identity, because a requester accepts a result
     * only from the issuer of the card it invoked through. Call before {@link #start()}; without
     * replicas a result from any other peer never counts, as before.
     *
     * @param replicas decides whether a peer is a replica of this connector
     * @return this runtime
     */
    public ConnectorRuntime replicas(Predicate<PeerId> replicas) {
        this.replicas = Objects.requireNonNull(replicas, "replicas");
        return this;
    }

    /**
     * Gives the runtime the fleet's {@link Authorizer} (TODO-EFG §4, TODO
     * item 6). From then on {@link #start()} and every {@link #refreshCards()}
     * publish a card only for an asset the connector's own peer is permitted
     * {@code CONNECTOR_SERVE} for — under the OIDC profiles the identity
     * provider's {@code aspace:connector-serve:<asset>} scope — and log the
     * assets they refuse to advertise, so a connector deployed with a token
     * that does not cover a source never claims to serve it. Call before
     * {@link #start()}; without an authorizer every described asset is
     * advertised, as before.
     *
     * @param authorizer decides {@code CONNECTOR_SERVE} for this peer per asset
     * @return this runtime
     */
    /**
     * Gives the runtime the source gate (SPEC §6.1a conventions, v0.1.38): an operation whose card names a desk in
     * {@code hitl.<operation>} runs only with an approval of that desk. Without a gate, such an operation runs as any
     * other and the requester's own policy is the only check.
     */
    /**
     * Leaves these operations to the runtime's owner (SPEC §6.1a conventions, v0.1.38: a desk's {@code ask} waits for
     * people, often for hours). The invoke loop never takes an invocation of one of them; the owner takes it in its own
     * loop and writes the result itself, under this peer's identity, when it has one. Every other operation of the same
     * assets is served here as before.
     */
    public ConnectorRuntime selfServed(Set<String> operations) {
        this.selfServed = Set.copyOf(Objects.requireNonNull(operations, "operations"));
        invokeAssets.run();   // a loop waiting with nothing to take looks again
        return this;
    }

    public ConnectorRuntime approvalGate(ai.badmonkey.agentspaces.connect.hitl.ApprovalGate gate) {
        this.approvalGate = Objects.requireNonNull(gate, "gate");
        return this;
    }

    public ConnectorRuntime authorizer(Authorizer authorizer) {
        this.authorizer = Objects.requireNonNull(authorizer, "authorizer");
        return this;
    }

    /**
     * Publishes the current AssetCards, starts serving queries and
     * invocations, and, for a {@link MaterializingAssetProvider}, starts the
     * change feed.
     */
    public synchronized void start() {
        refreshCards();
        if (loop == null) {
            loop = Thread.ofVirtual().name("connector-" + connectorName)
                    .start(this::serveLoop);
        }
        if (invokeLoops == null && !externalInvokeDispatch) {
            int max = Math.max(1, invokeConcurrency);
            invokePermitsMax = max;
            invokePermits = new java.util.concurrent.Semaphore(max, true);
            if (invokeExecutor == null && max > 1 && ownedInvokeExecutor == null) {
                ownedInvokeExecutor = java.util.concurrent.Executors.newThreadPerTaskExecutor(
                        Thread.ofVirtual().name("connector-invoke-" + connectorName + "-", 0).factory());
            }
            List<Thread> takers = new java.util.ArrayList<>(max);
            for (int i = 0; i < max; i++) {
                takers.add(Thread.ofVirtual().name("connector-invoke-" + connectorName + (i == 0 ? "" : "-take-" + i))
                        .start(this::invokeLoop));
            }
            invokeLoops = List.copyOf(takers);
        }
        if (feed == null && provider instanceof MaterializingAssetProvider materializing) {
            feed = materializing.materialize(this::push);
        }
        if (mirror == null && replicas != null) {
            mirror = invocationSpace.notify(Template.of(AssetInvocationResult.class), this::mirror,
                    Lease.of(Duration.ofDays(3650)));
        }
        if (replicaWatch == null && replicas != null) {
            ai.badmonkey.agentspaces.common.time.ChangeSignal adsMoved = new ai.badmonkey.agentspaces.common.time.ChangeSignal(
                    ai.badmonkey.agentspaces.common.time.Waits.base(clock));
            adWatch = discovery.onChange(adsMoved); // the cache's listeners only wake
            replicaWatch = Thread.ofVirtual().name("connector-replicas-" + connectorName)
                    .start(() -> watchReplicaWithdrawals(adsMoved));
        }
    }

    /**
     * Withdraws this connector's live query results for an asset, so the next query for it
     * reaches the source instead of a result that predates a source change (CC-L-09).
     *
     * @param asset the asset
     * @return how many results were withdrawn
     */
    public int withdrawResults(String asset) {
        changes(asset).incrementAndGet(); // before the removal: an answer registering meanwhile sees it (§10.22)
        List<Issued> held = resultsByAsset.remove(asset);
        if (held == null) {
            return 0;
        }
        Instant now = clock.instant();
        int n = 0;
        synchronized (held) {
            for (Issued issued : held) {
                if (issued.until().isAfter(now)) {
                    try {
                        issued.handle().cancel();
                        n++;
                    } catch (RuntimeException lapsed) {
                        // The lease lapsed meanwhile; nothing to withdraw.
                    }
                }
            }
        }
        withdrawn.addAndGet(n);
        return n;
    }

    /**
     * Re-publishes the provider's AssetCards with fresh issue times (P2). Call
     * on the same cadence as other leased state.
     */
    public void refreshCards() {
        synchronized (refreshLock) {
            refreshCardsInOrder();
        }
    }

    private void refreshCardsInOrder() {
        Authorizer gate = authorizer;
        Set<String> current = new java.util.HashSet<>();
        for (AssetCard described : provider.describeAssets(group, identity.peerId(),
                clock.instant())) {
            AssetCard card = afterLastIssue(described);
            if (gate != null && !gate.permits(identity.peerId(),
                    Authorizer.Operation.CONNECTOR_SERVE, card.asset())) {
                LOG.log(System.Logger.Level.WARNING, "connector " + connectorName
                        + " is not permitted CONNECTOR_SERVE for asset '" + card.asset()
                        + "'; not advertising it");
                // At once, not at the end of the loop: until then the replica watch would still count the refused
                // asset as published and restore its card for a full lease (review ca809187). Its card stays in
                // cardsByAsset so close() still withdraws it while it is live.
                synchronized (cardLock) {
                    if (currentAssets.contains(card.asset())) {
                        Set<String> left = new java.util.HashSet<>(currentAssets);
                        left.remove(card.asset());
                        currentAssets = Set.copyOf(left);
                    }
                }
                continue;
            }
            boolean added;
            // Under the card lock and only while running, so a refresh already under way when close() withdraws the
            // cards cannot publish them again after the withdrawal (the ModelCardPublisher rule, review finding 5).
            synchronized (cardLock) {
                if (!running) {
                    return;
                }
                added = freshnessByAsset.put(card.asset(), parseFreshness(card.freshness())) == null;
                invokeOpsByAsset.put(card.asset(), Set.copyOf(AssetInvocations.invokeOps(card)));
                cardsByAsset.put(card.asset(), card);
                discovery.publish(signer.sign(card, identity));
            }
            current.add(card.asset());
            if (added) {
                serveAssets.run(); // a loop with nothing to take for looks again now
                invokeAssets.run();
            }
        }
        synchronized (cardLock) {
            currentAssets = Set.copyOf(current); // a refused or no longer described asset drops out here
        }
    }

    /**
     * How a serve or invoke loop waits while this connector advertises no asset: for an asset to be added, under the
     * one backstop ({@link ai.badmonkey.agentspaces.common.time.Waits#BACKSTOP}), on the clock's time source. It slept
     * a real second at a time.
     */
    private static void awaitAssets(ai.badmonkey.agentspaces.common.time.ChangeSignal assets, long seen)
            throws InterruptedException {
        assets.await(seen, ai.badmonkey.agentspaces.common.time.Waits.deadline(assets.time(),
                ai.badmonkey.agentspaces.common.time.Waits.BACKSTOP));
    }

    /**
     * How many times the advertised assets changed (an asset added): what a waiting loop wakes on.
     *
     * @return the count
     */
    public long assetChanges() {
        return serveAssets.seen();
    }

    /**
     * The issue millisecond of every AssetCard this runtime signed (srad/agentspaces-event-loop.md §10.16, the
     * same-millisecond audit): two refreshes in one millisecond (a provider change and the scheduled refresh) would
     * give a changed card the gossip item id and issue instant of the one before it, and no cache would take it.
     */
    private final ai.badmonkey.agentspaces.common.time.IssueClock cardIssues =
            new ai.badmonkey.agentspaces.common.time.IssueClock();

    private AssetCard afterLastIssue(AssetCard card) {
        java.time.Instant issued = cardIssues.next(card.id(), card.issued());
        if (issued.equals(card.issued())) {
            return card;
        }
        return new AssetCard(card.id(), card.issuer(), card.group(), issued, card.ttl(), card.asset(), card.uri(),
                card.description(), card.shape(), card.freshness(), card.costHints(), card.access());
    }

    /** How many invocations ran against the provider. */
    public int invoked() {
        return invoked.get();
    }

    /** How many invocations were answered with an error result without running. */
    public int refused() {
        return refused.get();
    }

    /** How many retried invocations were answered from the remembered result. */
    public int repeated() {
        return repeated.get();
    }

    /** How many queries this connector executed against its source. */
    public int executed() {
        return executed.get();
    }

    /** Queries answered with typed items (SPEC §6.1a), a subset of {@link #executed()}. */
    public int typedAnswers() {
        return typedAnswers.get();
    }

    /** How many queries a live space result answered with no source execution. */
    public int servedFromSpace() {
        return servedFromSpace.get();
    }

    /** How many replica results this connector wrote again under its own identity. */
    public int mirrored() {
        return mirrored.get();
    }

    /** How many times a running invocation's claim was renewed. */
    public int renewals() {
        return renewals.get();
    }

    /** How many live query results {@link #withdrawResults(String)} took back. */
    public int withdrawn() {
        return withdrawn.get();
    }

    /**
     * Test seam: how many live results of an asset this connector has registered, so {@link #withdrawResults} would
     * take them back now. An answer is visible to askers when its completion commits, a moment before the answering
     * thread registers it, so a test that withdraws must first see the registration.
     */
    int registeredResults(String asset) {
        List<Issued> held = resultsByAsset.get(asset);
        if (held == null) {
            return 0;
        }
        Instant now = clock.instant();
        synchronized (held) {
            return (int) held.stream().filter(issued -> issued.until().isAfter(now)).count();
        }
    }

    /** How many source changes this connector materialized into the change space. */
    public int materialized() {
        return materialized.get();
    }

    @Override
    public synchronized void close() {
        running = false; // a refresh checks it under the card lock, which the withdrawal takes after it
        stripeQueueSpace.run();
        if (loop != null) {
            loop.interrupt();
            loop = null;
        }
        if (invokeLoops != null) {
            invokeLoops.forEach(Thread::interrupt);
            invokeLoops = null;
        }
        if (adWatch != null) {
            closeQuietly(adWatch);
            adWatch = null;
        }
        if (replicaWatch != null) {
            replicaWatch.interrupt();
            replicaWatch = null;
        }
        if (!cardsClosed) {
            cardsClosed = true; // a second close would list the cards again for the withdrawal lease
            withdrawCards();
        }
        if (mirror != null) {
            mirror.close();
            mirror = null;
        }
        if (feed != null) {
            try {
                feed.close();
            } catch (Exception e) {
                LOG.log(System.Logger.Level.WARNING, "change feed close failed", e);
            }
            feed = null;
        }
        boolean drained = true;
        java.util.concurrent.Semaphore permits = invokePermits;
        int max = invokePermitsMax;
        invokePermits = null;
        if (permits != null && max > 0) {
            drained = drainPermits(permits, max);
        }
        if (ownedInvokeExecutor != null) {
            if (drained) {
                ownedInvokeExecutor.shutdown();
            } else {
                ownedInvokeExecutor.shutdownNow();
            }
            ownedInvokeExecutor = null;
        }
    }

    /**
     * How long the withdrawn version of a card lives in the caches: long enough for rumor and many anti-entropy rounds
     * (the default gossip period is one second) to carry it to every member, far shorter than an AssetCard's own TTL
     * (PT15M by default), and never longer than the card's own TTL.
     */
    static final Duration WITHDRAWAL_TTL = Duration.ofSeconds(30);

    /** How long close() waits for the withdrawal to be handed to discovery before it gives up and lets the cards lapse. */
    static final Duration WITHDRAWAL_WAIT = Duration.ofSeconds(2);

    /**
     * Withdraws every card this runtime published and has not seen lapse, on a clean close (PWS gotcha 0b6ce79a, task
     * a9a00783): each is reissued under a strictly newer {@code issued} with a {@link #WITHDRAWAL_TTL} lease, the way
     * {@code ModelCardPublisher.withdraw} supersedes its cards. Every cache keeps only the newest version of an id, so
     * the short-lived version replaces the long one and then lapses, and no cache holds the card after it. No new wire
     * record: the card's fields are the last ones published, only {@code issued} and {@code ttl} change.
     *
     * <p>Best-effort and bounded: the publishing runs on its own thread and close() waits at most
     * {@link #WITHDRAWAL_WAIT}. A card whose withdrawal fails or never arrives lapses at its own TTL, as a crashed
     * connector's cards do, and the platform's membership filter covers those.
     */
    private void withdrawCards() {
        if (cardsByAsset.isEmpty()) {
            return;
        }
        Thread withdrawal = Thread.ofVirtual().name("connector-withdraw-" + connectorName).start(() -> {
            synchronized (cardLock) {
                java.time.Instant now = clock.instant();
                for (AssetCard card : cardsByAsset.values()) {
                    if (!card.issued().plus(card.ttl()).isAfter(now)) {
                        continue; // already lapsed everywhere: a withdrawal would only show it again
                    }
                    try {
                        Duration ttl = card.ttl().compareTo(WITHDRAWAL_TTL) < 0 ? card.ttl() : WITHDRAWAL_TTL;
                        AssetCard gone = new AssetCard(card.id(), card.issuer(), card.group(),
                                cardIssues.next(card.id(), now), ttl, card.asset(), card.uri(), card.description(),
                                card.shape(), card.freshness(), card.costHints(), card.access());
                        discovery.publish(signer.sign(gone, identity));
                        cardsWithdrawn.incrementAndGet();
                    } catch (RuntimeException e) {
                        LOG.log(System.Logger.Level.WARNING, "connector " + connectorName + " could not withdraw the"
                                + " card of asset '" + card.asset() + "'; it lapses at its TTL", e);
                    }
                }
            }
        });
        try {
            if (!withdrawal.join(WITHDRAWAL_WAIT)) {
                LOG.log(System.Logger.Level.WARNING, "connector " + connectorName + " withdrawal still running after "
                        + WITHDRAWAL_WAIT + "; its cards lapse at their TTL if it never finishes");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Test seam: how many cards close() withdrew. */
    int cardsWithdrawn() {
        return cardsWithdrawn.get();
    }

    /** Test seam: how many cards this runtime republished after a replica withdrew the same card. */
    int replicaRestores() {
        return replicaRestores.get();
    }

    /** Test seam: runs one pass of the replica watch on the caller's thread. */
    void restoreReplicaWithdrawalsNow() {
        restoreAfterReplicaWithdrawal();
    }

    /**
     * Replicas share their cards' ids (CC-L-08), and a cache holds one version of an id, so a replica's withdrawal on
     * its close supersedes this runtime's card too, and then lapses. This loop watches the cache and, when the version
     * held for one of this runtime's cards is a replica's that ends before this runtime's own last card would have, it
     * republishes its card at once rather than at the next refresh. A replica's ordinary card ends later than the one it
     * superseded, so replicas refreshing in turn never set it off. Only the cards the last refresh published are
     * republished ({@link #currentAssets}): an asset refused CONNECTOR_SERVE or no longer described stays withdrawn.
     */
    private void watchReplicaWithdrawals(ai.badmonkey.agentspaces.common.time.ChangeSignal adsMoved) {
        try {
            while (running) {
                long seen = adsMoved.seen();
                restoreAfterReplicaWithdrawal();
                adsMoved.await(seen, ai.badmonkey.agentspaces.common.time.Waits.deadline(adsMoved.time(),
                        ai.badmonkey.agentspaces.common.time.Waits.BACKSTOP));
            }
        } catch (InterruptedException e) {
            // closed
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "connector " + connectorName + " stopped watching its replicas'"
                    + " withdrawals; its cards come back at the next refresh", e);
        }
    }

    private void restoreAfterReplicaWithdrawal() {
        Predicate<PeerId> peers = replicas;
        if (peers == null) {
            return;
        }
        java.time.Instant now = clock.instant();
        Map<String, AssetCard> mineById = new java.util.HashMap<>();
        for (String asset : currentAssets) {
            AssetCard mine = cardsByAsset.get(asset);
            if (mine != null && mine.issued().plus(mine.ttl()).isAfter(now)) {
                mineById.put(mine.id(), mine);
            }
        }
        if (mineById.isEmpty()) {
            return;
        }
        // One scan of the cache per change for all of this runtime's cards; a cache holds one version of an id.
        for (AssetCard theirs : discovery.find(AssetCard.class, card -> mineById.containsKey(card.id()))) {
            AssetCard mine = mineById.get(theirs.id());
            java.time.Instant ends = mine.issued().plus(mine.ttl());
            if (theirs.issuer().equals(identity.peerId()) || !peers.test(theirs.issuer())
                    || !theirs.issued().plus(theirs.ttl()).isBefore(ends)) {
                continue;
            }
            synchronized (cardLock) {
                if (!running) {
                    return;
                }
                if (!currentAssets.contains(mine.asset()) || cardsByAsset.get(mine.asset()) != mine) {
                    continue; // a refresh meanwhile dropped or replaced it: the refresh's card stands
                }
                Authorizer gate = authorizer;
                if (gate != null && !gate.permits(identity.peerId(), Authorizer.Operation.CONNECTOR_SERVE,
                        mine.asset())) {
                    continue; // refused since the last refresh: the withdrawal stands (review ca809187)
                }
                // Later than the replica's version, whose issuer's clock may be at or past this one's: an equal
                // issue instant leaves the withdrawal in every cache.
                java.time.Instant after = theirs.issued().plusMillis(1);
                AssetCard again = new AssetCard(mine.id(), mine.issuer(), mine.group(),
                        cardIssues.next(mine.id(), after.isAfter(now) ? after : now),
                        mine.ttl(), mine.asset(), mine.uri(), mine.description(), mine.shape(), mine.freshness(),
                        mine.costHints(), mine.access());
                cardsByAsset.put(again.asset(), again);
                discovery.publish(signer.sign(again, identity));
                replicaRestores.incrementAndGet();
            }
        }
    }

    // ---------------------------------------------------------------- internals

    private void serveLoop() {
        while (running) {
            Optional<TakenEntry<DataQuery>> taken;
            try {
                // Only the queries for assets this connector advertises: several connectors may
                // share one data space (a vector store and a knowledge graph, say), and a take
                // of every DataQuery would let one of them claim, and fail, the other's queries.
                long seen = serveAssets.seen(); // before the look: an asset added meanwhile is not missed
                Template<DataQuery> mine = ownQueries();
                if (mine == null) {
                    awaitAssets(serveAssets, seen);
                    continue;
                }
                // srad/provisional-take.md PT-Q-01: a query is a read, so it is answered at once and its race settles
                // after; an invocation, which acts, keeps the guarded take (PT-Q-02)
                taken = dataSpace.take(mine, Lease.of(QUERY_TAKE_LEASE), Duration.ofSeconds(1),
                        ai.badmonkey.agentspaces.api.space.TakeMode.PROVISIONAL);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                if (running) {
                    LOG.log(System.Logger.Level.WARNING, "query take failed", e);
                }
                continue;
            }
            if (taken.isEmpty()) {
                continue;
            }
            answer(taken.get());
        }
    }

    /** The take template for this connector's assets, or null while it advertises none. */
    private Template<DataQuery> ownQueries() {
        Object[] assets = freshnessByAsset.keySet().toArray();
        if (assets.length == 0) {
            return null;
        }
        return Template.of(DataQuery.class).where("asset", Matchers.in(assets));
    }

    private void answer(TakenEntry<DataQuery> taken) {
        DataQuery query = taken.entry();
        // ASF-009: the asker's queryHash is untrusted input. Recompute the
        // canonical hash for the dedupe check and the stored result, so a
        // client-chosen hash can neither transplant a result nor pre-poison the
        // hash honest askers will compute.
        String hash = DataQueryEntries.canonicalHash(query);
        if (!hash.equals(query.queryHash())) {
            LOG.log(System.Logger.Level.WARNING,
                    "dropping query with forged hash for asset " + query.asset());
            completeQuietly(taken);
            return;
        }
        Duration declared = freshnessByAsset.getOrDefault(query.asset(), defaultFreshness);
        boolean live = alwaysLive(declared);
        Duration freshness = live ? MIN_RESULT_LEASE : declared;
        try {
            // Pull once: a live result for this hash already serves the window —
            // but only a result this connector itself issued counts. A result
            // written by any other peer (a poisoning attempt, or another
            // connector) never suppresses execution against the source. An
            // always-live asset has no window: every query reads the source.
            boolean alreadyAnswered = !live && dataSpace.readAllIssued(Template.of(DataResult.class)
                            .where("queryHash", eq(hash)), 16).stream()
                    .anyMatch(r -> r.issuer().peer().equals(identity.peerId()));
            if (alreadyAnswered) {
                servedFromSpace.incrementAndGet();
                dataSpace.complete(taken);
                return;
            }
            long seen = changes(query.asset()).get(); // before the read of the source (§10.22)
            DataResult answer = negotiate(query, hash);
            executed.incrementAndGet();
            EntryHandle handle = dataSpace.complete(taken, answer, Lease.of(freshness));
            Issued issued = track(query.asset(), handle, freshness);
            // A change that landed between the read and the registration withdrew nothing
            // of this answer, which would then serve every identical query for its whole lease. Withdraw it and
            // answer again, a bounded number of times.
            for (int retry = 1; issued != null && changes(query.asset()).get() != seen; retry++) {
                if (retry > ANSWER_RETRIES) {
                    // L12: the last answer stands, but for at most CAPPED_ANSWER_LEASE, so a change that kept coming
                    // while it was read is seen by the next identical query after that, change or no change
                    Duration capped = freshness.compareTo(CAPPED_ANSWER_LEASE) < 0 ? freshness : CAPPED_ANSWER_LEASE;
                    untrack(query.asset(), issued);
                    track(query.asset(), dataSpace.write(answer, Lease.of(capped)), capped);
                    LOG.log(System.Logger.Level.WARNING, "asset " + query.asset() + " changed while each of its last "
                            + (ANSWER_RETRIES + 1) + " answers was read; the last stands for " + capped.toMillis()
                            + " ms, or until the next change withdraws it");
                    break;
                }
                untrack(query.asset(), issued);
                seen = changes(query.asset()).get();
                answer = negotiate(query, hash);
                executed.incrementAndGet();
                issued = track(query.asset(), dataSpace.write(answer, Lease.of(freshness)), freshness);
            }
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING,
                    "query failed for asset " + query.asset(), e);
            try {
                dataSpace.complete(taken, new DataResult(hash, query.asset(),
                        java.util.List.of(), String.valueOf(e.getMessage()),
                        connectorName), Lease.of(FAILURE_RESULT_LEASE));
            } catch (RuntimeException lapsed) {
                // The take lease lapsed; the query reappears for a retry.
            }
        }
    }

    /**
     * SPEC §6.1a: typed items when the asker accepts them and the provider
     * answers typed, text rows otherwise. Rows are written only for an asker that accepts no other
     * form, so a typed answer carries none; an asker that accepts items from a provider that answers
     * only text gets the rows under its own hash.
     */
    private DataResult negotiate(DataQuery query, String hash) {
        // SPEC §6.1a: accepts may name one of the data card's schemas as schema:<iri>@<version>. The
        // answer is in that schema, or a refusal with unknown-schema; a schema the card does not list in conformsTo is
        // refused before the provider runs. The entry asks for typed items, so it implies items.
        java.util.Optional<SchemaRef> wanted;
        try {
            wanted = query.acceptedSchema();
        } catch (IllegalArgumentException malformed) {
            return refused(query, hash, new SchemaRef("", "", ""), malformed.getMessage());
        }
        if (wanted.isPresent()) {
            SchemaRef schema = wanted.get();
            AssetCard card = cardsByAsset.get(query.asset());
            if (card != null && DataCard.of(card).conformsTo().stream()
                    .noneMatch(r -> r.iri().equals(schema.iri()) && r.version().equals(schema.version()))) {
                return refused(query, hash, schema, "the asset " + query.asset() + " conforms to "
                        + DataCard.format(DataCard.of(card).conformsTo()) + ", not to " + schema.iri() + "@" + schema.version());
            }
            AssetProvider.ItemsResult typed = provider.queryItems(query.asset(), query.parameters(), schema);
            if (typed == null) {
                return refused(query, hash, schema, "the asset " + query.asset() + " answers no typed items");
            }
            typedAnswers.incrementAndGet();
            return new DataResult(hash, query.asset(), java.util.List.of(), typed.error(), connectorName,
                    typed.schema(), typed.items(), typed.page(), typed.asOf(), typed.errorCode());
        }
        if (query.acceptsItems()) {
            AssetProvider.ItemsResult typed = provider.queryItems(query.asset(), query.parameters());
            if (typed != null) {
                typedAnswers.incrementAndGet();
                return new DataResult(hash, query.asset(), java.util.List.of(), typed.error(), connectorName,
                        typed.schema(), typed.items(), typed.page(), typed.asOf(), typed.errorCode());
            }
        }
        AssetProvider.QueryResult result = provider.query(query.asset(), query.parameters());
        return new DataResult(hash, query.asset(), result.rows(), result.error(), connectorName);
    }

    /** A typed refusal with {@code unknown-schema} (L4), naming the schema the asker asked for. */
    private DataResult refused(DataQuery query, String hash, SchemaRef schema, String why) {
        typedAnswers.incrementAndGet();
        return new DataResult(hash, query.asset(), java.util.List.of(), why, connectorName, schema, java.util.List.of(),
                null, null, DataQueryEntries.UNKNOWN_SCHEMA);
    }

    /**
     * Spec §6.1a, the materializing style: one source change becomes one typed
     * entry whose lease is the asset's freshness window, so retention is the
     * lease and a connector that stops pushing leaves nothing stale behind.
     */
    private void push(MaterializingAssetProvider.Change change) {
        if (!running) {
            return;
        }
        Duration freshness = leaseOf(change.asset());
        try {
            changeSpace.write(new AssetChange(change.asset(), change.key(), change.row(),
                    connectorName, change.schema(), change.item(), change.op()), Lease.of(freshness));
            materialized.incrementAndGet();
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING,
                    "materializing change " + change.key() + " of asset "
                            + change.asset() + " failed", e);
        }
    }

    private Issued track(String asset, EntryHandle handle, Duration lease) {
        if (handle == null) {
            return null;
        }
        Instant now = clock.instant();
        Issued mine = new Issued(handle, now.plus(lease));
        List<Issued> held = resultsByAsset.computeIfAbsent(asset, a -> new ArrayList<>());
        synchronized (held) {
            held.removeIf(issued -> !issued.until().isAfter(now));
            held.add(mine);
        }
        return mine;
    }

    /** Withdraws one result this connector registered, already withdrawn or not (cancel is idempotent). */
    private void untrack(String asset, Issued issued) {
        try {
            issued.handle().cancel();
        } catch (RuntimeException lapsed) {
            // The lease lapsed meanwhile; nothing to withdraw.
        }
        List<Issued> held = resultsByAsset.get(asset);
        if (held != null) {
            synchronized (held) {
                held.remove(issued);
            }
        }
    }

    /** The asset's change count (§10.22). */
    private java.util.concurrent.atomic.AtomicLong changes(String asset) {
        return changesByAsset.computeIfAbsent(asset, a -> new java.util.concurrent.atomic.AtomicLong());
    }

    private void completeQuietly(TakenEntry<DataQuery> taken) {
        try {
            dataSpace.complete(taken);
        } catch (RuntimeException lapsed) {
            // The take lease lapsed; nothing to do.
        }
    }

    // ------------------------------------------------------------ asset-invoke

    private void invokeLoop() {
        while (running) {
            java.util.concurrent.Executor exec = invokeExecutor != null ? invokeExecutor : ownedInvokeExecutor;
            java.util.concurrent.Semaphore permits = invokePermits;
            if (permits != null) {
                try {
                    permits.acquire();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            if (!running) {
                releaseQuietly(permits);
                return;
            }
            Space space = invocationSpace;
            Optional<TakenEntry<AssetInvocation>> taken;
            Map<String, PeerId> requesters;
            try {
                long seen = invokeAssets.seen(); // before the look: an asset added meanwhile is not missed
                Object[] assets = freshnessByAsset.keySet().toArray();
                if (assets.length == 0) {
                    releaseQuietly(permits);
                    awaitAssets(invokeAssets, seen);
                    continue;
                }
                Set<String> others = selfServed;
                Template<AssetInvocation> mine;
                Duration takeWait;
                if (isStripeQueueFull()) {
                    long queueSeen = stripeQueueSpace.seen();
                    Set<String> readOnly = alwaysReadOnlyOps(assets, others);
                    if (readOnly.isEmpty()) {
                        releaseQuietly(permits);
                        if (isStripeQueueFull() && running) {
                            awaitStripeQueueSpace(queueSeen);
                        }
                        continue;
                    }
                    mine = Template.of(AssetInvocation.class)
                            .where("asset", Matchers.in(assets))
                            .where("operation", Matchers.predicate(op -> readOnly.contains(String.valueOf(op))));
                    takeWait = Duration.ofMillis(50);
                } else {
                    mine = Template.of(AssetInvocation.class)
                            .where("asset", Matchers.in(assets));
                    if (!others.isEmpty()) {
                        mine = mine.where("operation", Matchers.predicate(op -> !others.contains(String.valueOf(op))));
                    }
                    takeWait = Duration.ofSeconds(1);
                }
                // A space other than a replicated one gives no record of a claimed entry, so there the
                // requesting peer is read before the take: a template read cannot see an entry while
                // it is claimed (issue #16 §9.3), and the scope is judged against the requesting
                // entry's signer (appendix F).
                requesters = new HashMap<>();
                if (ReplicatedSpace.replicaOf(space).isEmpty()) {   // a per-agent view reads its replica's records
                    for (Space.Issued<AssetInvocation> issued : space.readAllIssued(mine, 64)) {
                        requesters.put(issued.entry().invocationId(), issued.issuer().peer());
                    }
                }
                taken = space.take(mine, Lease.of(invokeLease), takeWait);
            } catch (InterruptedException e) {
                releaseQuietly(permits);
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                releaseQuietly(permits);
                if (running) {
                    LOG.log(System.Logger.Level.WARNING, "invocation take failed", e);
                }
                continue;
            }
            if (taken.isEmpty()) {
                releaseQuietly(permits);
                continue;
            }
            if (!running) {
                releaseQuietly(permits);
                return;
            }
            dispatchInvocation(space, taken.get(), requesters, null, exec, permits);
        }
    }

    /**
     * Dispatches one taken invocation under the caller's held concurrency permit:
     * deduplicates concurrent runs of the same {@code invocationId} ({@link #inFlight} + {@link #answered}),
     * runs read-only operations (per card {@code effects.<op>}) directly, and chains mutating operations per stripe
     * without holding permits while queued (releasing the permit when queued behind an active write and renewing
     * the queued claim while it waits). Caller-runs fallback prevents stranding claims on executor rejection.
     */
    void dispatchInvocation(Space space, TakenEntry<AssetInvocation> taken, Map<String, PeerId> requesters,
                            HeldInvocation existingHeld, java.util.concurrent.Executor exec,
                            java.util.concurrent.Semaphore permits) {
        if (!running) {
            closeHeld(existingHeld);
            releaseQuietly(permits);
            return;
        }
        long arrived = System.nanoTime();
        AssetInvocation inv = taken.entry();
        String id = inv.invocationId();

        // 1. Fast path: already answered in memory -> answer without stripe wait or running the target.
        Answered remembered = answered.get(id);
        if (remembered != null) {
            AssetInvocationResult cached = remembered.result();
            closeHeld(existingHeld);
            submitOrRun(exec, () -> {
                try {
                    answerRemembered(space, taken, id, cached);
                } finally {
                    releaseQuietly(permits);
                }
            });
            return;
        }

        // 2. Per-invocation-id exclusion: claim leadership or attach as a follower waiting on the running leader.
        java.util.concurrent.CompletableFuture<AssetInvocationResult> mine = new java.util.concurrent.CompletableFuture<>();
        java.util.concurrent.CompletableFuture<AssetInvocationResult> existing = inFlight.putIfAbsent(id, mine);
        if (existing != null) {
            attachFollower(space, taken, requesters, existingHeld, existing, exec, permits);
            return;
        }

        // 3. Re-check answered after registering in inFlight: a previous leader writes answered before
        //    removing from inFlight, so this closes the check-then-act race completely.
        Answered rechecked = answered.get(id);
        if (rechecked != null) {
            AssetInvocationResult cached = rechecked.result();
            inFlight.remove(id, mine);
            mine.complete(cached);
            closeHeld(existingHeld);
            submitOrRun(exec, () -> {
                try {
                    answerRemembered(space, taken, id, cached);
                } finally {
                    releaseQuietly(permits);
                }
            });
            return;
        }

        StripeItem item = new StripeItem(space, taken, requesters, mine, arrived, existingHeld);

        // 4. Read-only operations run concurrently without stripe serialization.
        if (isReadOnly(inv)) {
            submitOrRun(exec, () -> {
                try {
                    executeLeader(item);
                } finally {
                    releaseQuietly(permits);
                }
            });
            return;
        }

        // 5. Mutating operations serialize per stripe without holding permits for queued entries.
        StripeLane stripe = keyStripes[writeStripe(inv)];
        boolean startNow;
        synchronized (stripe) {
            if (!running) {
                cancelItem(item);
                releaseQuietly(permits);
                return;
            }
            if (!stripe.active) {
                stripe.active = true;
                startNow = true;
            } else {
                if (item.held == null) {
                    item.held = startHeld(taken, false);
                }
                stripe.queue.addLast(item);
                queuedWrites.incrementAndGet();
                startNow = false;
            }
        }
        if (!startNow) {
            releaseQuietly(permits);
            return;
        }
        submitOrRun(exec, () -> executeStripeChain(stripe, item, exec, permits));
    }

    private void executeStripeChain(StripeLane stripe, StripeItem first,
                                    java.util.concurrent.Executor exec, java.util.concurrent.Semaphore permits) {
        StripeItem current = first;
        while (true) {
            try {
                executeLeader(current);
            } catch (Throwable t) {
                LOG.log(System.Logger.Level.WARNING, "unexpected failure executing invocation "
                        + current.taken.entry().invocationId(), t);
            }
            StripeItem next;
            boolean freed = false;
            synchronized (stripe) {
                if (!running) {
                    freed = cancelStripeQueue(stripe);
                    stripe.active = false;
                    releaseQuietly(permits);
                    if (freed) {
                        stripeQueueSpace.run();
                    }
                    return;
                }
                next = stripe.queue.pollFirst();
                if (next == null) {
                    stripe.active = false;
                    releaseQuietly(permits);
                    return;
                }
                queuedWrites.decrementAndGet();
            }
            stripeQueueSpace.run();
            if (exec != null) {
                StripeItem handed = next;
                try {
                    exec.execute(() -> executeStripeChain(stripe, handed, exec, permits));
                    return;
                } catch (RuntimeException rejected) {
                    if (running) {
                        LOG.log(System.Logger.Level.WARNING,
                                "invocation dispatch rejected; running queued write inline", rejected);
                    }
                    // Continue inline in this loop with the already-held permit (no recursion).
                }
            }
            current = next;
        }
    }

    private boolean cancelStripeQueue(StripeLane stripe) {
        StripeItem queued;
        boolean removed = false;
        while ((queued = stripe.queue.pollFirst()) != null) {
            queuedWrites.decrementAndGet();
            removed = true;
            cancelItem(queued);
        }
        return removed;
    }

    private void cancelItem(StripeItem item) {
        closeHeld(item.held);
        String id = item.taken.entry().invocationId();
        inFlight.remove(id, item.future);
        item.future.complete(null);
    }

    private void attachFollower(Space space, TakenEntry<AssetInvocation> taken, Map<String, PeerId> requesters,
                                HeldInvocation existingHeld,
                                java.util.concurrent.CompletableFuture<AssetInvocationResult> existing,
                                java.util.concurrent.Executor exec, java.util.concurrent.Semaphore permits) {
        String id = taken.entry().invocationId();
        closeHeld(existingHeld);
        WaitingRenewer renewer = new WaitingRenewer(taken, id);
        releaseQuietly(permits);
        existing.whenComplete((res, err) -> {
            renewer.stop();
            if (!running) {
                return;
            }
            if (err == null && res != null && !notFinal(res)) {
                answerRemembered(space, taken, id, res);
                return;
            }
            Thread.ofVirtual().name("connector-retry-" + id).start(() -> {
                if (!running) {
                    return;
                }
                if (permits != null) {
                    boolean acquired = false;
                    while (running && !acquired) {
                        try {
                            acquired = permits.tryAcquire(50, java.util.concurrent.TimeUnit.MILLISECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                    if (!acquired) {
                        return;
                    }
                    if (!running) {
                        permits.release();
                        return;
                    }
                }
                dispatchInvocation(space, taken, requesters, null, exec, permits);
            });
        });
    }

    private void submitOrRun(java.util.concurrent.Executor exec, Runnable task) {
        if (exec == null) {
            task.run();
            return;
        }
        try {
            exec.execute(task);
        } catch (RuntimeException rejected) {
            if (running) {
                LOG.log(System.Logger.Level.WARNING, "invocation dispatch rejected; running inline", rejected);
            }
            task.run();
        }
    }

    private static void releaseQuietly(java.util.concurrent.Semaphore permits) {
        if (permits != null) {
            permits.release();
        }
    }

    private static void closeHeld(HeldInvocation held) {
        if (held != null) {
            held.close();
        }
    }

    /**
     * Whether an invocation is read-only according to its card's {@code effects.<op>} declaration
     * (falling back to {@link #READ_OPS} when a card declares no effects for the operation).
     */
    boolean isReadOnly(AssetInvocation inv) {
        return isReadOnly(inv.asset(), inv.operation());
    }

    private boolean isReadOnly(String asset, String operation) {
        AssetCard card = cardsByAsset.get(asset);
        if (card != null && card.access() != null) {
            String effects = card.access().get("effects." + operation);
            if (effects != null && !effects.isBlank()) {
                boolean hasReads = false;
                for (String token : effects.split(",")) {
                    String mark = token.strip().toLowerCase(java.util.Locale.ROOT);
                    if (mark.isEmpty()) {
                        continue;
                    }
                    if (mark.equals("reads")) {
                        hasReads = true;
                    } else if (mark.startsWith("write") || mark.equals("destructive")) {
                        return false;
                    }
                }
                return hasReads;
            }
        }
        String op = operation == null ? "" : operation.toLowerCase(java.util.Locale.ROOT);
        return READ_OPS.contains(op);
    }

    /**
     * Operations that are guaranteed read-only across every currently advertised asset (excluding {@code excluded}),
     * so take loops can keep serving reads while the mutating stripe queue is at capacity without admitting another
     * mutating claim.
     */
    Set<String> alwaysReadOnlyOps(Object[] assets, Set<String> excluded) {
        Set<String> candidates = new java.util.HashSet<>();
        for (Object a : assets) {
            Set<String> ops = invokeOpsByAsset.get(String.valueOf(a));
            if (ops != null) {
                candidates.addAll(ops);
            }
        }
        candidates.removeAll(excluded);
        candidates.removeIf(op -> {
            for (Object a : assets) {
                if (!isReadOnly(String.valueOf(a), op)) {
                    return true;
                }
            }
            return false;
        });
        return candidates;
    }

    /**
     * Stripe index for a mutating invocation: keyed by {@code asset + key} (or {@code path} for file providers),
     * falling back to {@code asset} for keyless writes and providers keyed on arbitrary columns so writes never
     * silently run in parallel on the same target.
     */
    private int writeStripe(AssetInvocation inv) {
        String key = null;
        if (inv.params() != null) {
            key = inv.params().get("key");
            if (key == null || key.isBlank()) {
                key = inv.params().get("path");
            }
        }
        String scope = (key != null && !key.isBlank())
                ? inv.asset() + "\0" + key
                : inv.asset();
        return Math.floorMod(scope.hashCode(), KEY_STRIPES);
    }

    private void answerRemembered(Space space, TakenEntry<AssetInvocation> taken, String id,
                                  AssetInvocationResult remembered) {
        repeated.incrementAndGet();
        // The earlier result still serves the window: complete the retry under it. Otherwise
        // write the remembered result again; the target never runs twice here.
        boolean live = space.readAllIssued(Template.of(AssetInvocationResult.class)
                        .where("invocationId", eq(id)), 16).stream()
                .anyMatch(r -> r.issuer().peer().equals(identity.peerId()));
        if (live) {
            completeQuietly(space, taken);
        } else if (finish(space, taken, remembered)) {
            owedMirror.remove(id); // this connector's own result now answers the id
        }
    }

    private void executeLeader(StripeItem item) {
        String id = item.taken.entry().invocationId();
        AssetInvocationResult outcome = null;
        try {
            if (!running) {
                return;
            }
            HeldInvocation preHeld = item.held;
            if (preHeld != null && preHeld.lapsed()) {
                LOG.log(System.Logger.Level.WARNING, "invocation " + id + " lapsed before running ("
                        + preHeld.lapseCause + "); dropping without invoking target");
                return;
            }
            outcome = handleLeader(item);
        } finally {
            closeHeld(item.held);
            inFlight.remove(id, item.future);
            item.future.complete(outcome);
        }
    }

    /**
     * One invocation under the claim lattice (JS-C-03): refused with an error
     * result naming the rule when the operation is absent from the card's
     * {@code invoke-ops} (JS-C-07) or the requester lacks the invoke scope
     * (JS-C-02); otherwise run once, the result remembered so a retry under
     * the same id is answered without a second run; the result written, then
     * the take completed.
     */
    private AssetInvocationResult handleLeader(StripeItem item) {
        Space space = item.space;
        TakenEntry<AssetInvocation> taken = item.taken;
        Map<String, PeerId> requesters = item.requesters;
        long arrived = item.arrivedNanos;   // RMX-Q-MNT-03: a refusal carries its measured time from the take
        AssetInvocation invocation = taken.entry();
        String id = invocation.invocationId();
        Answered remembered = answered.get(id);
        if (remembered != null) {
            answerRemembered(space, taken, id, remembered.result());
            return remembered.result();
        }
        // The requester is the signer of the entry taken. Any member can write an invocation under an id another
        // member's invocation carries, so a replicated space answers from the taken entry's own record, which it
        // holds while the entry is claimed; the scan's signer by id serves a space whose writers share one peer
        // (PDT 2 follow-ups, 2026-11-09: a store's pin invoke charges its signer).
        // CDP-I-03: on a replica the gate judges the agent that signed, with the key it signed with (null when its peer
        // asserted it), so two agents of one peer can hold different privileges; elsewhere the peer, as before.
        PeerId requester;
        AgentId signer = null;
        byte[] signerKey = null;
        Optional<ReplicatedSpace> replica = ReplicatedSpace.replicaOf(space);   // the replica, or the one behind this agent's view
        if (replica.isPresent()) {
            ReplicatedSpace replicated = replica.get();
            Optional<ai.badmonkey.agentspaces.api.entry.EntryRecord> record = replicated.recordOf(taken.entryId());
            signer = record.map(ai.badmonkey.agentspaces.api.entry.EntryRecord::issuer).orElse(null);
            requester = signer == null ? null : signer.peer();
            signerKey = signer == null ? null : replicated.attestingKey(taken.entryId()).orElse(null);
        } else {
            requester = requesters.get(id);
        }
        Set<String> allowed = invokeOpsByAsset.getOrDefault(invocation.asset(), Set.of());
        Authorizer gate = authorizer;
        AssetInvocationResult result;
        String approvalWhy;
        // the gate and card a call is admitted under are the ones that settle its approval
        ai.badmonkey.agentspaces.connect.hitl.ApprovalGate approvals = approvalGate;
        AssetCard approvalCard = cardsByAsset.get(invocation.asset());
        if (!allowed.contains(invocation.operation())) {
            refused.incrementAndGet();
            result = AssetInvocationResult.refused(invocation, "unknown-operation", AssetInvocations.INVOKE_OPS,
                    "operation '" + invocation.operation() + "' is not in the invoke-ops of asset '"
                            + invocation.asset() + "' (" + (allowed.isEmpty() ? "none" : String.join(",", allowed))
                            + ")");
        } else if (gate != null && (requester == null || !(signer != null
                ? gate.permits(signer, signerKey, Authorizer.Operation.CONNECTOR_INVOKE, invocation.asset() + ":" + invocation.operation())
                : gate.permits(requester, Authorizer.Operation.CONNECTOR_INVOKE, invocation.asset() + ":" + invocation.operation())))) {
            refused.incrementAndGet();
            result = AssetInvocationResult.refused(invocation, "refused-scope",
                    "aspace:connector-invoke:" + invocation.asset() + ":" + invocation.operation(),
                    "requester " + (requester == null ? "unknown" : signer != null ? signer.toString() : requester.value())
                            + " is not permitted to invoke '" + invocation.operation() + "' on '"
                            + invocation.asset() + "'");
        } else if ((approvalWhy = approvalRefusal(approvals, approvalCard, invocation)) != null) {
            // SPEC §6.1a conventions (v0.1.38): the source gate, once the requester may call the operation at all; an
            // approval is used up only by a call that passes
            refused.incrementAndGet();
            int colon = approvalWhy.indexOf(':');
            result = AssetInvocationResult.refused(invocation, colon > 0 ? approvalWhy.substring(0, colon) : "approval-required",
                    ai.badmonkey.agentspaces.connect.hitl.ApprovalGate.KEY + invocation.operation(), approvalWhy);
        } else {
            result = null;
        }
        if (result != null) {
            result = timed(result, arrived);
            remember(id, result);
        } else {
            boolean ranOrReused = false;
            try {
                AssetInvocationResult fromReplica = replicaResult(space, id);
                if (fromReplica != null) {
                    repeated.incrementAndGet();
                    result = fromReplica;
                    ranOrReused = true;
                } else {
                    HeldInvocation held = item.held;
                    if (held == null) {
                        held = startHeld(taken, true);
                        item.held = held;
                    } else if (!held.beginRunning()) {
                        LOG.log(System.Logger.Level.WARNING, "invocation " + id + " lapsed before running ("
                                + held.lapseCause + "); dropping without invoking target");
                        return null;
                    }
                    ranOrReused = true;
                    result = run(invocation, requester, signer, signerKey);
                    held.result = result;
                    if (held.lapsed()) {
                        // C05 (SPEC v0.1.37 §7.4 and §9.4): the claim lapsed while the operation ran (it is no longer this
                        // connector's, or a sleep outlasted its lease); another replica may hold the invocation now, so
                        // this result is late: nothing completed, nothing written. The target ran here, so a retry routed
                        // here is answered from memory, and a replica's result is still mirrored for this card's callers.
                        LOG.log(System.Logger.Level.WARNING, "invocation " + id + " lapsed while its operation ran ("
                                + held.lapseCause + "); the result is late and is dropped: nothing completed, nothing"
                                + " written");
                        remember(id, result);
                        oweMirror(space, id);
                        return result;
                    }
                }
                remember(id, result);
            } finally {
                // remembered first, so a resend meanwhile is pending here, never approval-used: an answer that is not
                // final (unavailable) gives the approval back and the resend runs on it; a final one, or none, leaves
                // it used (owner approved 2026-12-28)
                if (approvals != null && approvalCard != null) {
                    approvals.settle(approvalCard, invocation, ranOrReused && (result == null || !notFinal(result)));
                }
            }
        }
        finish(space, taken, result);
        return result;
    }

    /** The source gate's refusal code for an approval not decided or not arrived yet; never remembered for a retry. */
    static final String PENDING_APPROVAL = "approval-pending";

    /** The error code of a provider that cannot answer now (SPEC §6.1a), such as one whose replica is still catching up. */
    static final String UNAVAILABLE = "unavailable";

    /** The result key of a refusal's measured duration in milliseconds (RMX-Q-MNT-03), as the records provider's. */
    public static final String REFUSAL_MS = "ms";

    /**
     * RMX-Q-MNT-03 (the adversarial review of 2026-12-15, r3 S4): a refusal of this runtime (the card's {@code invoke-ops},
     * the invoke scope, the source gate's {@code hitl.<operation>}) carries {@link #REFUSAL_MS}, the time from the take to
     * the refusal, measured, beside its rule; and it is logged as one trace line ({@link #refusalTrace}). The result's
     * map gains one key: no frame, record or field changes.
     */
    static AssetInvocationResult timed(AssetInvocationResult refused, long arrivedNanos) {
        Map<String, String> result = new java.util.LinkedHashMap<>(refused.result());
        result.put(REFUSAL_MS, String.format(java.util.Locale.ROOT, "%.3f", (System.nanoTime() - arrivedNanos) / 1e6));
        AssetInvocationResult out = new AssetInvocationResult(refused.v(), refused.invocationId(), refused.asset(),
                refused.operation(), false, result, refused.error(), refused.schema(), refused.item());
        LOG.log(System.Logger.Level.INFO, () -> refusalTrace(out));
        return out;
    }

    /**
     * The trace line of a refusal: {@code connector refused asset=<a> op=<op> invocation=<id> code=<c> rule=<r> ms=<t>}.
     */
    static String refusalTrace(AssetInvocationResult r) {
        return "connector refused asset=" + r.asset() + " op=" + r.operation() + " invocation=" + r.invocationId()
                + " code=" + r.error() + " rule=" + r.result().getOrDefault("rule", "") + " ms="
                + r.result().getOrDefault(REFUSAL_MS, "");
    }

    /**
     * Why the source gate refuses the call, or null when no gate is set, the asset is not this connector's, or it passes;
     * a call that passes holds its approval until its answer settles it ({@code ApprovalGate.settle}): used when the
     * answer is final, given back when it is not ({@link #notFinal}).
     */
    private static String approvalRefusal(ai.badmonkey.agentspaces.connect.hitl.ApprovalGate g, AssetCard card,
                                          AssetInvocation invocation) {
        return g == null || card == null ? null : g.admit(card, invocation).orElse(null);
    }

    /** A result a replica already wrote for this invocation id, or null (CC-L-08). */
    private AssetInvocationResult replicaResult(Space space, String id) {
        Predicate<PeerId> peers = replicas;
        if (peers == null) {
            return null;
        }
        return space.readAllIssued(Template.of(AssetInvocationResult.class).where("invocationId", eq(id)), 16)
                .stream()
                .filter(r -> !r.issuer().peer().equals(identity.peerId()) && peers.test(r.issuer().peer()))
                .map(Space.Issued::entry)
                .findFirst().orElse(null);
    }

    /**
     * Writes a replica's result again under this connector's identity, so a requester that invoked
     * through this connector's card reads it (CC-L-08); remembered so a retry here never runs.
     */
    private void mirror(SpaceEvent<AssetInvocationResult> event) {
        Predicate<PeerId> peers = replicas;
        if (!running || peers == null || event.kind() != SpaceEvent.Kind.WRITTEN) {
            return;
        }
        PeerId from = event.issuer().peer();
        AssetInvocationResult result = event.entry();
        if (from.equals(identity.peerId()) || !peers.test(from) || !freshnessByAsset.containsKey(result.asset())) {
            return;
        }
        String id = result.invocationId();
        synchronized (mirrorLock) {
            // An id this connector answered is mirrored only when the space refused its completion, which
            // wrote no result: then the replica's result is the only answer a requester through this card gets.
            boolean owed = owedMirror.remove(id);
            if (!owed && answered.containsKey(id)) {
                return;
            }
            if (!owed) {
                remember(id, result);
            }
            writeMirror(result);
        }
    }

    private void writeMirror(AssetInvocationResult result) {
        Duration lease = resultLease(result);
        // Counted before the write, so a requester that already reads the mirrored result never sees the count lag
        // it (found under parallel test load, AssetInvocationsClusterTest, 2026-11-22); a failed write is uncounted.
        mirrored.incrementAndGet();
        try {
            invocationSpace.write(result, Lease.of(lease));
        } catch (RuntimeException e) {
            mirrored.decrementAndGet();
            LOG.log(System.Logger.Level.WARNING, "mirroring result " + result.invocationId() + " failed", e);
        }
    }

    private ai.badmonkey.agentspaces.common.time.TimeSource renewTimeSource() {
        return clock instanceof ai.badmonkey.agentspaces.common.time.TimeSource source
                && !ai.badmonkey.agentspaces.common.time.TimeSources.followsWall(source)
                ? source : ai.badmonkey.agentspaces.common.time.TimeSource.system();
    }

    /**
     * Starts renewing a held invocation's claim every half {@link #invokeLease}, so an operation
     * that waits in a queue/buffer or outlasts the lease keeps the invocation claimed and a retry
     * under the same id waits for this run instead of starting another (CC-L-03, C05). When
     * {@code targetStarted} is false (queued/buffered), renewal runs without starting the hold
     * limit or watchdog until {@link HeldInvocation#beginRunning()} marks target execution.
     */
    private HeldInvocation startHeld(TakenEntry<AssetInvocation> taken, boolean targetStarted) {
        Duration lease = invokeLease;
        // §10.16, owner decision 2 (2026-11-22): the watchdog names an operation that holds its claim long, and an
        // optional hold limit (off by default) stops the renewal of a hung one.
        ai.badmonkey.agentspaces.common.time.TimeSource time = renewTimeSource();
        return new HeldInvocation(taken, lease, taken.entry(), time, targetStarted);
    }

    /** Lightweight claim renewer for a duplicate follower waiting on an already in-flight invocation. */
    private final class WaitingRenewer {
        private final java.util.concurrent.atomic.AtomicBoolean stopped = new java.util.concurrent.atomic.AtomicBoolean();
        private final Thread thread;

        WaitingRenewer(TakenEntry<AssetInvocation> taken, String id) {
            Duration lease = invokeLease;
            Duration every = lease.dividedBy(2).isZero() ? lease : lease.dividedBy(2);
            ai.badmonkey.agentspaces.common.time.TimeSource time = renewTimeSource();
            this.thread = Thread.ofVirtual().name("connector-wait-renew-" + id).start(() -> {
                while (!stopped.get() && !Thread.currentThread().isInterrupted() && running) {
                    try {
                        time.sleep(every);
                    } catch (InterruptedException e) {
                        return;
                    }
                    if (stopped.get() || !running) {
                        return;
                    }
                    try {
                        taken.renew(lease);
                        renewals.incrementAndGet();
                    } catch (RuntimeException e) {
                        return;
                    }
                }
            });
        }

        void stop() {
            if (stopped.compareAndSet(false, true)) {
                thread.interrupt();
            }
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        try {
            closeable.close();
        } catch (Exception ignored) {
            // a listener registration; nothing to undo
        }
    }

    /** Held invocations whose claim lapsed while the operation ran (C05); their results completed nothing. */
    private final java.util.concurrent.atomic.AtomicLong lateTakes = new java.util.concurrent.atomic.AtomicLong();
    /** Held invocations a wake or a wall step renewed at once (C05). */
    private final java.util.concurrent.atomic.AtomicLong wakeRenewals = new java.util.concurrent.atomic.AtomicLong();

    /**
     * How many held invocations lapsed while their operation ran (SPEC v0.1.37 §7.4 and §9.4, C05, as
     * {@code AgentBinder.lateTakes()}): the claim was no longer this connector's ({@link TakenEntry#held()}: another
     * claim displaced it), its renewal was refused, or the wall time passed its own lease end, most often across a
     * sleep the monotonic renewal did not count. Each stopped renewing for good and its result completed nothing.
     *
     * @return the count
     */
    public long lateTakes() {
        return lateTakes.get();
    }

    /**
     * How many held invocations a wake or a wall step renewed at once because their claim still held (C05).
     *
     * @return the count
     */
    public long wakeRenewals() {
        return wakeRenewals.get();
    }

    /**
     * One held invocation while it waits or its operation runs: its own lease end on the wall clock, renewed by the
     * renewer and by a wake's re-check (C05). Once lapsed it stays lapsed: nothing renews it again, and its result is
     * late. Guarded by itself.
     */
    final class HeldInvocation implements AutoCloseable {
        final TakenEntry<AssetInvocation> taken;
        final Duration lease;
        final AssetInvocation invocation;
        final ai.badmonkey.agentspaces.common.time.TimeSource time;
        private boolean targetStarted;
        private long runningSinceNanos;
        private Duration limit;
        private ai.badmonkey.agentspaces.common.time.Watchdog.Registration heldWatch;
        private final Thread renewer;
        private final AutoCloseable woke;
        private final AutoCloseable late;
        private final java.util.concurrent.atomic.AtomicBoolean closed = new java.util.concurrent.atomic.AtomicBoolean();
        long expiresAtMillis;
        private boolean lapsed;
        /** Set when the renewal ended for good: the hold limit, close, or a failed renewal. */
        private boolean stopped;
        volatile String lapseCause;
        volatile AssetInvocationResult result;

        HeldInvocation(TakenEntry<AssetInvocation> taken, Duration lease, AssetInvocation invocation,
                       ai.badmonkey.agentspaces.common.time.TimeSource time, boolean targetStarted) {
            this.taken = taken;
            this.lease = lease;
            this.invocation = invocation;
            this.time = time;
            this.expiresAtMillis = clock.millis() + lease.toMillis();
            if (targetStarted) {
                beginRunning();
            }
            Duration every = lease.dividedBy(2).isZero() ? lease : lease.dividedBy(2);
            // The renewal ends with the operation or with this connector, whichever comes first: close() interrupts the
            // invoke loop, but an operation that ignores the interrupt would otherwise hold its claim for as long as it
            // hung, and no replica could take it (srad/agentspaces-event-loop.md §10.14). It ends, too, once the claim
            // has lapsed (C05).
            this.renewer = Thread.ofVirtual().name("connector-renew-" + invocation.invocationId()).start(() -> {
                while (!Thread.currentThread().isInterrupted() && running && !closed.get()) {
                    try {
                        time.sleep(every);
                    } catch (InterruptedException e) {
                        return;
                    }
                    if (!running || closed.get()) {
                        return; // closed while this slept
                    }
                    if (!renew(false)) {
                        return;
                    }
                }
            });
            // C05 (SPEC v0.1.37 §7.4 and §9.4, as AgentBinder's held take): a wake from a sleep, any wall step, or a
            // timer wake more than 30 s late with no wall step (a frozen process) re-checks the claim at once
            this.woke = time.onWallStep(step -> renew(true));
            this.late = time.onLateWake(lateness -> renew(true));
        }

        /**
         * Marks the start of actual target execution (excluding any prior queue/buffer wait), arming both the
         * optional hold limit and the watchdog registration. Returns false if the claim already closed or lapsed.
         */
        synchronized boolean beginRunning() {
            if (closed.get() || judgeLapse(clock.millis())) {
                return false;
            }
            if (!targetStarted) {
                targetStarted = true;
                runningSinceNanos = time.monoNanos();
                limit = holdLimit;
                heldWatch = time.watchdog().registerHeld(
                        new ai.badmonkey.agentspaces.common.time.Watchdog.Held(connectorName,
                                invocation.asset() + "/" + invocation.operation(), String.valueOf(taken.entryId()),
                                runningSinceNanos));
            }
            return true;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                ai.badmonkey.agentspaces.common.time.Watchdog.Registration watch;
                synchronized (this) {
                    stopped = true;
                    watch = heldWatch;
                    heldWatch = null;
                }
                renewer.interrupt();
                closeQuietly(woke);
                closeQuietly(late);
                if (watch != null) {
                    watch.close();
                }
            }
        }

        /** Marks the claim lapsed once it is no longer this connector's or the wall clock passed its lease end. */
        private boolean judgeLapse(long nowMillis) {
            if (lapsed) {
                return true;
            }
            if (nowMillis >= expiresAtMillis) {
                lapse("its lease ended at " + Instant.ofEpochMilli(expiresAtMillis) + "; a sleep outlasted it");
            } else if (!taken.held()) {
                lapse("its claim is no longer this connector's: another claim displaced it");
            }
            return lapsed;
        }

        private void lapse(String cause) {
            lapsed = true;
            lapseCause = cause;
            lateTakes.incrementAndGet();
            LOG.log(System.Logger.Level.WARNING, "invocation " + invocation.invocationId() + " (" + invocation.asset()
                    + "/" + invocation.operation() + ") lapsed while its operation ran (" + cause + "); it is no"
                    + " longer renewed and its result will complete nothing (C05)");
        }

        /** Whether the claim lapsed; judged now as well, so a result never completes past the lease's end. */
        synchronized boolean lapsed() {
            return judgeLapse(clock.millis());
        }

        /** Renews the claim for its lease if it may still be renewed; returns whether the renewer should go on. */
        synchronized boolean renew(boolean fromWake) {
            if (closed.get() || stopped || !running) {
                return false;
            }
            long now = clock.millis();
            if (judgeLapse(now)) {
                return false;
            }
            if (targetStarted && limit != null && time.monoNanos() - runningSinceNanos >= limit.toNanos()) {
                stopped = true;
                holdLimitStops.incrementAndGet();
                LOG.log(System.Logger.Level.WARNING, "operation " + invocation.operation() + " on asset "
                        + invocation.asset() + " held invocation " + invocation.invocationId() + " past the hold"
                        + " limit of " + limit.toMillis() + " ms; its claim is no longer renewed and lapses");
                return false;
            }
            try {
                taken.renew(lease);
                expiresAtMillis = now + lease.toMillis();
                renewals.incrementAndGet();
                if (fromWake) {
                    wakeRenewals.incrementAndGet();
                }
                return true;
            } catch (ai.badmonkey.agentspaces.api.error.LeaseExpiredException e) {
                lapse("its renewal was refused: " + e.getMessage()); // the claim went between the check and here
                return false;
            } catch (RuntimeException e) {
                stopped = true;
                LOG.log(System.Logger.Level.WARNING, "renewing the claim on invocation "
                        + invocation.invocationId() + " failed", e);
                return false;
            }
        }
    }

    /** The hold limit of a held operation; null: off (the default). */
    private volatile Duration holdLimit;
    private final java.util.concurrent.atomic.AtomicLong holdLimitStops = new java.util.concurrent.atomic.AtomicLong();

    /**
     * Sets the hold limit of a held operation (srad/agentspaces-event-loop.md §10.16, owner decision 2 of 2026-11-22):
     * once an operation has held its invocation this long, the claim is no longer renewed and lapses to another
     * replica at the lease's end; the operation itself is left running. Off by default, so a long operation keeps its
     * claim while it runs.
     *
     * @param limit the limit, or null or zero for none
     * @return this runtime
     */
    public ConnectorRuntime holdLimit(Duration limit) {
        if (limit != null && limit.isNegative()) {
            throw new IllegalArgumentException("the hold limit must not be negative: " + limit);
        }
        this.holdLimit = limit == null || limit.isZero() ? null : limit;
        return this;
    }

    /**
     * The hold limit in force, or null when off (the default); a host that sets it from
     * {@code agentspaces.watchdog.connector-hold-limit} reads it back (§10.35).
     *
     * @return the limit, or null
     */
    public Duration holdLimit() {
        return holdLimit;
    }

    /**
     * How many claim renewals the hold limit stopped.
     *
     * @return the count
     */
    public long holdLimitStops() {
        return holdLimitStops.get();
    }

    private AssetInvocationResult run(AssetInvocation invocation, PeerId requester, AgentId signer, byte[] signerKey) {
        AssetProvider.InvokeResult outcome;
        try {
            invoked.incrementAndGet();
            outcome = provider.invoke(invocation.asset(), invocation.operation(), invocation.params(),
                    invocation.invocationId(), requester, signer, signerKey);
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "operation " + invocation.operation() + " on asset "
                    + invocation.asset() + " failed", e);
            outcome = AssetProvider.InvokeResult.failed("target-error", "target", String.valueOf(e.getMessage()));
        }
        return AssetInvocationResult.of(invocation, outcome);
    }

    /**
     * Writes the result (leased for the asset's freshness window, or 30 s on an error) and completes the take;
     * returns whether the completion, and so the result, landed.
     *
     * <p>The space refuses the completion, writing no result, when the take lapsed, or when a replica's better
     * claim displaced it or the claim the lattice keeps acknowledges a displaced replica's completion (SPEC §7.4,
     * the settle guarantee). The id stays answered here, so the target never runs again, but this connector then
     * holds no result under its identity, and a requester that invoked through its card reads only that. So a
     * replica's result is mirrored: at once when it is already here, otherwise when it lands. Before this, the
     * mirror skipped every answered id, and such a requester waited out its timeout unless this connector happened
     * to take its retry (AssetInvocationsClusterTest, R2, 2026-11-16).
     */
    private boolean finish(Space space, TakenEntry<AssetInvocation> taken, AssetInvocationResult result) {
        Duration lease = resultLease(result);
        try {
            space.complete(taken, result, Lease.of(lease));
            return true;
        } catch (RuntimeException refused) {
            LOG.log(System.Logger.Level.WARNING, "completing invocation " + result.invocationId() + " failed", refused);
            oweMirror(space, result.invocationId());
            return false;
        }
    }

    /**
     * An answered invocation for which this connector wrote no result (its completion refused, or its claim lapsed):
     * a replica's result is mirrored now when one is there, else when it arrives.
     */
    private void oweMirror(Space space, String id) {
        if (replicas != null) {
            synchronized (mirrorLock) {
                AssetInvocationResult fromReplica = replicaResult(space, id);
                if (fromReplica != null) {
                    writeMirror(fromReplica);
                } else {
                    owedMirror.add(id);
                }
            }
        }
    }

    /**
     * The lease of an invocation's result: the asset's freshness when it succeeded; {@link #NOT_FINAL_RESULT_LEASE} when
     * it is not final ({@link #notFinal}), so a retry under the same id soon reaches the source again rather than this
     * answer (task 13982aba: a page resends a write after 1, 2 and 4 s); else {@link #FAILURE_RESULT_LEASE}.
     */
    private Duration resultLease(AssetInvocationResult result) {
        return result.ok() ? leaseOf(result.asset())
                : notFinal(result) ? NOT_FINAL_RESULT_LEASE : FAILURE_RESULT_LEASE;
    }

    /**
     * The lease of an asset's result or change: its freshness window, or {@link #MIN_RESULT_LEASE} when the asset is
     * always live ({@link #alwaysLive}), whose window no lease can carry.
     */
    private Duration leaseOf(String asset) {
        Duration declared = freshnessByAsset.getOrDefault(asset, defaultFreshness);
        return alwaysLive(declared) ? MIN_RESULT_LEASE : declared;
    }

    /** Whether a freshness window of zero or less ({@code PT0S}) declares the asset always live. */
    private static boolean alwaysLive(Duration freshness) {
        return freshness.isZero() || freshness.isNegative();
    }

    /**
     * Whether a refusal ran nothing and is not final, so a retry under the same id is judged again: {@code approval-pending}
     * (srad/replica-caught-up.md §20) and {@code unavailable} (SPEC §6.1a: the provider cannot answer now and the asker
     * may try again; task 13982aba).
     */
    static boolean notFinal(AssetInvocationResult result) {
        return !result.ok() && (PENDING_APPROVAL.equals(result.error()) || UNAVAILABLE.equals(result.error()));
    }

    private void remember(String id, AssetInvocationResult result) {
        if (notFinal(result)) {
            // srad/replica-caught-up.md §20: an approval not decided here yet, or a ticket on a replica still catching
            // up, ran nothing and is not final. A retry under the same id is judged again, so the approval runs once
            // it arrives (the feed tries an approved write again under one id); remembered, it answered pending for a day.
            // The same for unavailable (SPEC §6.1a: the provider cannot answer now and the asker may try again), such as
            // a records provider whose replica is still catching up: remembered, a page's resend of the same submission
            // was answered unavailable for a day and the write never landed (task 13982aba)
            return;
        }
        Instant now = clock.instant();
        answered.values().removeIf(entry -> Duration.between(entry.at(), now).compareTo(invocationRetention) > 0);
        owedMirror.removeIf(owed -> !answered.containsKey(owed));
        answered.put(id, new Answered(result, now));
    }

    private void completeQuietly(Space space, TakenEntry<?> taken) {
        try {
            space.complete(taken);
        } catch (RuntimeException lapsed) {
            // The take lease lapsed; nothing to do.
        }
    }

    private Duration parseFreshness(String freshness) {
        try {
            return Duration.parse(freshness);
        } catch (RuntimeException e) {
            return defaultFreshness;
        }
    }
}
