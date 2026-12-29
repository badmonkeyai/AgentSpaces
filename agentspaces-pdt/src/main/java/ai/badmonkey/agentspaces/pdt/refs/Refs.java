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
package ai.badmonkey.agentspaces.pdt.refs;

import ai.badmonkey.agentspaces.agent.pdt.PRef;
import ai.badmonkey.agentspaces.api.entry.EntryId;
import ai.badmonkey.agentspaces.api.error.LeaseExpiredException;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.EntryHandle;
import ai.badmonkey.agentspaces.api.space.Matchers;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.SpaceEvent;
import ai.badmonkey.agentspaces.api.space.Subscription;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.hlc.HlcTimestamp;
import ai.badmonkey.agentspaces.common.hlc.HybridLogicalClock;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.agent.content.Holding;
import ai.badmonkey.agentspaces.content.FetchOptions;
import ai.badmonkey.agentspaces.content.tree.TreeFetch;
import ai.badmonkey.agentspaces.pdt.NodeStore;
import ai.badmonkey.agentspaces.pdt.NodeUnavailableException;
import ai.badmonkey.agentspaces.pdt.blob.BlobIdentity;
import ai.badmonkey.agentspaces.pdt.blob.FileEntry;
import ai.badmonkey.agentspaces.pdt.blob.PBlob;
import ai.badmonkey.agentspaces.pdt.kinds.VgNode;
import ai.badmonkey.agentspaces.pdt.store.Retention;
import ai.badmonkey.agentspaces.pdt.swarm.PdtSwarm;
import ai.badmonkey.agentspaces.pdt.values.Codec;
import ai.badmonkey.agentspaces.pdt.values.Merge;
import ai.badmonkey.agentspaces.pdt.values.NodeLoader;
import ai.badmonkey.agentspaces.pdt.values.PDb;
import ai.badmonkey.agentspaces.pdt.values.PMap;
import ai.badmonkey.agentspaces.pdt.values.PSet;
import ai.badmonkey.agentspaces.pdt.values.PVector;

import java.time.Duration;
import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

/**
 * The ref engine (srad/agentspaces-pdt.md §3.6, §6.4 S1, S4, S5; group R; PD-P-04;
 * PD-X-07): heads, deref, swap in both modes, the inline delta at both ends, the
 * merge of §3.6.1, head leases, and the retained history, over one ref space and
 * one {@link PdtSwarm}.
 *
 * <p>A ref is the set of live {@code PRef} entries with one name in the space;
 * its heads are the entries no other live entry with a larger seq lists in its
 * base, with equal roots folded into one (PD-R-08); a swap that recreates an
 * ancestor's content gets the ancestor's root and stays a head by its seq,
 * because content addressing makes the root the version's name and only the
 * seq tells a revert from the version it reverted to. The engine reads entries through
 * {@code Space.readAllEntries} and hears new ones through {@code Space.notify}
 * on {@code Template.of(PRef.class).whereTag("name", eq(name))} (PD-R-07). The
 * space's own admission decides who may write a head: a refused record never
 * enters the replica, and the engine adds one check of its own, ignoring a head
 * whose root fails to load and verify within the load timeout (PD-P-04, S7). A
 * head whose root or base is not a CID, whose seq is above {@code PRef.MAX_SEQ},
 * or whose record fails any other bound of {@code PRef.violation()} is ignored
 * and counted before anything parses it.
 *
 * <p>Reading. {@code deref} loads the single head, or merges several: maps,
 * sets, and trees key-wise and three-way against the lowest common base found by
 * walking base links over held versions for at most {@value #MAX_BASE_STEPS}
 * steps (the empty value when the walks share no version and all end at first
 * versions within the bound), both-side conflicts to the head with the later
 * issued HLC (ties by the issuer's PeerId bytes); vectors and blobs to the
 * later head whole, unless {@link #mergeFor} registered a function for the name
 * (PD-R-05, PD-R-06). A
 * reader merges on read and never writes; every member computes the same result
 * from the same heads. A deref with several heads to fetch starts every fetch
 * first and waits for them together against one load timeout, so N unloadable
 * heads cost one timeout, and a merge function that throws or does not fit the
 * ref's kind falls back to the rule with reason {@code MERGE_FUNCTION_FAILED}.
 *
 * <p>Writing. {@code swap} builds the value over a recording store so every node
 * the function creates is captured, flushes the new root, and writes a head whose
 * base lists the heads it read and whose seq is one more than their largest
 * (PD-R-03); when the captured nodes reachable from the new root total at most
 * the inline bound they ride on the head (PD-X-07, S1), else readers fetch the
 * delta with their retained roots as haves (S2). The writer pins and holds the
 * new root, releases the pin of the root it superseded, and cancels its own
 * superseded heads {@value #CANCEL_GRACE_MILLIS} ms later on the tick, two
 * gossip rounds, so a lagging reader still finds a base, and not while a version
 * it supersedes is still live, whoever owns it, so a parent goes before its child
 * and never becomes a head again through a cancelled successor. An own head counts as
 * superseded only while it lies below the lowest common base of the held heads
 * (the base the merge picks): a head that only an unloadable successor lists
 * stays live, and every version on a path from a head to the common base stays
 * live while the fork lasts, so a reader that joins later walks the same graph
 * to the same base (PD-R-06); a live head this writer has not loaded yet but
 * still expects to bounds that base from below, because the base the fleet
 * picks once the head lands lies no higher than the one it shares with the
 * held heads; a base cancelled before a lagging writer forked off it is
 * fetched by root from the heads' issuers. In linear mode the head is taken under the space's
 * conflict strategy and the successor completes the take (PD-R-04, S5), the
 * {@code @SpaceReduce} pattern; a first head is written only when this engine
 * never saw a version, a take, or a live entry of the name.
 *
 * <p>Leases. A head lease defaults to ten minutes and the writer renews it at
 * half-life on the tick; when a head lapses, a member that holds its root
 * complete rewrites it with the same root, base, and seq under its own signature
 * (PD-R-08), carrying the original issue stamp and issuer in the reserved attrs
 * {@code pdt.issued} and {@code pdt.issuer}, so the merge order of the version
 * does not move with the rewrite. The pair is advisory: a head whose
 * {@code pdt.issued} is absent, null, not text, or no acceptable canonical
 * stamp, or whose {@code pdt.issuer} is present and null, not text, or no agent
 * id, orders by its entry's own stamp and issuer together, and nothing is
 * refused or counted for it (HLC round five, 2026-11-08, decision E10).
 *
 * <p>Version graph (PDT 2 phase 1, P2-V-01, P2-V-02; srad/agentspaces-pdt2.md §3.10). Every head
 * a writer publishes names its {@code vg} node in the reserved attribute {@code pdt.ancestry}:
 * the version's root, its bases, the issuer, a stamp, and a link to the {@code vg} node of each
 * base the writer knows one for. The writer stores the node beside the delta, never inline, and
 * keeps it while the version is live, and the collector keeps the chain below it through the
 * links; the writer also fetches and holds each node it links, so the writer named in a chain
 * node holds the next one, and a reader fetches nothing for the chain until a walk needs it. A base walk reads a version from the live entries when it can and from the chain
 * otherwise, so a version whose entry left every replica still has its bases: the merge fetches
 * the chain nodes it lacks by {@code NODE_WANT} from the heads' issuers and their holders, and
 * the cancellation rule reads the chain nodes the store holds. A head whose {@code pdt.ancestry}
 * is absent, no canonical dag-cbor CID, or names no {@code vg} node of its own root is a head
 * without ancestry, read from the memory of the versions seen, as before. A sealed store writes
 * no chain, because a keyless member could not read it.
 *
 * <p>Eager push (PDT 2 phase 5, group P; srad/agentspaces-pdt2.md §3.4). With push on, a writer whose delta does
 * not ride inline announces the push on its head ({@link PushPublisher#ATTR}) and publishes the delta's nodes as
 * {@link PushBundle} rumours on the ref's stream {@code pdt:<space>:<name>} ({@link PushPublisher}); a full follower
 * with push on follows the stream ({@link PushReceiver}), stores the nodes the announced root reaches, and sends no
 * request when they complete it. A follower whose announced push is still incomplete after the grace fetches what is
 * missing by {@code TREE_WANT}, and a head without the attribute is fetched at once.
 *
 * <p>Threading. Space events arrive on the space's delivery thread; deref and
 * swap run on the caller's thread; the tick runs on the host's scheduler. State
 * is guarded by short critical sections and no lock is held across a space call,
 * a fetch wait, or a listener.
 */
public final class Refs implements AutoCloseable {
    private static final boolean TRACE = Boolean.getBoolean("pdt.trace");

    /** The default head lease (PD-R-08). */
    public static final Duration DEFAULT_HEAD_LEASE = Duration.ofMinutes(10);

    /**
     * The default take lease of a linear swap (srad/agentspaces-event-loop.md EL-E-08): held only from the take to its
     * complete, which the swap bounds by its own take and load timeouts (5 s and 10 s), so 30 s exceeds the hold.
     */
    public static final Duration DEFAULT_TAKE_LEASE = Duration.ofSeconds(30);

    /** The grace before a superseded own head is cancelled: two gossip rounds (PD-R-03). */
    public static final long CANCEL_GRACE_MILLIS = 2_000;

    /** The most base links a common-base walk follows (PD-R-06). */
    public static final int MAX_BASE_STEPS = 64;

    /**
     * The skew margin past {@code wall + MAX_DRIFT} within which a {@code pdt.issued} attr still
     * orders a head (HLC round six, 2026-11-08, ruling R2): the five seconds of the far-future
     * margin a frame's stamp is judged by ({@code PeerNode.FAR_FUTURE_SKEW_MARGIN_MILLIS}, which
     * this module names without importing the peer node).
     */
    static final long ISSUED_SKEW_MARGIN_MILLIS = 5_000L;

    /** The most entries of one name read at once; a read that fills it counts in {@link #entriesTruncated}. */
    public static final int MAX_ENTRIES = 4096;

    /** The most roots whose completeness is remembered (§6.7 row 4). */
    static final int COMPLETE_CAPACITY = 4096;

    /** The longest wait before a root whose fetch failed is fetched again, as a multiple of the load timeout (swarm retries). */
    static final int UNLOADABLE_BACKOFF = 4;

    /**
     * The first wait before a root whose fetch failed is fetched again; each later failure doubles it up to
     * {@link #UNLOADABLE_BACKOFF} load timeouts, with a random spread of up to half (swarm retries, ROBUSTNESS.md §10.3 P2).
     */
    static final long RETRY_BASE_MILLIS = 1_000;

    /** Why a live head was left out of a read while its root was still loading (swarm retries, ROBUSTNESS.md §10.3 P1). */
    enum Late {
        /** A deref waited the load timeout and the fetch was still running. */
        TIMEOUT,
        /** The fetch failed; the tick fetches the root again after a backoff. */
        FAILED_FETCH,
        /** The lazy load of the root node did not finish within the load timeout; the batch runs on. */
        LAZY_LOAD
    }

    /**
     * The heads left out of reads while their roots were still loading, by cause, each live entry counted once per
     * cause (swarm retries, ROBUSTNESS.md §10.3 P1). Heads ignored for a fault count in {@link #headsIgnored} instead.
     *
     * @param timeout     a deref's wait ended with the fetch still running
     * @param failedFetch the fetch failed and a retry is due
     * @param lazyLoad    the lazy load of the root node ran past the load timeout
     */
    public record LateHeads(long timeout, long failedFetch, long lazyLoad) {
        /** Every late head. */
        public long total() {
            return timeout + failedFetch + lazyLoad;
        }
    }

    /**
     * A root whose fetch failed: its failures so far and when its next fetch is due (swarm retries), on the engine's
     * local base ({@link #periods}, EL-C-04), so a wall step neither holds nor hurries a retry.
     */
    private static final class Retry {
        int failures;
        long dueMillis;
    }

    /** One count of a late head, so a live entry counts once per cause. */
    private record LateNote(EntryId entry, Late cause) {
    }

    /** The common base of heads that are all first versions, or whose walks all end at first versions: the empty value. */
    private static final String EMPTY_BASE = "";

    /** The most haves a delta fetch names: the wire bound of PD-X-02. */
    public static final int MAX_HAVES = 64;

    /** The most versions remembered per ref for base walks. */
    static final int KNOWN_CAPACITY = 4096;

    /** The lease of the engine's notify subscriptions. */
    private static final Duration SUBSCRIPTION_LEASE = Duration.ofHours(24);

    /**
     * The engine's settings.
     *
     * @param loadTimeout how long a deref waits for a head's fetch (PD-V-06)
     * @param inlineDelta the largest delta carried on a head, in bytes (PD-X-07)
     * @param followFull  whether a reader fetches each new head's tree at once; lazy readers load nodes on get
     * @param sealing     the sealing every head names
     * @param headLease   the write lease of a head (PD-R-08)
     * @param takeLease   the take lease of a linear swap
     * @param takeTimeout how long a linear swap waits for the head
     * @param takeRetries how many takes a linear swap attempts after a timeout
     * @param modes       the configured mode per ref name; absent names follow their first head, else multi
     * @param follows     the configured follow per ref name, true for full and false for lazy; absent names take
     *                    {@code followFull} (PDT 2 phase 7, P2-X-08)
     * @param cancelGrace how long a writer keeps a superseded own head before cancelling it: two gossip
     *                    rounds, at least {@value #CANCEL_GRACE_MILLIS} ms (PD-R-03)
     */
    public record Config(Duration loadTimeout, int inlineDelta, boolean followFull, String sealing, Duration headLease,
                         Duration takeLease, Duration takeTimeout, int takeRetries, Map<String, String> modes,
                         Map<String, Boolean> follows, Duration cancelGrace) {

        public Config {
            Objects.requireNonNull(loadTimeout, "loadTimeout");
            Objects.requireNonNull(sealing, "sealing");
            Objects.requireNonNull(headLease, "headLease");
            Objects.requireNonNull(takeLease, "takeLease");
            Objects.requireNonNull(takeTimeout, "takeTimeout");
            Objects.requireNonNull(cancelGrace, "cancelGrace");
            if (cancelGrace.toMillis() < CANCEL_GRACE_MILLIS) {
                throw new IllegalArgumentException("cancelGrace is at least " + CANCEL_GRACE_MILLIS + " ms");
            }
            if (inlineDelta < 0 || inlineDelta > PRef.INLINE_DELTA_BYTES) {
                throw new IllegalArgumentException("inlineDelta must be in [0, " + PRef.INLINE_DELTA_BYTES + "], got " + inlineDelta);
            }
            if (takeRetries < 0) {
                throw new IllegalArgumentException("takeRetries must not be negative");
            }
            modes = modes == null ? Map.of() : Map.copyOf(modes);
            follows = follows == null ? Map.of() : Map.copyOf(follows);
        }

        /**
         * Whether a reader fetches each new head's tree of a ref at once: the ref's configured follow, else
         * {@link #followFull} (PDT 2 phase 7, P2-X-08). A kind that never loads lazily is fetched either way.
         *
         * @param name the ref name
         * @return true for full, false for lazy
         */
        public boolean followsFully(String name) {
            return follows.getOrDefault(name, followFull);
        }

        /** The defaults of §7.2. */
        public static Config defaults() {
            return new Config(Duration.ofSeconds(10), PRef.INLINE_DELTA_BYTES, true, PRef.SEALING_NONE,
                    DEFAULT_HEAD_LEASE, DEFAULT_TAKE_LEASE, Duration.ofSeconds(5), 3, Map.of(), Map.of(),
                    Duration.ofMillis(CANCEL_GRACE_MILLIS));
        }
    }

    /** What a deref computed: the value and the heads it came from. */
    public record Result<T>(T value, Heads heads) {
    }

    /** One head entry this peer wrote, for renewal and cancellation; several may share a root after a revert. */
    private static final class Own {
        final EntryHandle handle;
        final String root;
        /** On the local base ({@link #periods}, EL-C-04): the renewal falls at half-life of real time, never later. */
        long lastRenewMillis;
        long renewalRetryAt = Long.MIN_VALUE;
        /** On the local base, as the renewal. */
        Long supersededAtMillis;
        /** The bases the entry names, so a displaced entry goes once the versions it supersedes are gone. */
        final List<String> base;
        /** A later own entry for the same root displaced this one: it goes, after the grace, once none of its bases is live. */
        boolean displaced;

        Own(EntryHandle handle, String root, long nowMillis, List<String> base) {
            this.handle = handle;
            this.root = root;
            this.lastRenewMillis = nowMillis;
            this.base = List.copyOf(base);
        }
    }

    /** A delta fetch started for a head. */
    private static final class Pending {
        final TreeFetch fetch;
        final Heads.Head head;
        final long startedMillis;
        /**
         * Set once a deref waited the load timeout in vain, and from the start for a retry; later derefs skip the head
         * until the tick settles it.
         */
        volatile boolean timedOut;
        /** A base of a head fetched so the version graph stays held (PD-R-06); not a head, so no watcher hears it. */
        final boolean base;

        Pending(TreeFetch fetch, Heads.Head head, long startedMillis, boolean base) {
            this.fetch = fetch;
            this.head = head;
            this.startedMillis = startedMillis;
            this.base = base;
        }
    }

    /** The engine's state for one ref name. */
    static final class State<T> {
        /** Entries a TAKEN event named and no COMPLETED, EXPIRED, or REAPPEARED event released: a take is under way. */
        final Set<EntryId> takenEntries = ConcurrentHashMap.newKeySet();
        /** The ids of every entry of the name read last, well formed or not, so ignored entries are pruned against them. */
        volatile Set<EntryId> liveIds = Set.of();
        /** Roots whose fetch failed, with when the next fetch is due, so neither a deref nor the tick starts it again at once. */
        final Map<String, Retry> unloadable = new LinkedHashMap<>(16, 0.75f, false) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Retry> eldest) {
                return size() > MAX_HAVES;
            }
        };
        final String name;
        final RefKind<T> kind;
        final Template<PRef> template;
        final String configuredMode;
        volatile String observedMode;
        final Map<String, Heads.Head> known = new LinkedHashMap<>(64, 0.75f, false) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Heads.Head> eldest) {
                return size() > KNOWN_CAPACITY;
            }
        };
        /** The {@code vg} node each version names, by root, from a head's {@code pdt.ancestry} or a chain link (P2-V-01); under {@code known}'s lock. */
        final Map<String, String> ancestry = new LinkedHashMap<>(64, 0.75f, false) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, String> eldest) {
                return size() > KNOWN_CAPACITY;
            }
        };
        /** The identity each version of a blob ref claims, by root, from its head's {@code pdt.blake3} and {@code pdt.bao} (P2-B-01); under {@code known}'s lock. */
        final Map<String, BlobIdentity> identities = new LinkedHashMap<>(16, 0.75f, false) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, BlobIdentity> eldest) {
                return size() > KNOWN_CAPACITY;
            }
        };
        /** The chain nodes this writer linked and lacks, with their heads' issuers, fetched in one batch per tick (P2-V-01). */
        final Map<String, PeerId> chainWanted = new ConcurrentHashMap<>();
        /**
         * The chain nodes a walk could not get, with when the next ask is due, so a read during the backoff leaves the
         * link out at once (P2-V-02; swarm retries, ROBUSTNESS.md §10.2).
         */
        final Map<String, Retry> chainMisses = new LinkedHashMap<>(16, 0.75f, false) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Retry> eldest) {
                return size() > KNOWN_CAPACITY;
            }
        };
        /** The batch of {@link #chainWanted} in flight, at most one per ref. */
        volatile TreeFetch chainBatch;
        /** The chain nodes read, by the root they describe (P2-V-02); under {@code known}'s lock. */
        final Map<String, VgNode> chain = new LinkedHashMap<>(64, 0.75f, false) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, VgNode> eldest) {
                return size() > KNOWN_CAPACITY;
            }
        };
        /** The head entries this peer wrote, by entry id; a revert within the grace gives one root two entries. */
        final Map<EntryId, Own> own = new LinkedHashMap<>();
        final Set<EntryId> ownEntries = ConcurrentHashMap.newKeySet();
        /** Roots this peer wrote heads for, recorded before the write so the inline event of an own head is known as own. */
        final Set<String> ownRoots = ConcurrentHashMap.newKeySet();
        /** The handle on the ref's push stream while this peer follows it (P2-P-02), else null. */
        volatile AutoCloseable pushFollow;
        /** The roots live at the previous tick, so a head that lapsed since is a rewrite candidate. */
        volatile Set<String> previousLive = Set.of();
        final Set<EntryId> ignoredEntries = ConcurrentHashMap.newKeySet();
        /** The late heads counted, by entry and cause, while the entries are live (swarm retries). */
        final Set<LateNote> lateNoted = ConcurrentHashMap.newKeySet();
        final Map<String, Pending> pending = new ConcurrentHashMap<>();
        /**
         * Heads whose root was not complete when their event fired: a gossip batch may deliver a head before its
         * base, so the next tick checks again before it starts a fetch, and a deref meanwhile starts one at once.
         */
        final Map<String, Heads.Head> recheck = new ConcurrentHashMap<>();
        /** The progress of the last settled fetches by root, for the panel and the tests (PD-C-08). */
        final Map<String, TreeFetch.Progress> fetched = new LinkedHashMap<>(16, 0.75f, false) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, TreeFetch.Progress> eldest) {
                return size() > MAX_HAVES;
            }
        };
        final Set<String> pinned = ConcurrentHashMap.newKeySet();
        /** Pinned roots this peer also advertises a holding for: versions whose delta travels by request. */
        final Set<String> heldRoots = ConcurrentHashMap.newKeySet();
        /** Roots a fetch completed here, which the swarm holds until they stop being live (PD-S-06). */
        final Set<String> fetchedRoots = ConcurrentHashMap.newKeySet();
        final List<Consumer<T>> watchers = new CopyOnWriteArrayList<>();
        final List<Consumer<PConflict>> conflictListeners = new CopyOnWriteArrayList<>();
        volatile Heads lastHeads;
        /** The last heads a read found loaded, which a read answers while every live version is still loading. */
        volatile Heads loadedHeads;
        volatile Set<String> liveRoots = Set.of();
        volatile Subscription subscription;
        volatile long subscriptionRenewedMillis;
        // ---- the quiet tick (idle-loop O4, reviews/IDLE-LOOP-2026-11-18.md): what the last full tick read
        /** The space's change signals when the last full tick began, or -1 when no full tick has been judged quiet. */
        long quietSignals = -1;
        /**
         * The earliest time a full tick has time-based work: a head lapses, a renewal, a cancel grace, a retry. On the
         * local base ({@link #periods}, EL-C-04), so a wall step back does not keep the engine quiet until the wall
         * catches up; a wall deadline (a head's lapse) is converted to it when it is computed.
         */
        long quietUntil = Long.MIN_VALUE;
        /** The heads a read last computed, as the last full tick saw them. */
        Heads quietLastHeads;
        /** How many own entries there were after the last full tick. */
        int quietOwn = -1;
        /** The held-cache epoch when the last full tick began. */
        long quietHeldEpoch = -1;
        long quietPushedEpoch = -1;

        State(String name, RefKind<T> kind, String configuredMode) {
            this.name = name;
            this.kind = kind;
            this.configuredMode = configuredMode;
            this.template = Template.of(PRef.class).whereTag(PRef.NAME_TAG, Matchers.eq(name));
        }

        String mode() {
            if (configuredMode != null) {
                return configuredMode;
            }
            String observed = observedMode;
            return observed == null ? PRef.MODE_MULTI : observed;
        }

        boolean linear() {
            return PRef.MODE_LINEAR.equals(mode());
        }

        Subscription addWatcher(Consumer<T> listener) {
            watchers.add(listener);
            return new Removal(() -> watchers.remove(listener));
        }

        Subscription addConflictListener(Consumer<PConflict> listener) {
            conflictListeners.add(listener);
            return new Removal(() -> conflictListeners.remove(listener));
        }
    }

    /** A subscription that only removes a listener. */
    private static final class Removal implements Subscription {
        private final Runnable remove;

        Removal(Runnable remove) {
            this.remove = remove;
        }

        @Override
        public void renew(Duration extension) {
        }

        @Override
        public void close() {
            remove.run();
        }
    }

    private final Space space;
    private final PdtSwarm swarm;
    private final NodeStore store;
    private final NodeLoader loader;
    private final Retention retention;
    private final InstantSource clock;
    /**
     * The base of the engine's local periods (srad/agentspaces-event-loop.md EL-C-04, §10.35): own heads' renewals at
     * half-life, the cancel grace, fetch retries, and the quiet tick's deadline, on the clock's monotonic time, so a wall
     * step moves none of them (a renewal comes at half-life of real time, sooner than the wall would say after a
     * forward step, never later after a back one). A head's lapse and the subscription stay on wall time. On a plain
     * clock a test moves by hand it follows that clock.
     */
    private final ai.badmonkey.agentspaces.common.time.TimeSource periods;
    private final Config config;
    /** The writer's side of eager push, or null with push off (P2-P-01). */
    private final PushPublisher pusher;
    /** The follower's side of eager push, or null with push off (P2-P-02). */
    private final PushReceiver receiver;
    private final Map<String, State<?>> states = new ConcurrentHashMap<>();
    private final Map<String, MergeFunction<?>> mergeFunctions = new ConcurrentHashMap<>();
    private final AtomicLong deltasInline = new AtomicLong();
    private final AtomicLong deltasFetched = new AtomicLong();
    private final AtomicLong conflicts = new AtomicLong();
    private final AtomicLong bytesReceived = new AtomicLong();
    private final AtomicLong headsIgnored = new AtomicLong();
    private final Map<Late, AtomicLong> headsLate = Map.of(Late.TIMEOUT, new AtomicLong(), Late.FAILED_FETCH, new AtomicLong(),
            Late.LAZY_LOAD, new AtomicLong());
    private final AtomicLong nodesDropped = new AtomicLong();
    private final AtomicLong headsRewritten = new AtomicLong();
    private final AtomicLong basesFetched = new AtomicLong();
    private final AtomicLong entriesTruncated = new AtomicLong();
    private final AtomicLong mergeFunctionFailures = new AtomicLong();
    private final AtomicLong chainNodesMissed = new AtomicLong();
    /** The kind a registered merge function was declared for, by name; absent when registered without one. */
    private final Map<String, String> mergeKinds = new ConcurrentHashMap<>();
    /**
     * Roots the store held complete when last asked, the oldest forgotten past
     * {@value #COMPLETE_CAPACITY}; a completeness walk costs the whole tree, so the answer is kept.
     */
    private final Map<String, Boolean> completeRoots = new LinkedHashMap<>(64, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
            return size() > COMPLETE_CAPACITY;
        }
    };
    private volatile boolean closed;

    /**
     * An engine.
     *
     * @param space     the ref space
     * @param swarm     the attached node store and swarm
     * @param retention the retained versions, fed on every version seen
     * @param clock     the clock of leases and grace periods
     * @param config    the settings
     * @param push      the settings of eager push (P2-P-01)
     */
    public Refs(Space space, PdtSwarm swarm, Retention retention, InstantSource clock, Config config, PushPublisher.Config push) {
        this.space = Objects.requireNonNull(space, "space");
        this.swarm = Objects.requireNonNull(swarm, "swarm");
        this.store = swarm.store();
        this.loader = swarm.loader();
        this.retention = Objects.requireNonNull(retention, "retention");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.periods = ai.badmonkey.agentspaces.common.time.TimeSources.of(clock);
        this.config = Objects.requireNonNull(config, "config");
        boolean pushing = Objects.requireNonNull(push, "push").enabled();
        this.pusher = pushing ? new PushPublisher(swarm.content(), clock, push) : null;
        this.receiver = pushing ? new PushReceiver(store, swarm.content(), clock, push) : null;
        if (receiver != null) {
            receiver.onChange(this::localChanged);
            receiver.onComplete(() -> {
                pushedEpoch.incrementAndGet();
                localChanged();
            });
        }
    }

    /**
     * Whether the store holds a version complete, remembered once true until
     * {@link #forgetHeld}; a root that is not a CID is never held, and the
     * question never throws (§6.7 row 6).
     */
    private boolean held(String root) {
        synchronized (completeRoots) {
            if (completeRoots.containsKey(root)) {
                return true;
            }
        }
        boolean complete;
        try {
            complete = store.complete(root);
        } catch (IllegalArgumentException malformed) {
            return false;
        }
        if (complete) {
            synchronized (completeRoots) {
                completeRoots.put(root, Boolean.TRUE);
            }
            return true;
        }
        return false;
    }

    /** Drops the remembered completeness, after a collection cycle removed nodes (PD-S-04). */
    public void forgetHeld() {
        synchronized (completeRoots) {
            completeRoots.clear();
        }
        heldEpoch.incrementAndGet();
        localChanged();
    }

    /** Told when an input of the quiet check changed outside the ref space (srad/agentspaces-event-loop.md DW-2). */
    private final List<Runnable> localChangeListeners = new java.util.concurrent.CopyOnWriteArrayList<>();

    /**
     * Registers a listener told when something the engine's quiet check reads changed without a change of the ref
     * space: this peer's own heads after a swap, the heads a deref read, the remembered completeness. A swap's write
     * signals the ref space before the engine records its own entry and its heads, so a loop that ran in between
     * kept the older quiet state and only the backstop's sweep found the rest (close-out gate,
     * srad/agentspaces-event-loop.md §10.39, EL-Q-REL-03). The listener only wakes: it never blocks or re-enters.
     *
     * @param listener the wake
     * @return closing it removes the listener
     */
    public AutoCloseable onLocalChange(Runnable listener) {
        Objects.requireNonNull(listener, "listener");
        localChangeListeners.add(listener);
        return () -> localChangeListeners.remove(listener);
    }

    private void localChanged() {
        for (Runnable listener : localChangeListeners) {
            try {
                listener.run();
            } catch (RuntimeException e) {
                System.getLogger(Refs.class.getName()).log(System.Logger.Level.WARNING,
                        "refs: a local change listener threw", e);
            }
        }
    }

    /** Advances whenever the remembered completeness is dropped, so a quiet ref looks at its heads again. */
    private final AtomicLong heldEpoch = new AtomicLong();
    private final AtomicLong pushedEpoch = new AtomicLong();
    /** Ref ticks skipped because nothing they read had changed and no time-based work was due (idle-loop O4). */
    private final AtomicLong quietTicks = new AtomicLong();

    private final java.util.concurrent.atomic.AtomicLong ownRenewals = new java.util.concurrent.atomic.AtomicLong();

    /**
     * How many times this engine renewed one of its own head entries at half-life (EL-C-04: on the local base).
     *
     * @return the count
     */
    public long ownRenewals() {
        return ownRenewals.get();
    }

    /** Ref ticks skipped because nothing they read had changed and no time-based work was due (idle-loop O4). */
    public long quietTicks() {
        return quietTicks.get();
    }

    /** The space's change counter, or -1 when the space keeps none (then every tick is a full one). */
    private long changeSignals() {
        return space.changeSignals();
    }

    /** The settings. */
    public Config config() {
        return config;
    }

    /** The ref space. */
    public Space space() {
        return space;
    }

    // ------------------------------------------------------------ refs

    /** A map ref over untyped CBOR keys and values. */
    public Ref<PMap<Object, Object>> mapRef(String name) {
        return ref(name, RefKind.map());
    }

    /** A map ref with typed codecs. */
    public <K, V> Ref<PMap<K, V>> mapRef(String name, Codec<K> keys, Codec<V> values) {
        return ref(name, RefKind.map(PRef.KIND_MAP, keys, values));
    }

    /** A set ref. */
    public <E> Ref<PSet<E>> setRef(String name, Codec<E> codec) {
        return ref(name, RefKind.set(codec));
    }

    /** A vector ref. */
    public <E> Ref<PVector<E>> vectorRef(String name, Codec<E> codec) {
        return ref(name, RefKind.vector(codec));
    }

    /** A blob ref. */
    public Ref<PBlob> blobRef(String name) {
        return ref(name, RefKind.blob(root -> claimOf(name, root)));
    }

    /** The identity a head of a blob ref claims for a root (PDT 2 phase 4, P2-B-01), from the heads this engine read or wrote. */
    private Optional<BlobIdentity> claimOf(String name, String root) {
        State<?> state = states.get(name);
        if (state == null) {
            return Optional.empty();
        }
        synchronized (state.known) {
            return Optional.ofNullable(state.identities.get(root));
        }
    }

    /** A tree ref: the map from relative path to file entry of PD-B-05. */
    public Ref<PMap<String, FileEntry>> treeRef(String name) {
        return ref(name, RefKind.tree());
    }

    /**
     * A DataScript database ref (PDT 2 phase 2, P2-D-03): heads of kind {@code db} at version 2,
     * linear unless the facade configures the name's mode, merged by datoms through {@code merge}
     * when two heads meet (P2-D-06).
     *
     * @param name  the ref name
     * @param merge the datom merge, or null for the later head whole
     * @return the handle
     */
    public Ref<PDb> dbRef(String name, DbMerge merge) {
        return ref(name, RefKind.db(merge));
    }

    @SuppressWarnings("unchecked")
    private <T> Ref<T> ref(String name, RefKind<T> kind) {
        Objects.requireNonNull(name, "name");
        if (name.isEmpty() || name.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > PRef.MAX_NAME_BYTES) {
            throw new IllegalArgumentException("a ref name is 1 to " + PRef.MAX_NAME_BYTES + " bytes");
        }
        State<?> existing = states.get(name);
        if (existing != null) {
            if (!existing.kind.name().equals(kind.name())) {
                throw new IllegalArgumentException("ref " + name + " is a " + existing.kind.name() + ", not a " + kind.name());
            }
            return new Ref<>(this, (State<T>) existing);
        }
        String mergeKind = mergeKinds.get(name);
        if (mergeKind != null && !mergeKind.equals(kind.name())) {
            throw new IllegalArgumentException("ref " + name + " is a " + kind.name() + ", but its merge function was registered for a " + mergeKind);
        }
        String mode = config.modes().get(name);
        // PDT 2 phase 2, P2-D-03 (decision 4): a db ref has one writer at a time unless configured otherwise
        State<T> state = new State<>(name, kind, mode == null && PRef.KIND_DB.equals(kind.name()) ? PRef.MODE_LINEAR : mode);
        State<?> raced = states.putIfAbsent(name, state);
        if (raced != null) {
            return new Ref<>(this, (State<T>) raced);
        }
        if (receiver != null && (config.followsFully(name) || !kind.lazy())) {
            state.pushFollow = receiver.follow(PushReceiver.stream(space.name(), name));
        }
        subscribe(state);
        localChanged(); // a new ref introduces a subscription deadline even when the engine was parked
        return new Ref<>(this, state);
    }

    private <T> void subscribe(State<T> state) {
        state.subscription = space.notify(state.template, event -> onEvent(state, event), Lease.of(SUBSCRIPTION_LEASE));
        state.subscriptionRenewedMillis = clock.millis();
    }

    /**
     * Registers the merge function every reader of a name applies when two heads
     * meet (PD-R-05), in place of the rule of §3.6.1.
     *
     * @param name the ref name
     * @param fn   the function, or null to remove
     * @param <T>  the value type
     * @return this
     */
    public <T> Refs mergeFor(String name, MergeFunction<T> fn) {
        return mergeFor(name, null, fn);
    }

    /**
     * As {@link #mergeFor(String, MergeFunction)} with the kind the function
     * expects ({@code PRef.KIND_*}): a ref of the name with another kind refuses
     * the registration, and a later handle of another kind is refused too, so a
     * function meant for one group's vector never runs over another's map.
     *
     * @param name the ref name
     * @param kind the kind name, or null for any
     * @param fn   the function, or null to remove
     * @param <T>  the value type
     * @return this
     */
    public <T> Refs mergeFor(String name, String kind, MergeFunction<T> fn) {
        Objects.requireNonNull(name, "name");
        if (fn == null) {
            mergeFunctions.remove(name);
            mergeKinds.remove(name);
            return this;
        }
        if (kind != null) {
            if (!PRef.KINDS.contains(kind)) {
                throw new IllegalArgumentException("unknown kind " + kind);
            }
            State<?> existing = states.get(name);
            if (existing != null && !existing.kind.name().equals(kind)) {
                throw new IllegalArgumentException("ref " + name + " is a " + existing.kind.name() + ", not a " + kind);
            }
            mergeKinds.put(name, kind);
        } else {
            mergeKinds.remove(name);
        }
        mergeFunctions.put(name, fn);
        return this;
    }

    /**
     * The progress of the fetch that brought a version of a name, kept for the
     * last {@value #MAX_HAVES} fetched roots; empty for a version that arrived
     * inline or was never fetched here.
     *
     * @param name the ref name
     * @param root the version's root
     * @return the progress
     */
    public Optional<TreeFetch.Progress> fetched(String name, String root) {
        State<?> state = states.get(name);
        if (state == null) {
            return Optional.empty();
        }
        synchronized (state.fetched) {
            return Optional.ofNullable(state.fetched.get(root));
        }
    }

    /**
     * The version record this engine knows for a root of a name: the head as it
     * was last seen, whether or not it is live now.
     *
     * @param name the ref name
     * @param root the version's root
     * @return the version, or empty when this engine never saw its head
     */
    public Optional<Heads.Head> version(String name, String root) {
        State<?> state = states.get(name);
        if (state == null) {
            return Optional.empty();
        }
        synchronized (state.known) {
            return Optional.ofNullable(state.known.get(root));
        }
    }

    /** How many versions of a name this engine has seen heads for. */
    public int versionsKnown(String name) {
        State<?> state = states.get(name);
        if (state == null) {
            return 0;
        }
        synchronized (state.known) {
            return state.known.size();
        }
    }

    /** The ref names this engine has handles for. */
    public Set<String> names() {
        return Set.copyOf(states.keySet());
    }

    /**
     * Shares a ref's current version into a second group (PDT 2 phase 1, P2-X-02; PD-R-10): the
     * target engine writes a head of the same name with the same root over its own heads, so the
     * members of both groups read the version and the bridge serves its nodes to both. The bridge
     * pattern keeps one node store under both groups and the nodes do not move; over two plain
     * stores the nodes are copied once into the target's store. The target's head carries no
     * inline delta, so its writer holds the root in the second group's swarm: a version this
     * store holds in part, as under the lazy follow, is fetched whole first, within the load
     * timeout, from the heads' issuers and the root's holders.
     *
     * @param ref    the handle in this engine
     * @param target the engine of the second group
     * @param <T>    the value type
     * @return the handle of the same ref in the target engine
     * @throws IllegalStateException when the stores differ and either is sealed
     * @throws NodeUnavailableException when the stores differ and the rest of a version held in
     *                                  part did not arrive within the load timeout
     */
    public <T> Ref<T> share(Ref<T> ref, Refs target) {
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(target, "target");
        @SuppressWarnings("unchecked")
        State<T> state = (State<T>) states.get(ref.name());
        if (state == null) {
            throw new IllegalArgumentException("no handle for " + ref.name() + " in this engine");
        }
        Result<T> read = deref(state);
        String root = state.kind.root(read.value());
        if (target.store != store) {
            if (store instanceof ai.badmonkey.agentspaces.pdt.seal.SealedNodeStore
                    || target.store instanceof ai.badmonkey.agentspaces.pdt.seal.SealedNodeStore) {
                throw new IllegalStateException("sharing between two stores re-seals the nodes, which a share does not do;"
                        + " keep one store under both groups");
            }
            fetchWhole(root, read.heads());
            for (String cid : store.reachable(root)) {
                if (!target.store.has(cid)) {
                    target.store.putVerified(cid, store.stored(cid).orElseThrow());
                }
            }
        }
        Ref<T> shared = target.ref(ref.name(), state.kind);
        shared.swap(current -> shared.at(root));
        return shared;
    }

    /**
     * Fetches the nodes of a version this store holds in part, so a share over two stores copies the whole tree
     * (pre-publish 0.6.0, ROBUSTNESS.md §10.11 item 3); the heads' issuers and the root's holders serve it.
     */
    private void fetchWhole(String root, Heads heads) {
        if (held(root)) {
            return;
        }
        List<PeerId> sources = issuersOf(heads.heads());
        for (Holding holding : swarm.content().spaces().holdings(root)) {
            if (!sources.contains(holding.holder())) {
                sources.add(holding.holder());
            }
        }
        TreeFetch fetch = swarm.fetchTree(root, List.of(), new FetchOptions(config.loadTimeout(), Set.copyOf(sources), Set.of()));
        try {
            fetch.await(config.loadTimeout());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (!held(root)) {
            fetch.cancel();
            throw new NodeUnavailableException(root, sources.stream().map(PeerId::toString).toList(),
                    "a share into a second store copies the whole version, and this store holds it in part");
        }
    }

    // ------------------------------------------------------------ reading

    /**
     * The heads of a name as this reader sees them now. While every live version is still loading, they are the last
     * heads a read found loaded (or the latest version this reader holds).
     *
     * @param name the ref name
     * @return the heads; empty when the name has no handle or no version, or this reader holds none
     */
    public Heads heads(String name) {
        State<?> state = states.get(name);
        return state == null ? new Heads(name, List.of()) : heads(state, false);
    }

    <T> Heads heads(State<T> state, boolean wait) {
        List<Heads.Head> live = liveEntries(state);
        List<Heads.Head> loadable = new ArrayList<>();
        List<Heads.Head> waiting = new ArrayList<>();
        // every fetch starts before any wait, so several unloadable heads cost one load timeout together
        for (Heads.Head head : live) {
            if (loadable(state, head)) {
                loadable.add(head);
            } else {
                waiting.add(head);
            }
        }
        Set<Heads.Head> superseded = wait && !waiting.isEmpty() ? supersededBy(loadable, live) : Set.of();
        if (wait && !waiting.isEmpty()) {
            List<Heads.Head> awaited = new ArrayList<>(waiting);
            awaited.removeAll(superseded);
            awaitFetches(state, awaited);
        }
        for (Heads.Head head : waiting) {
            if (loadable(state, head)) {
                loadable.add(head);
                continue;
            }
            if (superseded.contains(head)) {
                continue; // an older version the read folds away: its fetch runs on, and it is no late head
            }
            Pending pending = state.pending.get(head.root());
            if (wait && pending != null && !pending.fetch.isDoneOrFailed()) {
                pending.timedOut = true;
            }
            boolean settled = pending == null || pending.timedOut || pending.fetch.isDoneOrFailed();
            if (!settled) {
                continue;
            }
            if (!PRef.isCid(head.root())) {
                if (state.ignoredEntries.add(head.entryId())) {
                    headsIgnored.incrementAndGet(); // a fault: no fetch can ever load it
                }
            } else if (pending != null && !pending.fetch.isDoneOrFailed()) {
                late(state, head, Late.TIMEOUT); // the fetch outlives this read (swarm retries)
            } else if (pending == null && !config.followsFully(state.name) && state.kind.lazy()) {
                late(state, head, Late.LAZY_LOAD);
            } else {
                late(state, head, Late.FAILED_FETCH); // the tick fetches it again after its backoff
            }
        }
        if (!waiting.isEmpty()) {
            // a loaded version that a loaded head supersedes through live versions still loading is no head either: the
            // rule of headsAmong reads base links among the versions it is given, so with the middle of a chain late, the
            // version below it was read as a head and merged in, and a key a later version removed came back for that
            // read (SC-I4 of srad/spoiler-peers.md: a late joiner's stale ancestors as heads, R2's T-F3)
            Set<Heads.Head> folded = supersededBy(loadable, live);
            if (!folded.isEmpty()) {
                loadable.removeAll(folded);
            }
        }
        List<Heads.Head> heads = headsAmong(loadable);
        if (!heads.isEmpty()) {
            Heads found = new Heads(state.name, heads);
            state.loadedHeads = found;
            return found;
        }
        // While every live version is still loading, the heads are the last ones a read found loaded: a reader whose
        // fetch of the newer version runs slow (a cold fetch under load, once the writer cancelled the version it held)
        // answers that version, never the empty value, until a newer one loads (example 33, 2026-12-11; Python and
        // Ruby first). A reader that never loaded a version still reads the empty value.
        for (Heads.Head head : live) {
            if (!state.ignoredEntries.contains(head.entryId())) {
                return lastLoaded(state);
            }
        }
        return new Heads(state.name, heads);
    }

    /**
     * The heads a read answers while every live version is still loading: the last heads a read found loaded when this
     * reader still holds them all, else the held version with the largest seq this reader knows, as {@link #deref}
     * answers a linear ref whose head is taken; none when it holds no version.
     */
    private Heads lastLoaded(State<?> state) {
        Heads last = state.loadedHeads;
        if (last != null && !last.isEmpty() && allHeld(last)) {
            return last;
        }
        Heads.Head latest = latestHeldVersion(state);
        return new Heads(state.name, latest == null ? List.of() : List.of(latest));
    }

    /**
     * The live entries a loadable head supersedes, directly or through other live entries, by the base rule of
     * {@link #headsAmong}: older versions a read does not wait for (pre-publish 0.6.0, ROBUSTNESS.md §10.11 item 4).
     * A bridge that read right after a burst of swaps waited the whole load timeout for the writer's superseded
     * versions, which the writer cancels two gossip rounds later in any case.
     */
    private static Set<Heads.Head> supersededBy(List<Heads.Head> loadable, List<Heads.Head> live) {
        Set<Heads.Head> superseded = new HashSet<>();
        Deque<Heads.Head> frontier = new ArrayDeque<>(loadable);
        while (!frontier.isEmpty()) {
            Heads.Head newer = frontier.poll();
            long by = newer.seq() >= PRef.MAX_SEQ ? Long.MAX_VALUE : newer.seq();
            for (Heads.Head older : live) {
                if (older.seq() < by && newer.base().contains(older.root()) && superseded.add(older)) {
                    frontier.add(older);
                }
            }
        }
        return superseded;
    }

    /**
     * The entries no other entry supersedes, equal roots folded. A base link
     * supersedes only the versions below it: seq grows along every base link,
     * so the entry that lists a root in its base supersedes the entries of that
     * root with a smaller seq (and an entry at {@code PRef.MAX_SEQ} whatever it
     * lists). A version that recreates an ancestor's content, and with it the
     * ancestor's root, therefore stays a head over the entries it was computed
     * from, where a fold by root alone left the ref with no head at all. Equal
     * roots fold to the entry with the largest seq, the earlier issued first
     * among equals.
     */
    private static List<Heads.Head> headsAmong(List<Heads.Head> entries) {
        Map<String, Long> supersededBelow = new HashMap<>();
        for (Heads.Head head : entries) {
            long by = head.seq() >= PRef.MAX_SEQ ? Long.MAX_VALUE : head.seq();
            for (String base : head.base()) {
                supersededBelow.merge(base, by, Math::max);
            }
        }
        Map<String, Heads.Head> byRoot = new LinkedHashMap<>();
        List<Heads.Head> ordered = new ArrayList<>(entries);
        ordered.sort(Heads.MERGE_ORDER);
        for (Heads.Head head : ordered) {
            Long by = supersededBelow.get(head.root());
            if (by != null && by > head.seq()) {
                continue;
            }
            byRoot.merge(head.root(), head, (kept, next) -> next.seq() > kept.seq() ? next : kept);
        }
        return new ArrayList<>(byRoot.values());
    }

    <T> Result<T> deref(State<T> state) {
        Heads heads = heads(state, true);
        if (heads.isEmpty() && state.linear()) {
            // a take hides the head from readAllEntries; the taken version is still the ref's value (PD-R-04)
            Heads last = state.lastHeads;
            if (last != null && !last.isEmpty() && allHeld(last)) {
                heads = last;
            } else {
                Heads.Head latest = latestHeldVersion(state);
                if (latest != null) {
                    heads = new Heads(state.name, List.of(latest));
                } else {
                    // PDT 2 phase 2, P2-D-05: a restarted writer whose head lapsed reads the version it retained,
                    // the one its next swap continues from
                    String retained = revivable(state);
                    if (retained != null) {
                        return new Result<>(state.kind.load(store, loader, retained), heads);
                    }
                }
            }
        }
        if (heads.isEmpty()) {
            return new Result<>(state.kind.empty(store, loader), heads);
        }
        if (!heads.equals(state.lastHeads)) {
            // the quiet check reads lastHeads: a deref on the caller's thread that read other heads wakes the loop;
            // the same heads again change nothing and keep the recorded value, so a reader in a loop costs no tick
            state.lastHeads = heads;
            localChanged();
        }
        return new Result<>(materialize(state, heads, store), heads);
    }

    /** The held version with the largest seq this engine knows, for a linear ref whose head is taken. */
    private Heads.Head latestHeldVersion(State<?> state) {
        List<Heads.Head> known;
        synchronized (state.known) {
            known = new ArrayList<>(state.known.values());
        }
        Heads.Head best = null;
        for (Heads.Head version : known) {
            if (best != null && (version.seq() < best.seq()
                    || (version.seq() == best.seq() && Heads.MERGE_ORDER.compare(version, best) <= 0))) {
                continue;
            }
            if (held(version.root())) {
                best = version;
            }
        }
        return best;
    }

    private boolean allHeld(Heads heads) {
        for (Heads.Head head : heads.heads()) {
            if (!held(head.root())) {
                return false;
            }
        }
        return true;
    }

    /** The value of the heads over a store: the single head loaded, or the merge of §3.6.1. */
    @SuppressWarnings("unchecked")
    private <T> T materialize(State<T> state, Heads heads, NodeStore over) {
        List<Heads.Head> list = heads.heads();
        if (list.size() == 1) {
            return state.kind.load(over, loader, list.get(0).root());
        }
        MergeFunction<T> fn = (MergeFunction<T>) mergeFunctions.get(state.name);
        String declaredKind = mergeKinds.get(state.name);
        if (fn != null && declaredKind != null && !declaredKind.equals(state.kind.name())) {
            fn = null;
        }
        Heads.Head latest = heads.latest();
        if (fn == null && !mergesByKey(state)) {
            // the whole-head rule needs no base, so no base fetch and no wait precede it
            for (Heads.Head other : list) {
                if (other != latest) {
                    conflict(state, new PConflict(state.name, null, latest.root(), other.root(), PConflict.WHOLE_HEAD));
                }
            }
            return state.kind.load(over, loader, latest.root());
        }
        String baseRoot = commonBase(state, list);
        if (baseRoot == null && fn == null) {
            for (Heads.Head other : list) {
                if (other != latest) {
                    conflict(state, new PConflict(state.name, null, latest.root(), other.root(), PConflict.NO_COMMON_BASE));
                }
            }
            return state.kind.load(over, loader, latest.root());
        }
        T base = baseRoot == null ? null : EMPTY_BASE.equals(baseRoot) ? state.kind.empty(over, loader) : state.kind.load(over, loader, baseRoot);
        T acc = state.kind.load(over, loader, list.get(0).root());
        for (int i = 1; i < list.size(); i++) {
            Heads.Head later = list.get(i);
            Heads.Head earlier = list.get(i - 1);
            T laterValue = state.kind.load(over, loader, later.root());
            if (fn != null) {
                try {
                    acc = Objects.requireNonNull(fn.merge(base, acc, laterValue), "the merge function returned null");
                    continue;
                } catch (RuntimeException failed) {
                    // the function's failure is its own: the rule of §3.6.1 decides, and the event says so
                    mergeFunctionFailures.incrementAndGet();
                    conflict(state, new PConflict(state.name, null, later.root(), earlier.root(), PConflict.MERGE_FUNCTION_FAILED));
                    if (!mergesByKey(state) || baseRoot == null) {
                        acc = laterValue;
                        continue;
                    }
                }
            }
            Merge.Resolver<Object, Object> resolver = (key, b, mine, theirs) -> {
                conflict(state, new PConflict(state.name, String.valueOf(key), later.root(), earlier.root(), PConflict.LATER_HLC));
                return theirs;
            };
            acc = state.kind.merge3(acc, base, laterValue, resolver);
        }
        return acc;
    }

    private static boolean mergesByKey(State<?> state) {
        return state.kind.mergesByKey();
    }

    /**
     * The lowest common base of the heads (PD-R-06): the first root in the
     * breadth-first base walk of the latest head, at most {@value #MAX_BASE_STEPS}
     * steps deep, that every other head's walk reaches and the store holds
     * complete. When the walks share no root and every walk ends at first
     * versions within the bound, the empty value ({@link #EMPTY_BASE}); null
     * when there is none.
     */
    private String commonBase(State<?> state, List<Heads.Head> heads) {
        boolean allFirst = true;
        for (Heads.Head head : heads) {
            allFirst &= head.base().isEmpty();
        }
        if (allFirst) {
            // every head is a first version (two writers started the ref at once): the empty value is their base
            return EMPTY_BASE;
        }
        List<Set<String>> walks = new ArrayList<>();
        boolean allEndAtFirst = true;
        // the merge may wait, so the chain nodes the store lacks come from the heads' issuers and the other writers (P2-V-02)
        ChainReader reader = new ChainReader(state, chainSources(state, heads));
        for (Heads.Head head : heads) {
            Walk walk = walk(state, head.root(), reader);
            walks.add(walk.roots());
            allEndAtFirst &= walk.endsAtFirstVersions();
        }
        Set<String> latest = walks.get(walks.size() - 1);
        for (String candidate : latest) {
            boolean common = true;
            for (int i = 0; i < walks.size() - 1 && common; i++) {
                common = walks.get(i).contains(candidate);
            }
            if (!common) {
                continue;
            }
            // the base is chosen by the graph alone, so every reader picks the same one; a reader that does
            // not hold it fetches it from its issuer, and only when that fails does the later head win whole
            if (held(candidate)) {
                return candidate;
            }
            Heads.Head version;
            synchronized (state.known) {
                version = state.known.get(candidate);
            }
            List<PeerId> sources = issuersOf(heads);
            if (version == null) {
                // the heads list the base but this engine never saw its record (a late joiner, or a restart):
                // fetch it by root from the heads' issuers, who retain it (PD-R-06), and from its own
                // issuer when the chain names one (P2-V-02)
                version = syntheticVersion(state, candidate, heads);
                VgNode node;
                synchronized (state.known) {
                    node = state.chain.get(candidate);
                }
                if (node != null) {
                    PeerId writer = AgentId.parse(node.issuer()).peer();
                    if (!sources.contains(writer)) {
                        sources.add(writer);
                    }
                }
            }
            List<String> haves = new ArrayList<>();
            for (Heads.Head head : heads) {
                if (held(head.root()) && haves.size() < MAX_HAVES) {
                    haves.add(head.root());
                }
            }
            Pending pending = startFetch(state, version, haves, true, sources);
            if (pending != null) {
                awaitFetch(pending);
            }
            if (held(candidate)) {
                settle(state, candidate);
                return candidate;
            }
            return null;
        }
        // HLC round five, 2026-11-08 (decision E16): writers whose histories each start from the empty value
        // and share no version have the empty value as their base, so the merge keeps every key of both; a walk
        // that stops at the bound or at a version this reader never saw leaves the heads without a base
        return allEndAtFirst ? EMPTY_BASE : null;
    }

    /** A version record for a root the heads list as a base and this engine never saw a head of: the latest head's stamp and issuer. */
    private static Heads.Head syntheticVersion(State<?> state, String root, List<Heads.Head> heads) {
        Heads.Head latest = heads.get(heads.size() - 1);
        return new Heads.Head(root, List.of(), 0, 0, state.kind.name(), latest.mode(), latest.issuer(), latest.issued(),
                latest.entryId(), latest.expiresAtMillis());
    }

    private static List<PeerId> issuersOf(List<Heads.Head> heads) {
        List<PeerId> peers = new ArrayList<>();
        for (Heads.Head head : heads) {
            if (!peers.contains(head.issuer().peer())) {
                peers.add(head.issuer().peer());
            }
        }
        return peers;
    }

    /**
     * The peers a walk asks for the chain nodes its store lacks (P2-V-02): the heads' issuers, then the writer of
     * every version this engine knows. A head's writer fetches the chain nodes it linked on a later tick, and a
     * reader may meet the head before the entry of its base, so for that while the base's own writer alone holds the
     * base's chain node; a walk that asked the heads' issuers alone waited out the load timeout and merged with no
     * base (concurrent heads, srad/agentspaces-pdt2.md §10.20).
     */
    private static List<PeerId> chainSources(State<?> state, List<Heads.Head> heads) {
        Set<PeerId> peers = new LinkedHashSet<>(issuersOf(heads));
        synchronized (state.known) {
            for (Heads.Head version : state.known.values()) {
                peers.add(version.issuer().peer());
            }
        }
        return new ArrayList<>(peers);
    }

    /**
     * The roots reachable from a root over base links, breadth first, the root itself first, over
     * the chain nodes the store holds; the tick never waits on the network.
     */
    private Set<String> ancestors(State<?> state, String root) {
        return walk(state, root, new ChainReader(state, null)).roots();
    }

    /**
     * A base walk: the roots it reached, and whether it ends at first versions
     * within the bound, that is, every root it reached is a version this engine
     * knows and every version it reached at step {@value #MAX_BASE_STEPS} has no
     * base (HLC round five, 2026-11-08, decision E16).
     */
    private record Walk(Set<String> roots, boolean endsAtFirstVersions) {
    }

    /**
     * The breadth-first walk over base links from a root, at most
     * {@value #MAX_BASE_STEPS} steps deep: a root first reached at that step
     * joins the walk and its bases are not followed. A version reads its bases
     * from the live entries seen and, when no entry of it was seen, from its
     * chain node (P2-V-02); a version none of the two describes ends the walk
     * there.
     */
    private Walk walk(State<?> state, String root, ChainReader reader) {
        Set<String> seen = new LinkedHashSet<>();
        boolean endsAtFirst = true;
        Deque<String> frontier = new ArrayDeque<>();
        Deque<Integer> depths = new ArrayDeque<>();
        frontier.add(root);
        depths.add(0);
        while (!frontier.isEmpty()) {
            String cid = frontier.poll();
            int depth = depths.poll();
            if (!seen.add(cid)) {
                continue;
            }
            List<String> bases = bases(state, cid, reader);
            if (bases == null) {
                endsAtFirst = false;
                continue;
            }
            if (depth >= MAX_BASE_STEPS) {
                endsAtFirst &= bases.isEmpty();
                continue;
            }
            learnParents(state, cid, bases, reader);
            for (String base : bases) {
                if (!seen.contains(base)) {
                    frontier.add(base);
                    depths.add(depth + 1);
                }
            }
        }
        return new Walk(seen, endsAtFirst);
    }

    /** The bases of a version: from the entries seen, else from its chain node; null when neither describes it. */
    private List<String> bases(State<?> state, String root, ChainReader reader) {
        synchronized (state.known) {
            Heads.Head version = state.known.get(root);
            if (version != null) {
                return version.base();
            }
        }
        VgNode node = chainNode(state, root, reader);
        return node == null ? null : node.bases();
    }

    /** The chain node of a version: read before, or read now through the {@code vg} CID its head or a child names. */
    private VgNode chainNode(State<?> state, String root, ChainReader reader) {
        String cid;
        synchronized (state.known) {
            VgNode node = state.chain.get(root);
            if (node != null) {
                return node;
            }
            cid = state.ancestry.get(root);
        }
        if (cid == null) {
            return null;
        }
        reader.prefetch(List.of(cid));
        Optional<byte[]> bytes = store.get(cid);
        if (bytes.isEmpty()) {
            // a late node stays the version's chain node, so the next walk asks again and the next version this
            // writer writes still links it (concurrent heads, srad/agentspaces-pdt2.md §10.20)
            return null;
        }
        Optional<VgNode> node = Ancestry.read(cid, root, bytes.get());
        synchronized (state.known) {
            if (node.isEmpty()) {
                // a head without a usable ancestry: its version reads from the memory of the versions seen
                state.ancestry.remove(root, cid);
                return null;
            }
            state.chain.put(root, node.get());
        }
        reader.read(node.get());
        return node.get();
    }

    /**
     * Learns which chain node describes each base of a version that neither the entries seen nor
     * an earlier link describe: the version's chain node links one per base, so the links are
     * read, at most {@link PRef#MAX_BASE}, and each is kept under the base it describes.
     */
    private void learnParents(State<?> state, String root, List<String> bases, ChainReader reader) {
        boolean unknown = false;
        synchronized (state.known) {
            for (String base : bases) {
                unknown |= !state.known.containsKey(base) && !state.ancestry.containsKey(base) && !state.chain.containsKey(base);
            }
        }
        if (!unknown) {
            return;
        }
        VgNode child = chainNode(state, root, reader);
        if (child == null) {
            return;
        }
        List<String> links = new ArrayList<>();
        for (ai.badmonkey.agentspaces.pdt.Link link : child.previous()) {
            links.add(link.cid());
        }
        reader.prefetch(links);
        for (String cid : links) {
            Optional<VgNode> parent = store.get(cid).flatMap(bytes -> Ancestry.read(cid, null, bytes));
            if (parent.isPresent() && bases.contains(parent.get().root())) {
                synchronized (state.known) {
                    state.ancestry.putIfAbsent(parent.get().root(), cid);
                    state.chain.putIfAbsent(parent.get().root(), parent.get());
                }
                reader.read(parent.get());
            }
        }
    }

    /**
     * Where a walk's chain nodes come from: the store alone (no sources, for the tick), or the
     * store and then one bare batch per call to the peers named, bounded by the load timeout, until
     * the first batch that fails ends the fetching for the walk, so a walk with no reachable holder
     * costs one timeout at most (P2-V-02). A node the walk could not get, since a batch did not
     * bring it or the walk met it after the batch that failed, waits out a backoff of its own by
     * the rule of a failed head fetch, and a walk during the backoff leaves the link out at once
     * and counts it (PDT 2 phase 7 gate; swarm retries, ROBUSTNESS.md §10.2).
     */
    private final class ChainReader {
        private final State<?> state;
        /** The peers a batch prefers; null for a reader of the store alone. */
        private final List<PeerId> sources;
        /** The chain nodes this walk left out, each counted once. */
        private final Set<String> missed = new HashSet<>();
        private boolean failed;

        ChainReader(State<?> state, List<PeerId> sources) {
            this.state = state;
            this.sources = sources == null ? null : new ArrayList<>(sources);
        }

        /** A chain node read names its writer, who holds the chain nodes it linked: a source for the rest of the walk. */
        void read(VgNode node) {
            if (sources == null) {
                return;
            }
            PeerId writer = AgentId.parse(node.issuer()).peer();
            if (!sources.contains(writer)) {
                sources.add(writer);
            }
        }

        void prefetch(List<String> cids) {
            if (sources == null) {
                return;
            }
            List<String> missing = new ArrayList<>();
            for (String cid : cids) {
                if (store.has(cid)) {
                    continue;
                }
                if (failed) {
                    miss(cid, true);
                } else if (backingOff(state.chainMisses, cid)) {
                    miss(cid, false);
                } else if (missing.size() < ai.badmonkey.agentspaces.content.Messages.MAX_WANT_CIDS) {
                    missing.add(cid);
                }
            }
            if (missing.isEmpty()) {
                return;
            }
            FetchOptions options = new FetchOptions(config.loadTimeout(), Set.copyOf(sources), Set.of());
            try {
                TreeFetch batch = swarm.content().fetchNodes(missing, options);
                failed = !batch.await(config.loadTimeout()) || !batch.complete();
            } catch (IllegalArgumentException | IllegalStateException refused) {
                failed = true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                failed = true;
            }
            for (String cid : missing) {
                if (store.has(cid)) {
                    synchronized (state.chainMisses) {
                        state.chainMisses.remove(cid);
                    }
                } else {
                    miss(cid, true);
                }
            }
        }

        /** Leaves a chain node out of this walk, counted once; a node that failed now starts or doubles its backoff. */
        private void miss(String cid, boolean failedNow) {
            if (missed.add(cid)) {
                chainNodesMissed.incrementAndGet();
                if (failedNow) {
                    backOff(state.chainMisses, cid);
                }
            }
        }
    }

    private void conflict(State<?> state, PConflict event) {
        conflicts.incrementAndGet();
        for (Consumer<PConflict> listener : state.conflictListeners) {
            try {
                listener.accept(event);
            } catch (RuntimeException ignored) {
                // a listener's failure is its own
            }
        }
    }

    <T> List<Heads.Head> history(State<T> state, int n) {
        if (n <= 0) {
            return List.of();
        }
        Heads heads = state.lastHeads;
        if (heads == null || heads.isEmpty()) {
            heads = heads(state, false);
        }
        Set<String> exclude = new HashSet<>(heads.roots());
        List<Heads.Head> out = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        Deque<String> frontier = new ArrayDeque<>();
        for (Heads.Head head : heads.heads()) {
            frontier.add(head.root());
        }
        // PDT 2 phase 2, P2-V-05: a version no entry described here reads from its chain node, which the
        // store holds after a restart and a lazy follower fetches from the heads' issuers and the other writers
        ChainReader reader = new ChainReader(state, chainSources(state, heads.heads()));
        boolean lazyFollower = !config.followsFully(state.name) && state.kind.lazy();
        while (!frontier.isEmpty() && out.size() < n) {
            String cid = frontier.poll();
            if (!seen.add(cid)) {
                continue;
            }
            Heads.Head version;
            synchronized (state.known) {
                version = state.known.get(cid);
            }
            if (version == null) {
                VgNode node = chainNode(state, cid, reader);
                if (node == null) {
                    continue;
                }
                version = chainVersion(state, node);
            }
            learnParents(state, cid, version.base(), reader);
            if (!exclude.contains(cid) && (held(cid) || lazyFollower)) {
                out.add(version);
            }
            frontier.addAll(version.base());
        }
        return out;
    }

    /**
     * The version a chain node describes (P2-V-05): its root, bases, writer, and stamp; the seq,
     * size, entry, and lease stay unknown (0 and null), since only a head entry carries them.
     */
    private static Heads.Head chainVersion(State<?> state, VgNode node) {
        return new Heads.Head(node.root(), node.bases(), 0, 0, state.kind.name(), state.mode(), AgentId.parse(node.issuer()),
                HlcTimestamp.parse(node.issued()), null, 0);
    }

    <T> T at(State<T> state, String root) {
        if (held(root) || state.kind.lazy()) {
            return state.kind.load(store, loader, root);
        }
        throw new NodeUnavailableException(root, List.of(), "version " + root + " of " + state.name + " is not held");
    }

    // ------------------------------------------------------------ entries

    /** The live entries of the name as heads, refreshing the known versions and the live roots. */
    private <T> List<Heads.Head> liveEntries(State<T> state) {
        List<Space.Entry<PRef>> entries = space.readAllEntries(state.template, MAX_ENTRIES);
        if (entries.size() >= MAX_ENTRIES) {
            // the space answers an arbitrary subset past the cap, so the heads are not trustworthy; counted, never silent
            entriesTruncated.incrementAndGet();
        }
        List<Heads.Head> live = new ArrayList<>(entries.size());
        Set<String> roots = new HashSet<>();
        Set<EntryId> ids = new HashSet<>();
        for (Space.Entry<PRef> entry : entries) {
            ids.add(entry.entryId());
            Heads.Head head = toHead(state, entry.value(), entry.issuer(), entry.issued(), entry.entryId(),
                    entry.lease() == null ? 0 : entry.lease().expiresAtMillis());
            if (head == null) {
                continue;
            }
            // A reader that opens the ref after a head arrived never saw its WRITTEN event, so the head's inline
            // delta is taken here (harness-file-history, 2026-12-28): the version loads without a fetch, as it does for
            // a reader that was watching. Each node is verified against its CID; a node that is not is dropped.
            PRef record = entry.value();
            if (!held(head.root()) && record.nodes() != null && !record.nodes().isEmpty()
                    && !state.ownEntries.contains(entry.entryId())) {
                InlineDelta.Accepted accepted = InlineDelta.accept(store, record.root(), record.nodes());
                if (accepted.stored() > 0) {
                    deltasInline.incrementAndGet();
                    bytesReceived.addAndGet(accepted.bytes());
                }
                if (accepted.dropped() > 0) {
                    nodesDropped.addAndGet(accepted.dropped());
                }
            }
            live.add(head);
            roots.add(head.root());
        }
        // HLC round six, 2026-11-08 (rulings R1 and R3): an entry of the name whose payload is no PRef
        // gives no head, and counts once while it stays live, as an entry that breaks a bound counts
        for (EntryId undecodable : space.undecodableEntries(state.template, MAX_ENTRIES)) {
            ids.add(undecodable);
            if (state.ignoredEntries.add(undecodable)) {
                headsIgnored.incrementAndGet();
            }
        }
        state.liveRoots = roots;
        state.liveIds = ids;
        return live;
    }

    /** A head from an entry, recorded among the known versions; null when the entry is not a head of this ref. */
    private <T> Heads.Head toHead(State<T> state, PRef record, AgentId issuer, HlcTimestamp issued,
                                  EntryId entryId, long expiresAtMillis) {
        return toHead(state, record, issuer, issued, entryId, expiresAtMillis, false);
    }

    /**
     * As {@link #toHead}; with {@code onlyIfAbsent} the known versions gain the
     * record only when they lack it, and with no expiry, so a taken entry's claim
     * never makes its version a rewrite candidate.
     */
    private <T> Heads.Head toHead(State<T> state, PRef record, AgentId issuer, HlcTimestamp issued,
                                  EntryId entryId, long expiresAtMillis, boolean onlyIfAbsent) {
        if (record == null || issuer == null || issued == null) {
            return null;
        }
        if (record.violation().isPresent() || !record.name().equals(state.name) || !record.kind().equals(state.kind.name())) {
            if (state.ignoredEntries.add(entryId)) {
                headsIgnored.incrementAndGet();
            }
            return null;
        }
        if (state.observedMode == null && state.configuredMode == null) {
            state.observedMode = record.mode();
        }
        // a rewrite carries the original head's stamp and issuer (PD-R-08), so the merge order stays put; HLC round
        // five, 2026-11-08 (decision E10): a pdt.issuer that is present but null leaves the entry's own stamp and
        // issuer together, as one that is no agent id does; HLC round six, 2026-11-08 (ruling R1): any value that is
        // no text under pdt.issued or pdt.issuer reads as no text and falls back the same way, and (ruling R2) so
        // does a pdt.issued beyond the far-future margin
        boolean issuerPresentButNull = record.attrs() != null && record.attrs().containsKey(PRef.ISSUER_ATTR)
                && record.issuerAttr() == null;
        if (record.issuedAttr() != null && !issuerPresentButNull) {
            try {
                HlcTimestamp original = HlcTimestamp.parse(record.issuedAttr());
                if (issuedAttrAcceptable(original, clock.millis())) {
                    AgentId originalIssuer = record.issuerAttr() == null ? issuer : AgentId.parse(record.issuerAttr());
                    issued = original;
                    issuer = originalIssuer;
                }
            } catch (IllegalArgumentException malformed) {
                // the reserved attrs are advisory: a malformed pair leaves the entry's own stamp
            }
        }
        Heads.Head head = new Heads.Head(record.root(), record.base(), record.seq(), record.size(), record.kind(),
                record.mode(), issuer, issued, entryId, expiresAtMillis);
        Optional<String> vg = Ancestry.cid(record);
        Optional<BlobIdentity> claim = PRef.KIND_BLOB.equals(record.kind()) ? BlobIdentity.read(record.attrs()) : Optional.empty();
        synchronized (state.known) {
            // P2-V-01: the head names its chain node; a walk reads it once the version's entry is gone
            vg.ifPresent(cid -> state.ancestry.putIfAbsent(head.root(), cid));
            // P2-B-01: a blob head names its identity and outboard, which a verified window reads
            claim.ifPresent(c -> state.identities.putIfAbsent(head.root(), c));
            Heads.Head known = state.known.get(head.root());
            if (onlyIfAbsent) {
                if (known == null) {
                    state.known.put(head.root(), head.seenAs(entryId, Long.MAX_VALUE));
                }
            } else if (known == null) {
                state.known.put(head.root(), head);
            } else {
                // a record with a larger seq for a known root is a later version that recreated the root (a
                // revert); the version keeps the union of the bases every record of it named, so the base walks
                // of PD-R-06 and the cancellation rule still reach the versions the earlier record was computed from
                boolean newer = head.seq() > known.seq();
                List<String> bases = new ArrayList<>(newer ? head.base() : known.base());
                for (String base : newer ? known.base() : head.base()) {
                    if (!bases.contains(base)) {
                        bases.add(base);
                    }
                }
                boolean sameEntry = known.entryId().equals(entryId) && known.expiresAtMillis() == expiresAtMillis;
                // HLC round six, 2026-11-08 (ruling R2): the reader judges pdt.issued against its wall at each
                // read, so the same entry orders by its attrs once the wall comes within the bound; the version
                // follows, so a rewrite of the lapsed head carries the order the head has
                boolean reordered = known.entryId().equals(entryId)
                        && (!known.issued().equals(head.issued()) || !known.issuer().equals(head.issuer()));
                if (newer || reordered || !sameEntry || bases.size() != known.base().size()) {
                    Heads.Head kept = newer || reordered ? head : known.seenAs(entryId, expiresAtMillis);
                    state.known.put(head.root(), bases.equals(kept.base()) ? kept : kept.withBase(bases));
                }
            }
        }
        return head;
    }

    /**
     * Whether a {@code pdt.issued} attr may order a head on a reader whose wall reads {@code wallMillis}.
     * HLC canonical stamps, 2026-11-08: a counter above the limit orders nothing, like any stamp a
     * merge point refuses; parse already refuses text that is not canonical. HLC round six,
     * 2026-11-08 (ruling R2): a physical time beyond {@code wall + MAX_DRIFT} plus the skew margin
     * orders nothing either, so a head can no longer win every conflict by stamping ahead.
     *
     * @param issued     the parsed attr
     * @param wallMillis the reader's wall time
     * @return whether the attr orders the head; otherwise the entry's own stamp and issuer do
     */
    static boolean issuedAttrAcceptable(HlcTimestamp issued, long wallMillis) {
        return HybridLogicalClock.isAcceptable(issued)
                && issued.physical() <= wallMillis + HybridLogicalClock.MAX_DRIFT_MILLIS + ISSUED_SKEW_MARGIN_MILLIS;
    }

    /**
     * Whether a head's value can be read now: held complete, or readable lazily
     * through the loader; otherwise its fetch is started (or found) and the
     * caller may wait for it with {@link #awaitFetches}. Never throws for a root
     * that is not a CID: the head is simply not loadable.
     */
    private <T> boolean loadable(State<T> state, Heads.Head head) {
        String root = head.root();
        if (held(root)) {
            settle(state, root);
            return true;
        }
        if (!PRef.isCid(root)) {
            return false;
        }
        Pending pending = state.pending.get(root);
        if (pending == null && (config.followsFully(state.name) || !state.kind.lazy()) && !backingOff(state, root)) {
            state.recheck.remove(root);
            pending = startFetch(state, head);
        }
        if (pending != null) {
            if (held(root)) {
                settle(state, root);
                return true;
            }
            if (pending.fetch.isDoneOrFailed() && !pending.fetch.complete()) {
                state.pending.remove(root, pending);
                markUnloadable(state, root);
            }
            return false;
        }
        // lazy follow: the holders of the root and its issuer serve the bare batches of each get (PD-X-05),
        // and the root node answers whether the version can be read at all
        swarm.fetcher().follow(root).prefer(head.issuer().peer());
        try {
            loader.load(root);
            return true;
        } catch (NodeUnavailableException | IllegalArgumentException unavailable) {
            return false;
        }
    }

    /** Whether a root's fetch failed and its next fetch is not due yet. */
    private boolean backingOff(State<?> state, String root) {
        return backingOff(state.unloadable, root);
    }

    /** Whether a key's fetch failed and its next ask is not due yet. */
    private boolean backingOff(Map<String, Retry> retries, String key) {
        synchronized (retries) {
            Retry retry = retries.get(key);
            return retry != null && periods.monoMillis() < retry.dueMillis;
        }
    }

    /** Whether a root's fetch failed and its next fetch is due. */
    private boolean retryDue(State<?> state, String root, long now) {
        synchronized (state.unloadable) {
            Retry retry = state.unloadable.get(root);
            return retry != null && periods.monoMillis() >= retry.dueMillis;
        }
    }

    /**
     * Notes a failed fetch of a root (swarm retries, ROBUSTNESS.md §10.3 P2): the next is due after a backoff that
     * doubles with each failure, from {@link #RETRY_BASE_MILLIS} up to {@link #UNLOADABLE_BACKOFF} load timeouts, with a
     * random spread of up to half, so the members that missed one root do not all ask again together.
     */
    private void markUnloadable(State<?> state, String root) {
        backOff(state.unloadable, root);
    }

    /** Notes a failed fetch of a key, a head's root or a chain node, by the rule of {@link #markUnloadable}. */
    private void backOff(Map<String, Retry> retries, String key) {
        long cap = Math.max(RETRY_BASE_MILLIS, config.loadTimeout().toMillis() * UNLOADABLE_BACKOFF);
        synchronized (retries) {
            Retry retry = retries.computeIfAbsent(key, k -> new Retry());
            retry.failures++;
            long wait = Math.min(cap, RETRY_BASE_MILLIS << Math.min(retry.failures - 1, 20));
            retry.dueMillis = periods.monoMillis() + wait + java.util.concurrent.ThreadLocalRandom.current().nextLong(wait / 2 + 1);
        }
    }

    /** Counts a live head as late for a cause, once per entry and cause (swarm retries, ROBUSTNESS.md §10.3 P1). */
    private void late(State<?> state, Heads.Head head, Late cause) {
        if (state.lateNoted.add(new LateNote(head.entryId(), cause))) {
            headsLate.get(cause).incrementAndGet();
        }
    }

    /**
     * The sources a retry or a fallback prefers (swarm retries, ROBUSTNESS.md §10.3 P6): the holders of the head's root
     * other than its issuer, so a later fetch spreads over the members that hold the version now and the issuer, a
     * holder too, ranks behind them; the issuer alone while no other member holds the root.
     */
    private List<PeerId> otherHolders(Heads.Head head) {
        PeerId issuer = head.issuer().peer();
        List<PeerId> others = new ArrayList<>();
        for (Holding holding : swarm.content().spaces().holdings(head.root())) {
            if (!holding.holder().equals(issuer) && !others.contains(holding.holder())) {
                others.add(holding.holder());
            }
        }
        return others.isEmpty() ? List.of(issuer) : others;
    }

    /** Waits for the fetches of several heads together, against one load timeout; heads already timed out are not waited for. */
    private <T> void awaitFetches(State<T> state, List<Heads.Head> heads) {
        List<Pending> pendings = new ArrayList<>();
        for (Heads.Head head : heads) {
            Pending pending = state.pending.get(head.root());
            if (pending != null && !pending.timedOut) {
                pendings.add(pending);
            }
        }
        if (pendings.isEmpty()) {
            return;
        }
        awaitAll(pendings);
    }

    private void awaitFetch(Pending pending) {
        awaitAll(List.of(pending));
    }

    /**
     * Waits until every pending fetch has ended or its root is held, against one load timeout on the engine's time
     * source: each fetch's end signals the wait (EL-W-03; was a 5 ms poll).
     */
    private void awaitAll(List<Pending> pendings) {
        ai.badmonkey.agentspaces.common.time.TimeSource waits = ai.badmonkey.agentspaces.common.time.Waits.base(clock);
        ai.badmonkey.agentspaces.common.time.ChangeSignal ended = new ai.badmonkey.agentspaces.common.time.ChangeSignal(waits);
        long deadline = ai.badmonkey.agentspaces.common.time.Waits.deadline(waits, config.loadTimeout());
        for (Pending pending : pendings) {
            pending.fetch.whenDone(ended);
        }
        while (true) {
            long seen = ended.seen();
            boolean outstanding = false;
            for (Pending pending : pendings) {
                if (!held(pending.head.root()) && !pending.fetch.isDoneOrFailed()) {
                    outstanding = true;
                    break;
                }
            }
            if (!outstanding) {
                return;
            }
            try {
                if (!ended.await(seen, deadline)) {
                    return;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * Starts a head's fetch: a first one prefers the issuer, a retry after a failure the other holders (P6). A read
     * waits the load timeout for a first fetch alone; a retry runs in the background, so a head that stays late costs
     * each later read nothing, and the head joins the reads once its root lands (swarm retries, the gate's adversarial
     * review, ROBUSTNESS.md §10.6).
     */
    private <T> Pending startFetch(State<T> state, Heads.Head head) {
        boolean retry;
        synchronized (state.unloadable) {
            retry = state.unloadable.containsKey(head.root());
        }
        Pending pending = startFetch(state, head, haves(state, head), false,
                retry ? otherHolders(head) : List.of(head.issuer().peer()));
        if (retry && pending != null) {
            pending.timedOut = true;
        }
        return pending;
    }

    /**
     * Starts the fetch of a version unless one is under way; the session fails
     * after the load timeout without a reachable holder (PD-X-08), so the tick
     * reaps it and nothing waits forever.
     */
    private <T> Pending startFetch(State<T> state, Heads.Head head, List<String> haves, boolean base, List<PeerId> prefer) {
        Pending existing = state.pending.get(head.root());
        if (existing != null) {
            return existing;
        }
        FetchOptions options = new FetchOptions(config.loadTimeout(), Set.copyOf(prefer), Set.of());
        TreeFetch fetch;
        try {
            fetch = swarm.fetchTree(head.root(), haves, options);
        } catch (IllegalArgumentException malformed) {
            return null;
        }
        Pending pending = new Pending(fetch, head, clock.millis(), base);
        Pending raced = state.pending.putIfAbsent(head.root(), pending);
        if (raced != null) {
            fetch.cancel();
            return raced;
        }
        trace("fetch-start", state, head.root());
        fetch.whenDone(() -> {
            if (!closed && state.pending.get(head.root()) == pending) {
                trace("fetch-ended", state, head.root());
                localChanged();
            }
        });
        localChanged();
        return pending;
    }

    /**
     * Fetches the bases of a complete head that this peer knows but does not hold,
     * with the head as a have, so the version graph every reader walks for the
     * common base of PD-R-06 is held here too; a base that arrived out of order
     * or was only ever referenced is completed for the cost of the nodes the
     * head replaced.
     */
    private <T> void ensureBases(State<T> state, Heads.Head head) {
        for (String base : head.base()) {
            if (held(base) || state.pending.containsKey(base)) {
                continue;
            }
            if (!PRef.isCid(base)) {
                continue;
            }
            Heads.Head version;
            synchronized (state.known) {
                version = state.known.get(base);
            }
            if (version == null) {
                // never seen as a head here: the merge fetches it by root when it needs it as the common base
                continue;
            }
            List<String> haves = new ArrayList<>();
            haves.add(head.root());
            for (String have : haves(state, version)) {
                if (haves.size() >= MAX_HAVES) {
                    break;
                }
                if (!haves.contains(have)) {
                    haves.add(have);
                }
            }
            startFetch(state, version, haves, true, List.of(head.issuer().peer()));
        }
    }

    /** The roots this ref holds complete, the head's bases first, at most {@value #MAX_HAVES}. */
    private <T> List<String> haves(State<T> state, Heads.Head head) {
        LinkedHashSet<String> haves = new LinkedHashSet<>();
        for (String base : head.base()) {
            if (held(base)) {
                haves.add(base);
            }
        }
        for (Retention.Version version : retention.versions(state.name)) {
            if (haves.size() >= MAX_HAVES) {
                break;
            }
            if (!version.root().equals(head.root()) && held(version.root())) {
                haves.add(version.root());
            }
        }
        List<String> out = new ArrayList<>(haves);
        return out.size() > MAX_HAVES ? out.subList(0, MAX_HAVES) : out;
    }

    /** Closes a pending fetch whose root is complete: counts it, records the version, and tells the watchers. */
    private <T> boolean settle(State<T> state, String root) {
        Pending pending = state.pending.remove(root);
        if (pending == null) {
            return false;
        }
        trace("fetch-settled", state, root);
        TreeFetch.Progress progress = pending.fetch.progress();
        synchronized (state.fetched) {
            state.fetched.put(root, progress);
        }
        bytesReceived.addAndGet(progress.bytesReceived());
        state.fetchedRoots.add(root);
        retention.recordVersion(state.name, root, clock.millis());
        if (pending.base) {
            basesFetched.incrementAndGet();
            return true;
        }
        deltasFetched.incrementAndGet();
        ensureBases(state, pending.head);
        deliver(state, pending.head);
        return true;
    }

    private <T> void deliver(State<T> state, Heads.Head head) {
        if (state.watchers.isEmpty()) {
            return;
        }
        T value;
        try {
            value = state.kind.load(store, loader, head.root());
        } catch (RuntimeException unavailable) {
            return;
        }
        for (Consumer<T> watcher : state.watchers) {
            try {
                watcher.accept(value);
            } catch (RuntimeException ignored) {
                // a watcher's failure is its own
            }
        }
    }

    // ------------------------------------------------------------ events

    private <T> void onEvent(State<T> state, SpaceEvent<PRef> event) {
        if (closed) {
            return;
        }
        if (TRACE) trace("entry-" + event.kind(), state, event.entry() == null ? "-" : event.entry().root());
        if (event.kind() == SpaceEvent.Kind.TAKEN) {
            // a linear swap is under way somewhere: the version it took is known, and no first head is written meanwhile
            state.takenEntries.add(event.entryId());
            Space.Entry<PRef> taken = event.details();
            if (taken != null) {
                toHead(state, event.entry(), event.issuer(), taken.issued(), event.entryId(), 0, true);
            }
            return;
        }
        if (event.kind() == SpaceEvent.Kind.COMPLETED || event.kind() == SpaceEvent.Kind.EXPIRED) {
            state.takenEntries.remove(event.entryId());
            return;
        }
        if (event.kind() == SpaceEvent.Kind.REAPPEARED) {
            state.takenEntries.remove(event.entryId());
        }
        if (event.kind() != SpaceEvent.Kind.WRITTEN && event.kind() != SpaceEvent.Kind.REAPPEARED) {
            return;
        }
        Space.Entry<PRef> details = event.details();
        Heads.Head head;
        if (details != null) {
            head = toHead(state, event.entry(), event.issuer(), details.issued(), event.entryId(),
                    details.lease() == null ? 0 : details.lease().expiresAtMillis());
        } else {
            head = null;
            for (Space.Entry<PRef> entry : space.readAllEntries(state.template, MAX_ENTRIES)) {
                if (entry.entryId().equals(event.entryId())) {
                    head = toHead(state, entry.value(), entry.issuer(), entry.issued(), entry.entryId(),
                            entry.lease() == null ? 0 : entry.lease().expiresAtMillis());
                    break;
                }
            }
        }
        if (head == null) {
            return;
        }
        trace("head-visible", state, head.root());
        PRef record = event.entry();
        boolean own = state.ownEntries.contains(event.entryId()) || state.ownRoots.contains(record.root());
        if (!own && record.nodes() != null && !record.nodes().isEmpty()) {
            InlineDelta.Accepted accepted = InlineDelta.accept(store, record.root(), record.nodes());
            if (accepted.stored() > 0) {
                deltasInline.incrementAndGet();
                bytesReceived.addAndGet(accepted.bytes());
            }
            if (accepted.dropped() > 0) {
                nodesDropped.addAndGet(accepted.dropped());
            }
        }
        if (held(record.root())) {
            arrived(state, head, own);
            return;
        }
        if (config.followsFully(state.name) || !state.kind.lazy()) {
            int parts = receiver == null ? 0 : PushPublisher.announced(record);
            if (parts > 0) {
                // P2-P-02: the bundles that came first are stored now, and a push that completes the root needs no fetch
                receiver.expect(PushReceiver.stream(space.name(), state.name), record.root(), parts);
                if (held(record.root())) {
                    arrived(state, head, own);
                    return;
                }
            }
            state.recheck.put(record.root(), head);
            trace("recheck", state, record.root());
            // the space signalled before this event, and the loop may have run the engine in between, which saw the
            // change but not this head: the recheck is work in flight nothing else signals (EL-Q-REL-03, §10.49)
            localChanged();
            return;
        }
        swarm.fetcher().follow(record.root()).prefer(head.issuer().peer());
        deliver(state, head);
    }

    /** A head whose root is held: the version is recorded, its bases kept, and the watchers told. */
    private <T> void arrived(State<T> state, Heads.Head head, boolean own) {
        if (!own) {
            retention.recordVersion(state.name, head.root(), clock.millis());
            ensureBases(state, head);
        }
        if (!settle(state, head.root())) {
            deliver(state, head);
        }
    }

    // ------------------------------------------------------------ writing

    <T> T swap(State<T> state, UnaryOperator<T> f) {
        if (closed) {
            throw new IllegalStateException("the refs engine is closed");
        }
        try (NodeStore.Mutation ignored = store.mutation()) {
            return state.linear() ? swapLinear(state, f) : swapMulti(state, f);
        } finally {
            localChanged(); // its own entry and heads are recorded after the space's signal (EL-Q-REL-03)
        }
    }

    private <T> T swapMulti(State<T> state, UnaryOperator<T> f) {
        InlineDelta.Recording recording = InlineDelta.recording(store);
        Heads heads = heads(state, true);
        T current = heads.isEmpty() ? state.kind.empty(recording.store(), loader) : materialize(state, heads, recording.store());
        if (!heads.isEmpty()) {
            state.lastHeads = heads;
        }
        T next = Objects.requireNonNull(f.apply(current), "the swap function returned null");
        String newRoot = state.kind.root(next);
        if (heads.heads().size() == 1 && heads.heads().get(0).root().equals(newRoot)) {
            return next;
        }
        PRef head = head(state, newRoot, next, heads, recording, state.mode());
        Optional<PushPublisher.Plan> push = pushPlan(state, head, recording);
        write(state, push.map(PushPublisher.Plan::head).orElse(head), heads);
        push.ifPresent(plan -> pusher.send(plan));
        return next;
    }

    /** Whether this engine never saw a version, a take, or a live entry of the name: only then is a first linear head written. */
    private boolean neverVersioned(State<?> state) {
        if (!liveEntries(state).isEmpty() || !state.takenEntries.isEmpty()) {
            return false;
        }
        Heads last = state.lastHeads;
        if (last != null && !last.isEmpty()) {
            return false;
        }
        synchronized (state.known) {
            if (!state.known.isEmpty()) {
                return false;
            }
        }
        return retention.versions(state.name).isEmpty();
    }

    private <T> T swapLinear(State<T> state, UnaryOperator<T> f) {
        for (int attempt = 0; attempt <= config.takeRetries(); attempt++) {
            liveEntries(state);
            Optional<TakenEntry<PRef>> taken = space.take(state.template, Lease.of(config.takeLease()), config.takeTimeout());
            if (taken.isEmpty()) {
                // a take may be outstanding elsewhere (the taken entry is hidden): a first head is written only when
                // nothing of the name was ever seen here, else the take is tried again and the swap fails past the retries
                if (attempt >= Math.min(1, config.takeRetries())) {
                    if (neverVersioned(state)) {
                        return swapFirstLinear(state, f, null);
                    }
                    String retained = revivable(state);
                    if (retained != null) {
                        return swapFirstLinear(state, f, retained);
                    }
                }
                continue;
            }
            TakenEntry<PRef> take = taken.get();
            PRef record = take.entry();
            Heads.Head takenHead;
            synchronized (state.known) {
                takenHead = state.known.get(record.root());
            }
            if (takenHead == null) {
                throw new IllegalStateException("took a head of " + state.name + " this engine never read: " + record);
            }
            if (!loadable(state, takenHead)) {
                awaitFetches(state, List.of(takenHead));
            }
            if (!loadable(state, takenHead)) {
                throw new NodeUnavailableException(record.root(), List.of(),
                        "the taken head of " + state.name + " could not be loaded; its take lease will lapse");
            }
            List<Heads.Head> others = new ArrayList<>();
            List<Heads.Head> candidates = new ArrayList<>();
            for (Heads.Head other : liveEntries(state)) {
                if (!other.entryId().equals(take.entryId())) {
                    candidates.add(other);
                }
            }
            awaitFetches(state, candidates);
            for (Heads.Head other : candidates) {
                if (loadable(state, other)) {
                    others.add(other);
                }
            }
            others.add(takenHead);
            if (others.size() <= candidates.size()) {
                // as for a read (heads): a loaded version that a loaded head supersedes through live versions still
                // loading is no merge head, else the merge this swap writes puts back what the later versions removed,
                // for every reader and not for one read (SC-I4's write path, SpoilerLinearTakeTest)
                List<Heads.Head> live = new ArrayList<>(candidates);
                live.add(takenHead);
                others.removeAll(supersededBy(others, live));
            }
            Heads heads = new Heads(state.name, headsAmong(others));
            if (!heads.roots().contains(takenHead.root())) {
                heads = new Heads(state.name, List.of(takenHead));
            }
            state.lastHeads = heads;
            InlineDelta.Recording recording = InlineDelta.recording(store);
            T current = materialize(state, heads, recording.store());
            T next = Objects.requireNonNull(f.apply(current), "the swap function returned null");
            String newRoot = state.kind.root(next);
            PRef built = newRoot.equals(takenHead.root()) && heads.heads().size() == 1
                    ? record.withoutNodes()
                    : head(state, newRoot, next, heads, recording, PRef.MODE_LINEAR);
            Optional<PushPublisher.Plan> push = pushPlan(state, built, recording);
            PRef head = push.map(PushPublisher.Plan::head).orElse(built);
            checkOwn(state, head);
            pin(state, head);
            state.ownRoots.add(newRoot);
            EntryHandle handle = space.complete(take, head, Lease.of(config.headLease()), head.tags());
            push.ifPresent(plan -> pusher.send(plan));
            state.ownEntries.add(handle.entryId());
            state.ownEntries.remove(take.entryId());
            long now = clock.millis();
            synchronized (state.own) {
                // the take consumed the entry this peer may have owned; an older own entry for the new root goes after the grace
                state.own.remove(take.entryId());
                for (Own existing : state.own.values()) {
                    if (existing.root.equals(newRoot)) {
                        existing.displaced = true;
                    }
                }
                state.own.put(handle.entryId(), new Own(handle, newRoot, periods.monoMillis(), head.base()));
            }
            releaseSuperseded(state, newRoot, heads);
            retention.recordVersion(state.name, newRoot, now);
            liveEntries(state);
            rememberWritten(state, newRoot);
            return next;
        }
        throw new IllegalStateException("could not take the head of " + state.name + " in "
                + (config.takeRetries() + 1) + " attempts of " + config.takeTimeout().toMillis() + " ms");
    }

    /**
     * The newest retained version a restarted linear writer continues from (PDT 2 phase 2, P2-D-05):
     * nothing of the name is live or was seen in this run, and the persisted retention of P2-V-03
     * holds a version whose tree the store holds whole. Null otherwise.
     */
    private String revivable(State<?> state) {
        if (!liveEntries(state).isEmpty() || !state.takenEntries.isEmpty()) {
            return null;
        }
        Heads last = state.lastHeads;
        synchronized (state.known) {
            if ((last != null && !last.isEmpty()) || !state.known.isEmpty()) {
                return null;
            }
        }
        List<Retention.Version> versions = retention.versions(state.name);
        for (int i = versions.size() - 1; i >= 0; i--) {
            if (store.complete(versions.get(i).root())) {
                return versions.get(i).root();
            }
        }
        return null;
    }

    /** The first head of a linear ref when no head exists to take: over the empty value, or over a retained version. */
    private <T> T swapFirstLinear(State<T> state, UnaryOperator<T> f, String retained) {
        InlineDelta.Recording recording = InlineDelta.recording(store);
        T current = retained == null ? state.kind.empty(recording.store(), loader) : state.kind.load(recording.store(), loader, retained);
        T next = Objects.requireNonNull(f.apply(current), "the swap function returned null");
        String newRoot = state.kind.root(next);
        Heads base = retained == null ? new Heads(state.name, List.of())
                : new Heads(state.name, List.of(revivedVersion(state, retained)));
        PRef head = head(state, newRoot, next, base, recording, PRef.MODE_LINEAR);
        Optional<PushPublisher.Plan> push = pushPlan(state, head, recording);
        write(state, push.map(PushPublisher.Plan::head).orElse(head), base);
        push.ifPresent(plan -> pusher.send(plan));
        return next;
    }

    /** The push of a new version whose delta does not ride inline, when this writer pushes (P2-P-01). */
    private <T> Optional<PushPublisher.Plan> pushPlan(State<T> state, PRef head, InlineDelta.Recording recording) {
        if (pusher == null || head.nodes() != null) {
            return Optional.empty();
        }
        return pusher.plan(PushReceiver.stream(space.name(), state.name), head, recording.delta(head.root()));
    }

    /** The version record of a retained root no entry describes in this run: this writer, now, seq 0. */
    private Heads.Head revivedVersion(State<?> state, String root) {
        AgentId writer = space.writer().orElseThrow(() -> new IllegalStateException("a space that names no writer writes no head"));
        return new Heads.Head(root, List.of(), 0, 0, state.kind.name(), PRef.MODE_LINEAR, writer,
                new HlcTimestamp(clock.millis(), 0, writer.encoded()), null, 0);
    }

    /** The head record of a new version, with its delta inline when it fits (PD-X-07). */
    private <T> PRef head(State<T> state, String newRoot, T next, Heads heads, InlineDelta.Recording recording, String mode) {
        List<Map.Entry<String, byte[]>> delta = recording.delta(newRoot);
        long bytes = 0;
        List<byte[]> inline = new ArrayList<>(delta.size());
        for (Map.Entry<String, byte[]> node : delta) {
            bytes += node.getValue().length;
            inline.add(node.getValue());
        }
        List<byte[]> nodes = !inline.isEmpty() && bytes <= config.inlineDelta() ? inline : null;
        List<String> base = heads.roots();
        if (base.size() > PRef.MAX_BASE) {
            base = base.subList(base.size() - PRef.MAX_BASE, base.size());
        }
        // seq is advisory and saturates at PRef.MAX_SEQ, so a head at the ceiling never makes its successors negative
        long seq = Math.min(heads.maxSeq(), PRef.MAX_SEQ - 1) + 1;
        // PDT 2 phase 2, P2-D-03, and phase 6, P2-R-01 and P2-T-01 (rule 8): a head whose tree holds a level-2 kind is version 2
        PRef record = new PRef(state.kind.version(next), state.name, state.kind.name(), newRoot, base, seq,
                state.kind.size(next), nodes, mode, config.sealing(), keyEpoch(), withIdentity(state, next, null));
        String vg = writeAncestry(state, newRoot, base);
        return vg == null ? record : Ancestry.with(record, vg);
    }

    /**
     * The attrs of a head with the identity of a blob value added (PDT 2 phase 4, P2-B-01, rule 10 of §6.10.3):
     * {@code pdt.blake3} and {@code pdt.bao}, with the outboard written to the store beside the delta, never inline,
     * and kept by {@link #liveRoots}. A value of another kind, or one over a sealed store, whose identity would name
     * plaintext the group seals, keeps the attrs it has.
     */
    private Map<String, String> withIdentity(State<?> state, Object value, Map<String, String> attrs) {
        if (!(value instanceof PBlob blob) || store instanceof ai.badmonkey.agentspaces.pdt.seal.SealedNodeStore) {
            return attrs;
        }
        BlobIdentity claim = BlobIdentity.of(blob.outboard());
        synchronized (state.known) {
            state.identities.put(blob.root(), claim);
        }
        Map<String, String> out = attrs == null ? new LinkedHashMap<>() : new LinkedHashMap<>(attrs);
        out.putAll(claim.attrs());
        return out;
    }

    /**
     * Writes the {@code vg} node of a new version into the store beside its delta and returns its
     * CID for {@code pdt.ancestry} (PDT 2 phase 1, P2-V-01): the root, the bases, this writer, a
     * stamp of now, and a link to the {@code vg} node of each base that has one, in the order of
     * the bases. The node rides on no head and no value root links it; the collector keeps it
     * through {@link #liveRoots}. Null, and no chain, over a sealed store or a space that names
     * no writer.
     */
    private String writeAncestry(State<?> state, String root, List<String> base) {
        Optional<AgentId> writer = space.writer();
        if (writer.isEmpty() || store instanceof ai.badmonkey.agentspaces.pdt.seal.SealedNodeStore) {
            return null;
        }
        List<ai.badmonkey.agentspaces.pdt.Link> previous = new ArrayList<>();
        synchronized (state.known) {
            for (String b : base) {
                String link = state.ancestry.get(b);
                if (link != null) {
                    previous.add(new ai.badmonkey.agentspaces.pdt.Link(link));
                    // a writer holds the nodes it links, so a walk that reads this node finds the next one here
                    Heads.Head version = state.known.get(b);
                    if (version != null && !store.has(link)) {
                        state.chainWanted.putIfAbsent(link, version.issuer().peer());
                    }
                }
            }
        }
        String issuer = writer.get().encoded();
        VgNode node = new VgNode(root, base, issuer, new HlcTimestamp(clock.millis(), 0, issuer).encoded(), previous);
        String cid = store.put(node.encode(), ai.badmonkey.agentspaces.content.tree.Cids.DAG_CBOR);
        synchronized (state.known) {
            state.ancestry.putIfAbsent(root, cid);
            state.chain.putIfAbsent(root, node);
        }
        return cid;
    }

    /**
     * The epoch a head names: the sealed store's write epoch in the sealed-nodes mode
     * of §3.8 (every node under the root carries its own epoch; the head's is the
     * writer's at the time), and absent otherwise.
     */
    private Long keyEpoch() {
        if (store instanceof ai.badmonkey.agentspaces.pdt.seal.SealedNodeStore sealed) {
            return sealed.sealer().writeEpoch().orElse(null);
        }
        return null;
    }

    /** A head this writer is about to publish must pass its own bounds; a head every reader would drop is not written. */
    private static void checkOwn(State<?> state, PRef head) {
        Optional<String> violation = head.violation();
        if (violation.isPresent()) {
            throw new IllegalStateException("the new head of " + state.name + " violates a bound and would be ignored by every reader: " + violation.get());
        }
    }

    /**
     * Pins a new version's root; when its delta travels by request the root is
     * also held, so the holding names this writer as a source (PD-S-06). An inline
     * delta needs no holding: readers prefer the issuer when they must fetch, and
     * a holding per swap would churn the content space.
     */
    private <T> void pin(State<T> state, PRef head) {
        if (!state.pinned.add(head.root())) {
            // the same version written again (a revert to a root this writer still pins): one pin per root
            return;
        }
        if (head.nodes() == null) {
            state.heldRoots.add(head.root());
            swarm.hold(head.root());
        } else {
            store.pin(head.root());
        }
    }

    private <T> void unpin(State<T> state, String root) {
        if (state.heldRoots.remove(root)) {
            swarm.release(root);
        } else {
            store.unpin(root);
        }
    }

    /** Pins and holds the root, writes the head, and books the write. */
    private <T> EntryHandle write(State<T> state, PRef head, Heads superseded) {
        checkOwn(state, head);
        pin(state, head);
        state.ownRoots.add(head.root());
        EntryHandle handle = space.write(head, Lease.of(config.headLease()), head.tags());
        state.ownEntries.add(handle.entryId());
        long now = clock.millis();
        synchronized (state.own) {
            // an older own entry for the same root (a revert within the grace) is displaced: it goes, after the
            // grace, once the versions it supersedes are gone, so they never become heads again meanwhile
            for (Own existing : state.own.values()) {
                if (existing.root.equals(head.root())) {
                    existing.displaced = true;
                }
            }
            state.own.put(handle.entryId(), new Own(handle, head.root(), periods.monoMillis(), head.base()));
            Set<String> oldRoots = new HashSet<>(superseded.roots());
            for (Own own : state.own.values()) {
                if (oldRoots.contains(own.root) && own.supersededAtMillis == null) {
                    own.supersededAtMillis = periods.monoMillis();
                }
            }
        }
        releaseSuperseded(state, head.root(), superseded);
        retention.recordVersion(state.name, head.root(), now);
        liveEntries(state);
        rememberWritten(state, head.root());
        return handle;
    }

    /** Whether this peer has a live own entry for the root; called under the lock of {@code state.own}. */
    private static boolean ownsRoot(State<?> state, String root) {
        for (Own own : state.own.values()) {
            if (own.root.equals(root)) {
                return true;
            }
        }
        return false;
    }

    /** After a write, the heads this peer last read are the head it wrote, so history walks from it. */
    private <T> void rememberWritten(State<T> state, String root) {
        Heads.Head mine;
        synchronized (state.known) {
            mine = state.known.get(root);
        }
        if (mine != null) {
            state.lastHeads = new Heads(state.name, List.of(mine));
        }
    }

    private <T> void releaseSuperseded(State<T> state, String newRoot, Heads superseded) {
        for (Heads.Head old : superseded.heads()) {
            if (!old.root().equals(newRoot) && state.pinned.remove(old.root())) {
                unpin(state, old.root());
            }
        }
    }

    // ------------------------------------------------------------ tick

    /**
     * The engine's periodic work: settles finished fetches, renews own heads at
     * half-life, cancels own superseded heads after the grace, rewrites lapsed
     * heads this peer holds (PD-R-08), and keeps the notify subscriptions alive.
     */
    public void tick() {
        if (closed) {
            return;
        }
        long now = clock.millis();
        if (receiver != null) {
            receiver.expire(now);
        }
        for (State<?> state : states.values()) {
            tick(state, now);
        }
    }

    /** Legacy cadence constant retained for binary compatibility; event scheduling does not use it. */
    @Deprecated(since = "0.8.0")
    public static final long IN_FLIGHT_STEP_MILLIS = 250;

    /**
     * When {@link #tick()} next has work no change signal covers (srad/agentspaces-event-loop.md EL-T-08): the
     * earliest quiet deadline of any ref (a lapse, a renewal at half-life, a cancel grace, a retry, the subscription's
     * renewal) and the push receiver's next expiry/grace; now when an input changed or completed work is ready.
     * Unfinished fetches and chain batches wait for completion signals.
     *
     * @return the next due, on this engine's clock
     */
    public long nextDueMillis() {
        if (closed) {
            return Long.MAX_VALUE;
        }
        long now = clock.millis();
        long due = receiver == null ? Long.MAX_VALUE : receiver.nextExpiryMillis();
        long signals = changeSignals();
        long epoch = heldEpoch.get();
        long pushed = pushedEpoch.get();
        for (State<?> state : states.values()) {
            due = Math.min(due, readyDue(state, now));
            int ownCount;
            synchronized (state.own) {
                ownCount = state.own.size();
            }
            if (signals != state.quietSignals || state.lastHeads != state.quietLastHeads
                    || ownCount != state.quietOwn || epoch != state.quietHeldEpoch || pushed != state.quietPushedEpoch) {
                return now;
            }
            // the quiet deadline is on the local base: stated on this engine's clock, read now (EL-C-04)
            due = Math.min(due, state.quietUntil == Long.MIN_VALUE ? now : wallOf(state.quietUntil, now));
        }
        return due;
    }

    /** Runnable state and actual push grace deadlines; an unfinished fetch needs no periodic inspection. */
    private long readyDue(State<?> state, long now) {
        TreeFetch batch = state.chainBatch;
        if ((batch == null && !state.chainWanted.isEmpty()) || (batch != null && batch.isDoneOrFailed())) {
            return now;
        }
        for (Pending pending : state.pending.values()) {
            if (pending.fetch.isDoneOrFailed()) {
                return now;
            }
        }
        long due = Long.MAX_VALUE;
        for (Heads.Head head : state.recheck.values()) {
            due = Math.min(due, receiver == null ? now
                    : receiver.readyAt(PushReceiver.stream(space.name(), state.name), head.root(), now));
        }
        return due;
    }

    private void trace(String event, State<?> state, String root) {
        if (TRACE) {
            System.out.printf("[pdt-trace] at=%d peer=%s event=%s ref=%s root=%s%n", clock.millis(), space.writer().orElse(null), event, state.name, root);
        }
    }

    private <T> void tick(State<T> state, long now) {
        // idle-loop O4: a ref whose space has not changed, with nothing in flight and no time-based work due, has
        // nothing to do; everything below reads only what those inputs cover
        long signals = changeSignals();
        long epoch = heldEpoch.get();
        long pushed = pushedEpoch.get();
        Heads heads = state.lastHeads;
        int ownCount;
        synchronized (state.own) {
            ownCount = state.own.size();
        }
        if (signals >= 0 && signals == state.quietSignals && periods.monoMillis() < state.quietUntil
                && heads == state.quietLastHeads
                && ownCount == state.quietOwn && epoch == state.quietHeldEpoch && pushed == state.quietPushedEpoch
                && readyDue(state, now) > now) {
            quietTicks.incrementAndGet();
            return;
        }
        List<Heads.Head> live = fullTick(state, now);
        state.quietSignals = signals;
        state.quietLastHeads = heads;
        state.quietHeldEpoch = epoch;
        state.quietPushedEpoch = pushed;
        state.quietUntil = nextDue(state, live, now);
        synchronized (state.own) {
            state.quietOwn = state.own.size();
        }
    }

    /**
     * The earliest time the full tick has work that no change signals: a live head lapses (and may be rewritten), an
     * own head is renewed at half-life or cancelled after its grace, a failed fetch's backoff ends, a lapsed head this
     * peer knows of expires, or the notify subscription is renewed. At or after it the next tick is a full one.
     */
    private <T> long nextDue(State<T> state, List<Heads.Head> live, long now) {
        // wall deadlines (the subscription's renewal, a head's lapse), then the local ones; the result is on the local
        // base (EL-C-04)
        long wall = state.subscriptionRenewedMillis + SUBSCRIPTION_LEASE.toMillis() / 2;
        for (Heads.Head head : live) {
            wall = Math.min(wall, head.expiresAtMillis());
        }
        Heads last = state.lastHeads;
        if (last != null) {
            synchronized (state.known) {
                for (String root : last.roots()) {
                    Heads.Head known = state.known.get(root);
                    if (known != null && known.expiresAtMillis() > now) {
                        wall = Math.min(wall, known.expiresAtMillis());
                    }
                }
            }
        }
        long local = periods.monoMillis();
        long due = localOf(wall, now, local);
        long halfLife = config.headLease().toMillis() / 2;
        synchronized (state.own) {
            for (Own own : state.own.values()) {
                if (own.supersededAtMillis != null && supersedesLive(own, live, Set.of())) {
                    continue; // it waits for a live version it supersedes; that version's cancel is a change signal
                }
                due = Math.min(due, own.supersededAtMillis != null
                        ? own.supersededAtMillis + config.cancelGrace().toMillis()
                        : Math.max(own.lastRenewMillis + halfLife, own.renewalRetryAt));
            }
        }
        synchronized (state.unloadable) {
            if (config.followsFully(state.name) || !state.kind.lazy()) {
                for (Map.Entry<String, Retry> retry : state.unloadable.entrySet()) {
                    if (!state.pending.containsKey(retry.getKey()) && !state.recheck.containsKey(retry.getKey())) {
                        due = Math.min(due, retry.getValue().dueMillis);
                    }
                }
            }
        }
        return due;
    }

    /** A wall deadline on the local base, against the wall and local clocks read together. */
    private static long localOf(long wallDeadline, long wallNow, long localNow) {
        if (wallDeadline == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        long ahead = wallDeadline - wallNow;
        return ahead >= Long.MAX_VALUE - localNow ? Long.MAX_VALUE : localNow + ahead;
    }

    /** A local deadline on this engine's wall clock, against the local clock read now. */
    private long wallOf(long localDeadline, long wallNow) {
        if (localDeadline == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        long ahead = localDeadline - periods.monoMillis();
        return ahead >= Long.MAX_VALUE - wallNow ? Long.MAX_VALUE : wallNow + ahead;
    }

    private <T> List<Heads.Head> fullTick(State<T> state, long now) {
        fetchChainNodes(state);
        List<Heads.Head> live = liveEntries(state);
        Set<String> liveRoots = new HashSet<>();
        Set<EntryId> liveIds = state.liveIds;
        Set<String> basesInUse = new HashSet<>();
        for (Heads.Head head : live) {
            liveRoots.add(head.root());
            basesInUse.addAll(head.base());
        }
        for (String root : List.copyOf(state.recheck.keySet())) {
            Heads.Head head = state.recheck.remove(root);
            if (head == null) {
                continue;
            }
            if (held(root)) {
                arrived(state, head, state.ownRoots.contains(root));
            } else if (liveIds.contains(head.entryId())) {
                PushReceiver.Wait push = receiver == null ? PushReceiver.Wait.NONE
                        : receiver.check(PushReceiver.stream(space.name(), state.name), root, now);
                if (push == PushReceiver.Wait.WAIT) {
                    if (TRACE) trace("push-wait-until-" + receiver.readyAt(PushReceiver.stream(space.name(), state.name), root, now), state, root);
                    state.recheck.putIfAbsent(root, head); // the announced push has its grace (P2-P-02)
                    continue;
                }
                if (push == PushReceiver.Wait.LATE) {
                    trace("push-fallback", state, root);
                    // swarm retries (P4, P6): what the push left missing comes from the other holders before the writer
                    startFetch(state, head, haves(state, head), false, otherHolders(head));
                } else {
                    startFetch(state, head);
                }
            }
        }
        for (String root : List.copyOf(state.pending.keySet())) {
            Pending pending = state.pending.get(root);
            if (pending == null) {
                continue;
            }
            if (held(root)) {
                settle(state, root);
            } else if (pending.fetch.isDoneOrFailed()) {
                state.pending.remove(root, pending);
                markUnloadable(state, root);
                trace("fetch-failed-backoff", state, root);
                if (!pending.base) {
                    late(state, pending.head, Late.FAILED_FETCH);
                }
            } else if (!pending.base && !liveIds.contains(pending.head.entryId()) && !basesInUse.contains(root)) {
                // the head that asked for this fetch is gone: the session is cancelled rather than kept alive forever
                state.pending.remove(root, pending);
                pending.fetch.cancel();
            }
        }
        // swarm retries (ROBUSTNESS.md §10.3 P2): a live head whose fetch failed is fetched again once its backoff ends,
        // with no deref needed; the nodes stored before stay, so the fetch asks only for what is missing
        if (config.followsFully(state.name) || !state.kind.lazy()) {
            for (Heads.Head head : live) {
                String root = head.root();
                if (!state.pending.containsKey(root) && !state.recheck.containsKey(root) && retryDue(state, root, now)
                        && !held(root)) {
                    startFetch(state, head);
                }
            }
        }
        // ignored entries and failed roots are remembered only while they are live, so both are bounded by the live entries
        state.ignoredEntries.retainAll(liveIds);
        state.lateNoted.removeIf(note -> !liveIds.contains(note.entry()));
        state.takenEntries.removeIf(liveIds::contains);
        synchronized (state.unloadable) {
            state.unloadable.keySet().removeIf(root -> !liveRoots.contains(root) && !basesInUse.contains(root));
        }
        // a fetched version the swarm holds stops being advertised once it is no longer a live entry; the
        // retained nodes stay for delta bases, the holding and its refresh walk go (PD-S-06)
        for (String root : List.copyOf(state.fetchedRoots)) {
            if (!liveRoots.contains(root) && !state.pinned.contains(root)) {
                state.fetchedRoots.remove(root);
                swarm.release(root);
            }
        }
        long halfLife = config.headLease().toMillis() / 2;
        long local = periods.monoMillis(); // EL-C-04: the renewals' and the cancel grace's base
        List<Own> owned;
        synchronized (state.own) {
            owned = new ArrayList<>(state.own.values());
        }
        // oldest first, so an own chain goes in one tick: a version cancelled here is no longer live for the next
        Map<EntryId, Long> seqs = new HashMap<>();
        for (Heads.Head head : live) {
            seqs.put(head.entryId(), head.seq());
        }
        owned.sort(java.util.Comparator.comparingLong(o -> seqs.getOrDefault(o.handle.entryId(), Long.MAX_VALUE)));
        Set<EntryId> cancelledNow = new HashSet<>();
        // an own head is superseded while it lies below the lowest common base of the held heads: not while it is
        // a head itself (its only successors unloadable), and not while a fork still walks through it (PD-R-03, PD-R-06)
        Set<String> cancellable = cancellable(state, live);
        for (Own own : owned) {
            // a displaced entry goes once none of the versions it supersedes is live, so they never become heads again
            boolean superseded = cancellable.contains(own.root)
                    || (own.displaced && java.util.Collections.disjoint(own.base, liveRoots));
            if (own.supersededAtMillis == null && superseded) {
                own.supersededAtMillis = local;
            } else if (own.supersededAtMillis != null && !superseded) {
                own.supersededAtMillis = null;
            }
            if (own.supersededAtMillis != null) {
                // after the grace, and once no version it supersedes is live, whoever owns it: cancelled first, it
                // would leave that version superseded through no live entry, a head again on every peer (PD-R-06)
                if (local - own.supersededAtMillis >= config.cancelGrace().toMillis() && !supersedesLive(own, live, cancelledNow)) {
                    cancelledNow.add(own.handle.entryId());
                    try {
                        trace("cancel-superseded", state, own.root);
                        own.handle.cancel();
                    } catch (RuntimeException gone) {
                        // the entry already lapsed or was consumed
                    }
                    boolean rootStillOwn;
                    synchronized (state.own) {
                        state.own.remove(own.handle.entryId(), own);
                        rootStillOwn = ownsRoot(state, own.root);
                    }
                    state.ownEntries.remove(own.handle.entryId());
                    if (!rootStillOwn && state.pinned.remove(own.root)) {
                        unpin(state, own.root);
                    }
                }
                continue;
            }
            if (local - own.lastRenewMillis >= halfLife && local >= own.renewalRetryAt) {
                try {
                    own.handle.renew(config.headLease());
                    own.lastRenewMillis = local;
                    ownRenewals.incrementAndGet();
                } catch (LeaseExpiredException lapsed) {
                    synchronized (state.own) {
                        state.own.remove(own.handle.entryId(), own);
                    }
                    state.ownEntries.remove(own.handle.entryId());
                } catch (RuntimeException ignored) {
                    // A refused renewal has its own retry deadline, bounded for short leases too.
                    own.renewalRetryAt = local + Math.max(1, Math.min(RETRY_BASE_MILLIS, halfLife / 4));
                }
            }
        }
        Set<String> candidates = new LinkedHashSet<>(state.previousLive);
        Heads last = state.lastHeads;
        if (last != null) {
            candidates.addAll(last.roots());
        }
        state.previousLive = liveRoots;
        for (String root : candidates) {
            boolean ownRoot;
            synchronized (state.own) {
                ownRoot = ownsRoot(state, root);
            }
            if (ownRoot || liveRoots.contains(root) || basesInUse.contains(root)) {
                continue;
            }
            Heads.Head known;
            synchronized (state.known) {
                known = state.known.get(root);
            }
            if (known == null || known.expiresAtMillis() > now || !held(root)) {
                continue;
            }
            rewrite(state, known);
        }
        if (now - state.subscriptionRenewedMillis >= SUBSCRIPTION_LEASE.toMillis() / 2) {
            try {
                state.subscription.renew(SUBSCRIPTION_LEASE);
                state.subscriptionRenewedMillis = now;
            } catch (RuntimeException lapsed) {
                try {
                    state.subscription.close();
                } catch (RuntimeException ignored) {
                    // already gone
                }
                subscribe(state);
            }
        }
        return live;
    }

    /**
     * Whether a version this own entry supersedes is still live: a live entry whose root the own entry names as a
     * base, with a lower seq (a later entry for the same root, a revert, supersedes nothing of it). The own entry
     * stays until it is gone, so a parent and its child owned by different writers go parent first, and the parent
     * never becomes a head again because its only successor went before it (PD-R-03, PD-R-06). The displaced rule
     * above is the same guard for an own entry a later own entry for its root replaced.
     *
     * @param gone the entries this tick cancelled already, no longer live
     */
    private static boolean supersedesLive(Own own, List<Heads.Head> live, Set<EntryId> gone) {
        long seq = Long.MAX_VALUE;
        for (Heads.Head head : live) {
            if (head.entryId().equals(own.handle.entryId())) {
                seq = head.seq();
                break;
            }
        }
        for (Heads.Head head : live) {
            if (head.seq() < seq && own.base.contains(head.root()) && !gone.contains(head.entryId())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Fetches the chain nodes this writer linked from its new versions and does not hold, at most
     * one batch per ref in flight, from the issuers of the heads that named them (P2-V-01). Every
     * writer then holds the nodes it links, and a chain node names its writer, so a walk finds each
     * next node at the writer of the node before it. A node the batch did not bring is dropped from
     * the list: a walk that needs it later asks again.
     */
    private void fetchChainNodes(State<?> state) {
        TreeFetch batch = state.chainBatch;
        if (batch != null) {
            if (!batch.isDoneOrFailed()) {
                return;
            }
            state.chainBatch = null;
        }
        state.chainWanted.keySet().removeIf(store::has);
        if (state.chainWanted.isEmpty()) {
            return;
        }
        List<String> cids = new ArrayList<>();
        Set<PeerId> sources = new HashSet<>();
        for (Map.Entry<String, PeerId> wanted : state.chainWanted.entrySet()) {
            if (cids.size() >= ai.badmonkey.agentspaces.content.Messages.MAX_WANT_CIDS) {
                break;
            }
            cids.add(wanted.getKey());
            sources.add(wanted.getValue());
        }
        cids.forEach(state.chainWanted::remove);
        try {
            TreeFetch next = swarm.content().fetchNodes(cids, new FetchOptions(config.loadTimeout(), sources, Set.of()));
            state.chainBatch = next;
            trace("chain-start", state, next.root());
            next.whenDone(() -> {
                if (!closed && state.chainBatch == next) {
                    trace("chain-ended", state, next.root());
                    localChanged();
                }
            });
        } catch (IllegalArgumentException | IllegalStateException refused) {
            // a store without a tree exchange keeps no chain from others; walks fall back to the versions seen
        }
    }

    /**
     * The roots a writer may cancel: the strict ancestors of the lowest common
     * base of the held heads (the base the merge of PD-R-06 picks). Every
     * version on a path from a head to that base stays live, so a reader that
     * arrives later walks the same graph to the same base; a head that only
     * unloadable successors list is a head itself and stays. A live entry this
     * writer has not loaded yet but still expects to (its record is known, its
     * fetch never failed) does not make a head, yet its base walk bounds the
     * base from below: once it lands the fleet merges against a base no higher
     * than the one it shares with the held heads, and a version cancelled on the
     * narrower view of the held heads alone would cut the path a later reader
     * walks (PD-R-06). Empty when no head is held or the heads and the arriving
     * entries share no base within the walk bound.
     */
    private <T> Set<String> cancellable(State<T> state, List<Heads.Head> live) {
        List<Heads.Head> loadable = new ArrayList<>();
        List<Heads.Head> arriving = new ArrayList<>();
        for (Heads.Head head : live) {
            // the tick may read an entry before its event delivered the inline delta, so it starts no fetch here:
            // a head counts once it is held, or once its root node is present under the lazy follow
            if (held(head.root()) || (state.kind.lazy() && !config.followsFully(state.name) && store.has(head.root()))) {
                loadable.add(head);
            } else if (mayStillLoad(state, head.root())) {
                arriving.add(head);
            }
        }
        List<Heads.Head> heads = headsAmong(loadable);
        if (heads.isEmpty()) {
            return Set.of();
        }
        List<Set<String>> walks = new ArrayList<>();
        for (Heads.Head head : heads) {
            walks.add(ancestors(state, head.root()));
        }
        List<Set<String>> bounds = new ArrayList<>();
        for (Heads.Head head : arriving) {
            bounds.add(ancestors(state, head.root()));
        }
        String lowest = null;
        for (String candidate : walks.get(walks.size() - 1)) {
            boolean common = true;
            for (int i = 0; i < walks.size() - 1 && common; i++) {
                common = walks.get(i).contains(candidate);
            }
            for (int i = 0; i < bounds.size() && common; i++) {
                common = bounds.get(i).contains(candidate);
            }
            if (common) {
                lowest = candidate;
                break;
            }
        }
        if (lowest == null) {
            return Set.of();
        }
        Set<String> below = new HashSet<>(ancestors(state, lowest));
        below.remove(lowest);
        return below;
    }

    /**
     * Whether a live head's root, not held here, is still expected to arrive: a
     * CID the engine fetches in full (every kind under the full follow, the eager
     * kinds under the lazy one) whose fetch never failed. A root whose fetch
     * failed stays out of the cancellation rule even while a retry runs, so a
     * phantom head cannot hold a writer's superseded versions live forever.
     */
    private boolean mayStillLoad(State<?> state, String root) {
        if (!PRef.isCid(root) || (!config.followsFully(state.name) && state.kind.lazy())) {
            return false;
        }
        synchronized (state.unloadable) {
            return !state.unloadable.containsKey(root);
        }
    }

    /**
     * Rewrites a lapsed head with the same root, base, and seq under this peer's
     * signature (PD-R-08), carrying the original stamp and issuer in the reserved
     * attrs so every reader keeps the merge order of the original head.
     */
    private <T> void rewrite(State<T> state, Heads.Head head) {
        Map<String, String> stamp = new LinkedHashMap<>();
        stamp.put(PRef.ISSUED_ATTR, head.issued().encoded());
        stamp.put(PRef.ISSUER_ATTR, head.issuer().encoded());
        // the rewrite names the version's own chain node, so the chain outlives the original entry (P2-V-01)
        BlobIdentity claim;
        synchronized (state.known) {
            String vg = state.ancestry.get(head.root());
            if (vg != null) {
                stamp.put(Ancestry.ATTR, vg);
            }
            claim = state.identities.get(head.root());
        }
        // the member holds the root complete, so its value reads the version the original head wrote (rule 8)
        T value = state.kind.load(store, loader, head.root());
        int version = state.kind.version(value);
        // and a blob version's identity, so a verified window outlives it too (P2-B-01)
        claim = claim == null ? null : heldClaim(state, head.root(), claim, value);
        if (claim != null) {
            stamp.putAll(claim.attrs());
        }
        PRef record = new PRef(version, state.name, state.kind.name(), head.root(), head.base(),
                head.seq(), head.size(), null, head.mode(), config.sealing(), keyEpoch(), stamp);
        if (record.violation().isPresent()) {
            return;
        }
        state.pinned.add(head.root());
        state.heldRoots.add(head.root());
        swarm.hold(head.root());
        state.ownRoots.add(head.root());
        EntryHandle handle;
        try {
            handle = space.write(record, Lease.of(config.headLease()), record.tags());
        } catch (RuntimeException refused) {
            if (state.pinned.remove(head.root())) {
                unpin(state, head.root());
            }
            return;
        }
        state.ownEntries.add(handle.entryId());
        synchronized (state.own) {
            state.own.put(handle.entryId(), new Own(handle, head.root(), periods.monoMillis(), head.base()));
        }
        headsRewritten.incrementAndGet();
        liveEntries(state);
    }

    /**
     * The identity a rewrite of a blob version names (PDT 2 phase 4 gate, P2-B-01 with PD-R-08): the claim read when
     * this member holds its whole outboard, so the rewritten head names only nodes its signer serves; otherwise, over
     * a plaintext store, the outboard this member builds from the value it holds complete, which also replaces a claim
     * that names other bytes (one outboard pass per version and rewriter); otherwise none.
     */
    private BlobIdentity heldClaim(State<?> state, String root, BlobIdentity claim, Object value) {
        try {
            if (store.complete(claim.bao())) {
                return claim;
            }
        } catch (ai.badmonkey.agentspaces.pdt.NodeFormatException malformed) {
            // an outboard node that does not read is no outboard this member holds
        }
        if (!(value instanceof PBlob blob) || store instanceof ai.badmonkey.agentspaces.pdt.seal.SealedNodeStore) {
            return null;
        }
        BlobIdentity built = BlobIdentity.of(blob.outboard());
        synchronized (state.known) {
            state.identities.put(root, built);
        }
        return built;
    }

    // ------------------------------------------------------------ collection and stats

    /**
     * The roots a collector must keep: live heads, own heads, pending fetches, and the last heads
     * read, of every ref, with the chain node of each of them and of each retained version.
     */
    public Set<String> liveRoots() {
        Set<String> roots = new HashSet<>();
        for (State<?> state : states.values()) {
            roots.addAll(state.liveRoots);
            roots.addAll(state.pending.keySet());
            roots.addAll(state.pinned);
            synchronized (state.own) {
                for (Own own : state.own.values()) {
                    roots.add(own.root);
                }
            }
            Heads last = state.lastHeads;
            if (last != null) {
                roots.addAll(last.roots());
            }
        }
        // the chain node of every version kept, which links the chain below it (P2-V-01)
        Set<String> versions = new HashSet<>(roots);
        versions.addAll(retention.retainedRoots());
        for (State<?> state : states.values()) {
            synchronized (state.known) {
                for (String root : versions) {
                    String vg = state.ancestry.get(root);
                    if (vg != null) {
                        roots.add(vg);
                    }
                    // and the outboard a blob version names (P2-B-01), which no blob node links
                    BlobIdentity claim = state.identities.get(root);
                    if (claim != null) {
                        roots.add(claim.bao());
                    }
                }
            }
        }
        return roots;
    }

    /** The handles created. */
    public int refCount() {
        return states.size();
    }

    /** The heads across every ref as last read. */
    public int headCount() {
        int n = 0;
        for (State<?> state : states.values()) {
            Heads last = state.lastHeads;
            n += last == null ? 0 : last.heads().size();
        }
        return n;
    }

    /** Heads whose inline delta was stored, at least in part. */
    public long deltasInline() {
        return deltasInline.get();
    }

    /** Heads whose delta a tree fetch brought. */
    public long deltasFetched() {
        return deltasFetched.get();
    }

    /** Conflict decisions this reader made (PD-R-05). */
    public long conflicts() {
        return conflicts.get();
    }

    /** Node bytes received inline or by fetch. */
    public long bytesReceived() {
        return bytesReceived.get();
    }

    /** Heads ignored for a fault: malformed, of another kind, or no ref at all (S7, PD-P-04). */
    public long headsIgnored() {
        return headsIgnored.get();
    }

    /** Heads left out of reads while their roots were still loading, by cause (swarm retries, ROBUSTNESS.md §10.3 P1). */
    public LateHeads headsLate() {
        return new LateHeads(headsLate.get(Late.TIMEOUT).get(), headsLate.get(Late.FAILED_FETCH).get(),
                headsLate.get(Late.LAZY_LOAD).get());
    }

    /** Inline nodes dropped because no link from the root reached them or their bytes did not hash to their CID (PD-X-07). */
    public long nodesDropped() {
        return nodesDropped.get();
    }

    /** Lapsed heads this peer rewrote (PD-R-08). */
    public long headsRewritten() {
        return headsRewritten.get();
    }

    /** Bases fetched to keep the version graph held for the common-base walk (PD-R-06). */
    public long basesFetched() {
        return basesFetched.get();
    }

    /** Reads of a name that filled {@value #MAX_ENTRIES} entries, so the heads computed from them are untrustworthy. */
    public long entriesTruncated() {
        return entriesTruncated.get();
    }

    /** Merge function calls that threw, after which the rule of §3.6.1 decided (PD-R-05). */
    public long mergeFunctionFailures() {
        return mergeFunctionFailures.get();
    }

    /**
     * Chain nodes that base walks left out, each once per walk, since no holder served them in time or their backoff
     * still ran (P2-V-02; swarm retries, ROBUSTNESS.md §10.2).
     */
    public long chainNodesMissed() {
        return chainNodesMissed.get();
    }

    /** What this peer pushed and received (P2-P-05); all zeros with push off. */
    public PushPublisher.Stats pushStats() {
        if (pusher == null) {
            return new PushPublisher.Stats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        }
        return new PushPublisher.Stats(pusher.deltasPushed(), pusher.deltasPullOnly(), pusher.bundlesSent(), pusher.bytesPushed(),
                receiver.bundlesReceived(), receiver.bundlesDropped(), receiver.nodesStored(), receiver.bytesStored(),
                receiver.nodesDropped(), receiver.fallbacks());
    }

    /** The follower's side of push, for a host's instrumentation; null with push off. */
    PushReceiver pushReceiver() {
        return receiver;
    }

    @Override
    public void close() {
        closed = true;
        for (State<?> state : states.values()) {
            AutoCloseable follow = state.pushFollow;
            if (follow != null) {
                try {
                    follow.close();
                } catch (Exception ignored) {
                    // the bus is closing as well
                }
            }
            Subscription subscription = state.subscription;
            if (subscription != null) {
                try {
                    subscription.close();
                } catch (RuntimeException ignored) {
                    // already gone
                }
            }
        }
    }
}
