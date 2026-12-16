/*
 * Copyright 2026 Bad Monkey, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */


package ai.badmonkey.agentspaces.constraints;

import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.SpaceEvent;
import ai.badmonkey.agentspaces.api.space.Subscription;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.common.id.AgentId;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The gate (ISSUE-Constraints §9.4, FR-7 to FR-11): loads the newest complete version per book from the
 * {@code constraints} space (a {@code Vocabulary} and every {@code Constraint} carrying its hash, from an issuer
 * the authorizer permits to write the scope), keeps one key's events from the lanes it watches (seeded from what
 * the replica holds, then from each lane's notifications, so a take it cannot read back still counts; a lane is read
 * again when a version or an interest names a new type), and answers
 * two questions: may this entry be claimed, and may this result be written. A refusal writes a
 * {@link ConstraintViolated} (24 h lease) once per unit, key, and entry, and logs one line. The gate admits
 * everything when no version is loaded, when the entry names no key it can read, when the space is unreachable,
 * or when the engine throws (FR-9): a rule never stops a worker.
 *
 * <p>A peer may {@link #require} a book for some types (srad/springai-callback-updates.md SCU-R-01): for those types
 * the gate fails closed instead, refusing while no version of the book that names the type is loaded
 * ({@link Decision#BOOK_MISSING}) and when judging throws ({@link Decision#RULE_ERROR}). Every other type keeps
 * failing open. {@link #check} answers the same question without recording anything (SCU-R-02).
 */
public final class ConstraintGate implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(ConstraintGate.class.getName());
    public static final Duration VIOLATION_LEASE = Duration.ofHours(24);
    private static final Duration SUBSCRIPTION = Duration.ofHours(1);
    /** How often the owner's loop renews the gate's subscriptions ({@link #renewDue}): a third of their lease. */
    public static final Duration RENEW_EVERY = SUBSCRIPTION.dividedBy(3);
    private long nextRenewMillis = Long.MIN_VALUE;

    /**
     * The gate's answer. {@code kind} says why a refusal was made (SCU-R-03), so a caller can tell a refusal only an
     * approval would lift from one nothing will; it is empty when admitted.
     */
    public record Decision(boolean admitted, String unit, String key, String reason, String kind, String desk) {
        /** A rule refused it. */
        public static final String RULE = "rule";
        /** A rule refused it for want of a person's approval; an approval would lift it. */
        public static final String APPROVAL_REQUIRED = "approval-required";
        /** The approval it carries is for another entry. */
        public static final String APPROVAL_MISMATCH = "approval-mismatch";
        /** The approval it carries ran an entry already. */
        public static final String APPROVAL_USED = "approval-used";
        /** A book this peer requires for the type is not loaded. */
        public static final String BOOK_MISSING = "rule-book-missing";
        /** Judging a type a required book covers threw. */
        public static final String RULE_ERROR = "rule-error";

        public static final Decision ADMIT = new Decision(true, "", "", "", "", "");

        /**
         * {@code desk} is the desk whose bound approval would lift an {@link #APPROVAL_REQUIRED} refusal of a unit that
         * names one (srad/springai-callback-updates.md SCU-S-06), so a graph asks the desk the rule names; empty
         * otherwise.
         */
        public Decision {
            unit = unit == null ? "" : unit;
            key = key == null ? "" : key;
            reason = reason == null ? "" : reason;
            kind = kind == null || admitted ? "" : kind;
            desk = desk == null || admitted ? "" : desk;
        }

        /** A decision that names no desk. */
        public Decision(boolean admitted, String unit, String key, String reason, String kind) {
            this(admitted, unit, key, reason, kind, "");
        }

        /** A decision of kind {@link #RULE} when refused. */
        public Decision(boolean admitted, String unit, String key, String reason) {
            this(admitted, unit, key, reason, admitted ? "" : RULE);
        }

        public static Decision refuse(String unit, String key, String reason) {
            return new Decision(false, unit, key, reason, RULE);
        }

        public static Decision refuse(String kind, String unit, String key, String reason) {
            return new Decision(false, unit, key, reason, kind);
        }
    }

    private final Space constraints;
    private final Authorizer authorizer;
    private final String scope;
    private final InstantSource clock;
    private final String by;
    private final int cacheKeys;
    private final Map<String, Version> versions = new ConcurrentHashMap<>();
    private final Map<String, List<Event>> eventsByKey = new LinkedHashMap<>();
    private final List<Held> subscriptions = new ArrayList<>();

    /**
     * One of the gate's subscriptions, with how to make it again and what to catch up after a lapse, and when its lease
     * runs out on the gate's clock (2026-12-08: a space drops a lapsed subscription silently, so the gate keeps the
     * expiry itself).
     */
    private static final class Held {
        final String what;
        final java.util.function.Supplier<Subscription> make;
        final Runnable catchUp;
        Subscription current;
        long expiresMillis;

        Held(String what, java.util.function.Supplier<Subscription> make, Runnable catchUp, long nowMillis) {
            this.what = what;
            this.make = make;
            this.catchUp = catchUp;
            this.current = make.get();
            this.expiresMillis = nowMillis + SUBSCRIPTION.toMillis();
        }
    }
    private final Map<String, Space> lanes = new LinkedHashMap<>();
    /** The types the lanes were read for, so a lane is read again only when a version or an interest names a new one. */
    private final Set<String> seededTypes = new LinkedHashSet<>();
    private final Set<String> violated = new LinkedHashSet<>();
    /**
     * The takes of a type nothing names yet, kept for a later version or interest (bounded): a lane no longer shows a
     * taken entry. A write is not kept here: the lane shows it while it lives and is read again when its type is named
     * (FIT 2026-11-08: keeping every write held 4096 geo views with their forty-point tracks, about 200,000 maps, in
     * each agent of the geo watch while no book named a View).
     */
    private final ArrayDeque<Event> pending = new ArrayDeque<>();
    private volatile long lastWarn;
    private volatile boolean closed;
    /** The {@link #onChange} listeners: a gated take waits on these and its space, not on a timer (EL-W-07). */
    private final List<Runnable> changeListeners = new java.util.concurrent.CopyOnWriteArrayList<>();
    /** How many claim judgements this gate made ({@link #claimJudgements()}). */
    private final java.util.concurrent.atomic.AtomicLong claimJudgements = new java.util.concurrent.atomic.AtomicLong();
    /** The books this peer requires, each with the simple names of the types it must judge (SCU-R-01). */
    private final Map<String, Set<String>> required = new ConcurrentHashMap<>();
    /** Refusals by {@code book/kind} (a refusal of no book counts under {@code -}), and the dry checks (SCU-R-06). */
    private final Map<String, java.util.concurrent.atomic.AtomicLong> refusals = new ConcurrentHashMap<>();
    private final java.util.concurrent.atomic.AtomicLong dryChecks = new java.util.concurrent.atomic.AtomicLong();
    /** Checks the bound approvals of units that name a desk (SCU-R-04); null refuses every bound B. */
    private volatile ApprovalVerifier approvals;
    /** The roles an agent holds, from the group's warrants (SCU-R-08 to R-10); null when the group proves none. */
    private volatile Function<AgentId, Optional<Set<String>>> roles;
    /** The agent this peer writes as, for its own roles (SCU-R-08). */
    private volatile AgentId self;

    private ConstraintGate(Space constraints, Authorizer authorizer, String scope, InstantSource clock, String by, int cacheKeys) {
        this.constraints = constraints;
        this.authorizer = authorizer;
        this.scope = scope;
        this.clock = clock;
        this.by = by;
        this.cacheKeys = cacheKeys;
    }

    /**
     * Attaches to the group's {@code constraints} space; {@code authorizer} may be null (every issuer trusted),
     * {@code by} names the gate in the violations it writes.
     */
    public static ConstraintGate attach(Space constraints, Authorizer authorizer, String scope, InstantSource clock, String by) {
        return attach(constraints, authorizer, scope, clock, by, 4096);
    }

    public static ConstraintGate attach(Space constraints, Authorizer authorizer, String scope, InstantSource clock, String by,
                                        int cacheKeys) {
        ConstraintGate gate = new ConstraintGate(Objects.requireNonNull(constraints, "constraints"), authorizer,
                scope == null ? "constraints" : scope, Objects.requireNonNull(clock, "clock"), by == null ? "gate" : by, cacheKeys);
        gate.reload();
        try {
            // Reload on the rule books alone: what reload reads is the Vocabulary and Constraint entries. The space
            // also holds the gate's own ConstraintViolated records (24 h each), jury motions and decisions; a reload on
            // every one of those scanned the whole space per write, so a busy book's violations grew the cost of each
            // write with the space and a member joining replayed n entries times an n scan (rules-basics, 2026-12-03).
            long now = clock.millis();
            gate.subscriptions.add(new Held("rule books (vocabularies)", () -> constraints.notify(Template.of(Vocabulary.class),
                    ev -> gate.reload(), Lease.of(SUBSCRIPTION)), gate::reload, now));
            gate.subscriptions.add(new Held("rule books (constraints)", () -> constraints.notify(Template.of(Constraint.class),
                    ev -> gate.reload(), Lease.of(SUBSCRIPTION)), gate::reload, now));
            gate.nextRenewMillis = now + RENEW_EVERY.toMillis();
        } catch (RuntimeException e) {
            gate.warn("constraints space does not notify: " + e);
        }
        return gate;
    }

    /** Watches a lane: its entries now are the keys' past, its events keep them current. */
    public synchronized void watch(String name, Space lane) {
        if (lanes.putIfAbsent(name, lane) != null) {
            return;
        }
        try {
            seed(name, lane);
            subscriptions.add(new Held("lane " + name, () -> lane.notify(Template.of(Object.class), ev -> onLane(ev), Lease.of(SUBSCRIPTION)),
                    () -> seed(name, lane), clock.millis()));
        } catch (RuntimeException e) {
            warn("lane " + name + " cannot be watched: " + e);
        }
        signalChange(); // a lane's past can enable a claim a take was refused
    }

    /** Records the entries a lane holds now (the events of the types nothing names are dropped by {@link #record}). */
    private void seed(String name, Space lane) {
        try {
            for (Space.Entry<Object> e : lane.readAllEntries(Template.of(Object.class), 5000)) {
                record(Event.of(e, Event.Kind.WRITTEN, clock.instant()), e.entryId().value());
            }
        } catch (RuntimeException e) {
            warn("lane " + name + " cannot be read: " + e);
        }
    }

    /**
     * Brings the keys' past up to the types named now (FIT 2026-11-08): when a version or an interest names a type the
     * lanes were not read for, every lane is read again (an event already held is not recorded twice), then the takes
     * kept for a later version are replayed.
     */
    private void catchUp() {
        Set<String> named = new LinkedHashSet<>(interests.keySet());
        for (Version v : versions.values()) {
            for (Constraint c : v.constraints()) {
                named.add(Event.simpleName(c.a()));
                if (!c.b().isBlank()) {
                    named.add(Event.simpleName(c.b()));
                }
            }
        }
        if (!seededTypes.containsAll(named)) {
            seededTypes.addAll(named);
            lanes.forEach(this::seed);
        }
        List<Event> replay = new ArrayList<>(pending);
        pending.clear();
        for (Event e : replay) {
            record(e, e.entryId());
        }
    }

    /**
     * The gate's due work for its owner's loop, on the gate's clock ({@code DueWork.Wall}): every {@link #RENEW_EVERY}
     * it renews each subscription, and makes again, with a catch-up, one whose lease ran out while nothing renewed it (a
     * machine asleep past the hour). Returns the next due time; asked early it does nothing (DW-1).
     */
    public synchronized long renewDue(long nowMillis) {
        if (closed) {
            return Long.MAX_VALUE;
        }
        if (nextRenewMillis == Long.MIN_VALUE) {
            nextRenewMillis = nowMillis + RENEW_EVERY.toMillis();
        } else if (nowMillis >= nextRenewMillis) {
            renew(nowMillis);
            nextRenewMillis = nowMillis + RENEW_EVERY.toMillis();
        }
        return nextRenewMillis;
    }

    /** Keeps the subscriptions alive now; {@link #renewDue} calls it on schedule. */
    public synchronized void renew() {
        renew(clock.millis());
    }

    private void renew(long nowMillis) {
        for (Held h : subscriptions) {
            if (nowMillis < h.expiresMillis) {
                try {
                    h.current.renew(SUBSCRIPTION);
                    h.expiresMillis = nowMillis + SUBSCRIPTION.toMillis();
                    continue;
                } catch (RuntimeException e) {
                    // the space no longer holds it: made again below
                }
            }
            try {
                h.current.close();
            } catch (RuntimeException ignored) {
                // it lapsed already
            }
            try {
                h.current = h.make.get();
                h.expiresMillis = nowMillis + SUBSCRIPTION.toMillis();
                LOG.log(System.Logger.Level.INFO, () -> "constraint gate " + by + ": the subscription to " + h.what
                        + " had lapsed (nothing renewed it for an hour); subscribed again and caught up");
                h.catchUp.run();
            } catch (RuntimeException e) {
                warn("the subscription to " + h.what + " could not be made again: " + e);
            }
        }
    }

    private void onLane(SpaceEvent<Object> ev) {
        // A completion counts as the take it ends (RBE regression probe P9, 2026-11-14): a member that joins after an
        // entry was taken and completed learns it already completed, so it hears COMPLETED and never WRITTEN or TAKEN.
        // Ignoring it left that gate without the entry, and a precedence's B behind a consumed A was refused there
        // while every member that watched it live admitted it. Where the TAKEN was heard, this is the same event again
        // and is not recorded twice.
        Event.Kind kind = switch (ev.kind()) {
            case WRITTEN, REAPPEARED -> Event.Kind.WRITTEN;
            case TAKEN, COMPLETED -> Event.Kind.CLAIMED;
            default -> null;
        };
        if (kind == null) {
            return;
        }
        Instant now = clock.instant();
        Event e;
        if (ev.details() != null) {
            e = Event.of(ev.details(), kind, now);
        } else {
            // a local space's event carries no view: the value, the id, and the tags are enough
            String wire = ev.entry() == null ? "" : ev.entry().getClass().getName();
            e = Event.of(wire, ev.entryId().value(), now, ev.entry(), ev.tags(), kind);
        }
        if (kind == Event.Kind.CLAIMED && ev.details() != null) {
            // an entry taken before this member heard it written (a flow step that took a card's result at once, 2026-11-26,
            // srad/cards.md §3.20): its WRITTEN first, at the entry's issue stamp, so this gate holds the history a gate that
            // watched it live holds, and a reaction to the write fires here too; a WRITTEN heard already is not recorded twice
            record(Event.of(ev.details(), Event.Kind.WRITTEN, now), ev.entryId().value());
        }
        if (ev.kind() == SpaceEvent.Kind.TAKEN) {
            // a take is stamped when it is heard; a completion heard alone keeps its entry's issue stamp, the one place
            // in issue order a gate that watched the entry live would have its WRITTEN
            e = new Event(e.type(), e.wireType(), e.entryId(), now, e.fields(), e.tags(), kind);
        }
        record(e, ev.entryId().value());
        signalChange(); // a lane's event can enable a claim a take was refused (EL-W-07)
    }

    /** A watcher's interest beyond the constraints (a rule agent's reactions and goals): a type and its key spec. */
    public synchronized void interest(String type, String key) {
        interests.put(Event.simpleName(type), key == null || key.isBlank() ? "field:claimId" : key);
        catchUp();
    }

    private final Map<String, String> interests = new LinkedHashMap<>();

    private boolean named(String type) {
        if (interests.containsKey(type)) {
            return true;
        }
        for (Version v : versions.values()) {
            if (v.names(type)) {
                return true;
            }
        }
        return false;
    }

    private synchronized void record(Event e, String entryId) {
        Set<String> keySpecs = new LinkedHashSet<>();
        for (Version v : versions.values()) {
            if (v.names(e.type())) {
                v.constraints().forEach(c -> keySpecs.add(c.key()));
            }
        }
        if (interests.containsKey(e.type())) {
            keySpecs.add(interests.get(e.type()));
        }
        for (String spec : keySpecs) {
            String key = e.keyValue(spec);
            if (key == null) {
                continue;
            }
            List<Event> list = eventsByKey.computeIfAbsent(key, k -> new ArrayList<>());
            boolean dup = list.stream().anyMatch(x -> x.entryId().equals(entryId) && x.kind() == e.kind());
            if (!dup) {
                list.add(e);
            }
        }
        while (eventsByKey.size() > cacheKeys) {
            eventsByKey.remove(eventsByKey.keySet().iterator().next());
        }
        // a take of a type nothing names yet is kept for a later version or interest (bounded); a write is read again
        // from its lane when its type is named (FIT 2026-11-08)
        if (e.kind() == Event.Kind.CLAIMED && !named(e.type())) {
            pending.add(e);
            if (pending.size() > cacheKeys) {
                pending.removeFirst();
            }
        }
    }

    /** Re-reads the versions (FR-7): the newest complete one per book, from permitted issuers only (SR-1). */
    public synchronized void reload() {
        if (closed) {
            return;
        }
        try {
            Map<String, Vocabulary> vocabularies = new LinkedHashMap<>();
            for (Space.Entry<Vocabulary> e : constraints.readAllEntries(Template.of(Vocabulary.class), 500)) {
                if (!permitted(e.issuer())) {
                    continue;
                }
                Vocabulary v = e.value();
                Vocabulary current = vocabularies.get(v.book());
                if (current == null || v.version() > current.version()) {
                    vocabularies.put(v.book(), v);
                }
            }
            Map<String, List<Constraint>> byHash = new LinkedHashMap<>();
            for (Space.Entry<Constraint> e : constraints.readAllEntries(Template.of(Constraint.class), 2000)) {
                if (permitted(e.issuer())) {
                    String hash = e.tags().getOrDefault(RuleTags.CHARTER_VERSION, "");
                    byHash.computeIfAbsent(hash, h -> new ArrayList<>()).add(e.value());
                }
            }
            Map<String, Version> loaded = new LinkedHashMap<>();
            vocabularies.forEach((book, v) -> {
                List<Constraint> cs = byHash.getOrDefault(v.hash(), List.of()).stream()
                        .filter(c -> c.book().equals(book) && c.version() == v.version()).toList();
                loaded.put(book, new Version(v, cs));
            });
            boolean changed = !versions.equals(loaded);
            versions.clear();
            versions.putAll(loaded);
            catchUp();
            if (changed) {
                for (Runnable listener : reloadListeners) {
                    try {
                        listener.run();
                    } catch (RuntimeException e) {
                        warn("a reload listener failed: " + e);
                    }
                }
            }
        } catch (RuntimeException e) {
            warn("cannot read constraints: " + e);
        }
        // every reload follows a change to the constraints space: a version, and also a jury decision, which the
        // judgement reads there and which leaves the versions as they were (EL-W-07)
        signalChange();
    }

    private boolean permitted(AgentId issuer) {
        if (authorizer == null || issuer == null) {
            return true;
        }
        try {
            return authorizer.permits(issuer, Authorizer.Operation.SPACE_WRITE, scope);
        } catch (RuntimeException e) {
            return false;
        }
    }

    private final java.util.List<Runnable> reloadListeners = new java.util.concurrent.CopyOnWriteArrayList<>();

    /**
     * Runs a listener whenever a reload changes the loaded versions (idle-loop item 2): a binder whose takes wait long
     * while no rule is loaded looks again at once when rules arrive. The listener runs on the reloading thread and must
     * be quick.
     *
     * @param listener the listener
     */
    public void onReload(Runnable listener) {
        reloadListeners.add(java.util.Objects.requireNonNull(listener, "listener"));
    }

    /**
     * Registers a listener run after every change that can move a claim judgement (srad/agentspaces-event-loop.md
     * EL-W-07): an event of a watched lane, a lane watched, and a reload (a version, or a jury decision written to the
     * constraints space). A gated take waits on this and on its own space's changes, up to {@link #nextClaimDue()},
     * instead of looking on a timer. The listener runs on the thread that made the change, possibly under this gate's
     * lock, so it must only wake (a {@code ChangeSignal}): it must not block and must not call back into the gate.
     *
     * @param listener the listener
     * @return a handle that removes it
     */
    public AutoCloseable onChange(Runnable listener) {
        Runnable l = Objects.requireNonNull(listener, "listener");
        changeListeners.add(l);
        return () -> changeListeners.remove(l);
    }

    private void signalChange() {
        for (Runnable l : changeListeners) {
            try {
                l.run();
            } catch (RuntimeException e) {
                warn("a change listener failed: " + e);
            }
        }
    }

    /**
     * When a claim judgement can next change with no event at all, or empty for never (srad/agentspaces-event-loop.md
     * EL-W-07: a gated take waits for a change or this, under the one backstop). No claim judgement moves with time
     * alone today: a precedence, a not-coexistence and a cardinality read only the key's events, a response refuses
     * nothing (it reports an absence), a jury decision arrives as a write to the constraints space, and the
     * vocabulary's conditions ({@code older than}, {@code within}) are reported in the marking, not enforced at a
     * claim. Each of those inputs signals {@link #onChange}. A template whose refusal moved with time would report its
     * next flip here.
     *
     * @return the next instant a claim judgement changes by itself, or empty
     */
    public java.util.Optional<Instant> nextClaimDue() {
        return java.util.Optional.empty();
    }

    /**
     * How many claim judgements ({@link #beforeClaim}) this gate made: a gated take that waits on changes makes one
     * per look, so an idle one makes a few a minute, not one a second.
     *
     * @return the count
     */
    public long claimJudgements() {
        return claimJudgements.get();
    }

    public Collection<Version> loaded() {
        return List.copyOf(versions.values());
    }

    /** The keys the gate holds events for. */
    public synchronized Set<String> keys() {
        return new LinkedHashSet<>(eventsByKey.keySet());
    }

    /** The events the gate holds for a key. */
    public synchronized List<Event> events(String key) {
        return List.copyOf(eventsByKey.getOrDefault(key, List.of()));
    }

    /** How many events the gate holds, every key's and those it keeps for a type nothing names yet (FIT 2026-11-08 lifecycle tests). */
    synchronized int heldEvents() {
        int n = 0;
        for (List<Event> list : eventsByKey.values()) {
            n += list.size();
        }
        return n + pending.size();
    }

    /** The marking of a key under one loaded version, from the events the gate holds (for a console or a test). */
    public synchronized Marking marking(String book, String key) {
        Version v = versions.get(book);
        return v == null ? null : MarkingEngine.mark(v, key, events(key), clock.instant(), decisions(book, key));
    }

    private List<JuryDecision> decisions(String book, String key) {
        try {
            return constraints.readAll(Template.of(JuryDecision.class), 500).stream()
                    .filter(d -> d.book().equals(book) && d.key().equals(key)).toList();
        } catch (RuntimeException e) {
            return List.of();
        }
    }

    /** The template narrowed to the candidate's key, so the take that follows the look claims the same key. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public Template<?> narrow(Template<?> template, Space.Entry<?> candidate) {
        Event e = Event.of(candidate, Event.Kind.CLAIMED, clock.instant());
        for (Version v : versions.values()) {
            for (Constraint c : v.constraints()) {
                if (!c.gated() || c.key().isBlank()) {
                    continue;
                }
                String simple = e.type();
                if (!Event.simpleName(c.a()).equals(simple) && !Event.simpleName(c.b()).equals(simple)) {
                    continue;
                }
                String value = e.keyValue(c.key());
                if (value == null) {
                    continue;
                }
                if (c.key().startsWith("tag:")) {
                    return ((Template) template).whereTag(c.key().substring(4), ai.badmonkey.agentspaces.api.space.Matchers.eq(value));
                }
                String field = c.key().startsWith("field:") ? c.key().substring(6) : c.key();
                try {
                    return ((Template) template).where(field, ai.badmonkey.agentspaces.api.space.Matchers.eq(value));
                } catch (RuntimeException ex) {
                    return template; // the field is a tag on this entry: the plain template stands
                }
            }
        }
        return template;
    }

    /** May this entry be claimed (FR-8)? */
    public Decision beforeClaim(Space.Entry<?> candidate) {
        claimJudgements.incrementAndGet();
        if (candidate == null) {
            return Decision.ADMIT;
        }
        Event e;
        RuntimeException failure = null;
        try {
            e = Event.of(candidate, Event.Kind.CLAIMED, clock.instant());
        } catch (RuntimeException ex) {
            e = null;
            failure = ex;
        }
        return judge(e, failure, candidate.type(), candidate.entryId().value(), ConstraintViolated.CLAIM, true);
    }

    /**
     * May this taken entry be kept (D10, srad/springai-callback-updates.md §10.6)? The same judgement as
     * {@link #beforeClaim}, for an entry already taken: a take narrowed to an admitted candidate's key can claim another
     * entry under that key, and the binder judges what it actually got before acting on it.
     *
     * @param entry    the taken value
     * @param wireType the type the registry names it, or null for the class name
     * @param entryId  the taken entry's id
     * @param tags     its tags, or null
     * @return the decision
     */
    public Decision beforeClaim(Object entry, String wireType, String entryId, Map<String, String> tags) {
        claimJudgements.incrementAndGet();
        if (entry == null) {
            return Decision.ADMIT;
        }
        String wire = wireType == null ? entry.getClass().getName() : wireType;
        Event e;
        RuntimeException failure = null;
        try {
            e = Event.of(wire, entryId == null ? "" : entryId, clock.instant(), entry, tags == null ? Map.of() : tags, Event.Kind.CLAIMED);
        } catch (RuntimeException ex) {
            e = null;
            failure = ex;
        }
        return judge(e, failure, wire, entryId == null ? "" : entryId, ConstraintViolated.CLAIM, true);
    }

    /** May this result be written (FR-8)? {@code wireType} is the type the registry names it, or null for the class name. */
    public Decision beforeResult(Object result, String wireType, Map<String, String> tags) {
        if (result == null) {
            return Decision.ADMIT;
        }
        String wire = wireType == null ? result.getClass().getName() : wireType;
        Event e;
        RuntimeException failure = null;
        try {
            e = Event.of(result, wire, tags, clock.instant(), Event.Kind.WRITTEN);
        } catch (RuntimeException ex) {
            e = null;
            failure = ex;
        }
        return judge(e, failure, wire, "", ConstraintViolated.RESULT, true);
    }

    /**
     * Would the gate admit this entry now (SCU-R-02)? The same judgement as {@link #beforeResult} ({@code kind}
     * {@code WRITTEN}) or {@link #beforeClaim} ({@code kind} {@code CLAIMED}), from the events the gate holds, but it
     * records no event, writes no {@link ConstraintViolated}, and logs nothing: a graph asks it before it acts, for
     * example whether a refund needs a person's approval ({@link Decision#APPROVAL_REQUIRED}).
     *
     * @param entry    the entry, or a draft of it
     * @param wireType the type the registry names it, or null for the class name
     * @param tags     its tags, or null
     * @param kind     {@code WRITTEN} to ask about a write, {@code CLAIMED} to ask about a claim
     * @return the decision the gate would give
     */
    public Decision check(Object entry, String wireType, Map<String, String> tags, Event.Kind kind) {
        dryChecks.incrementAndGet();
        if (entry == null) {
            return Decision.ADMIT;
        }
        String wire = wireType == null ? entry.getClass().getName() : wireType;
        Event.Kind k = kind == null ? Event.Kind.WRITTEN : kind;
        Event e;
        RuntimeException failure = null;
        try {
            e = Event.of(entry, wire, tags == null ? Map.of() : tags, clock.instant(), k);
        } catch (RuntimeException ex) {
            e = null;
            failure = ex;
        }
        return judge(e, failure, wire, "", k == Event.Kind.CLAIMED ? ConstraintViolated.CLAIM : ConstraintViolated.RESULT, false);
    }

    /**
     * Requires a book for some types on this peer (SCU-R-01): for each of {@code types} (wire or simple names) the gate
     * refuses while no loaded version of {@code book} names the type, and when judging the type throws, instead of
     * admitting. Calling it again for a book replaces that book's types; an empty list stops requiring it. A book
     * whose version names none of its required types (its rules for them not yet replicated, or removed by its author)
     * counts as missing for them, so the operator's list is the one source of what must be judged.
     *
     * @param book  the book
     * @param types the types the book must judge here
     * @return this gate
     */
    public ConstraintGate require(String book, Collection<String> types) {
        Objects.requireNonNull(book, "book");
        Set<String> simple = new LinkedHashSet<>();
        if (types != null) {
            for (String t : types) {
                // a binder may hand {@code a,b} over as one element: each comma-separated name counts
                for (String one : t == null ? new String[0] : t.split(",")) {
                    if (!one.isBlank()) {
                        simple.add(Event.simpleName(one.trim()));
                    }
                }
            }
        }
        synchronized (this) {
            if (simple.isEmpty()) {
                required.remove(book);
            } else {
                required.put(book, Set.copyOf(simple));
            }
        }
        signalChange(); // a take waiting on a book no longer required may proceed
        return this;
    }

    /**
     * Installs the verifier of bound approvals (SCU-R-04). Without one, a B under a unit that names a desk is refused
     * {@link Decision#APPROVAL_REQUIRED}.
     *
     * @param verifier the verifier, or null to remove it
     * @return this gate
     */
    public ConstraintGate approvals(ApprovalVerifier verifier) {
        this.approvals = verifier;
        signalChange();
        return this;
    }

    /** The verifier of bound approvals, or null when none is installed. */
    public ApprovalVerifier approvalVerifier() {
        return approvals;
    }

    /**
     * Installs where roles come from (srad/springai-callback-updates.md §10.16): the group's warrants, as the roles an
     * agent holds now. A B under a unit whose approver is a role this peer holds is admitted with no approval, because
     * the authorized user performs it (SCU-R-08); role approvals are judged by whether their decider holds the role
     * (SCU-R-09). A function that answers empty, or none installed, proves no role (SCU-R-10).
     *
     * @param roles the roles an agent holds, empty when the group cannot prove roles (no warrants)
     * @param self  the agent this peer writes as
     * @return this gate
     */
    public ConstraintGate roles(Function<AgentId, Optional<Set<String>>> roles, AgentId self) {
        this.roles = roles;
        this.self = self;
        signalChange();
        return this;
    }

    /** The roles an agent holds now, or empty when this gate can prove no roles (the group has no warrants). */
    public Optional<Set<String>> rolesOf(AgentId agent) {
        Function<AgentId, Optional<Set<String>>> r = roles;
        if (r == null || agent == null) {
            return Optional.empty();
        }
        try {
            Optional<Set<String>> held = r.apply(agent);
            return held == null ? Optional.empty() : held;
        } catch (RuntimeException e) {
            warn("cannot read the roles of " + agent + ": " + e);
            return Optional.empty();
        }
    }

    /** The space this gate reads its rule books from, where role approvals are written too (D13). */
    public Space space() {
        return constraints;
    }

    /** The books this peer requires, each with the simple names of its types. */
    public Map<String, Set<String>> required() {
        return Map.copyOf(required);
    }

    /**
     * The refusals this gate made, by {@code book/kind} ({@code -/kind} for one no book made), dry checks excluded
     * (SCU-R-06).
     *
     * @return the counts
     */
    public Map<String, Long> refusalCounts() {
        Map<String, Long> out = new java.util.TreeMap<>();
        refusals.forEach((k, v) -> out.put(k, v.get()));
        return out;
    }

    /** How many dry checks ({@link #check}) this gate answered. */
    public long dryChecks() {
        return dryChecks.get();
    }

    /**
     * One judgement: a required book that is missing refuses first; then the gate fails open (no version loaded, or the
     * event could not be read, or judging threw) unless a required book covers the type, when it fails closed.
     */
    private synchronized Decision judge(Event e, RuntimeException failure, String wire, String entryId, String eventKind,
                                        boolean record) {
        String simple = e != null ? e.type() : Event.simpleName(wire);
        String coveredBy = coveringBook(simple);
        if (coveredBy != null) {
            Version v = versions.get(coveredBy);
            if (v == null || !v.names(simple)) {
                String reason = "rule book " + coveredBy + " is required for " + simple + " and is not loaded";
                if (record) {
                    warn(reason);
                }
                return counted(coveredBy, Decision.refuse(Decision.BOOK_MISSING, "", "", reason), record);
            }
        }
        if (e == null) {
            return failed(coveredBy, eventKind, failure, record);
        }
        if (versions.isEmpty()) {
            return Decision.ADMIT;
        }
        try {
            return decide(e, entryId, eventKind, record);
        } catch (RuntimeException ex) {
            return failed(coveredBy, eventKind, ex, record);
        }
    }

    private Decision failed(String coveredBy, String eventKind, RuntimeException failure, boolean record) {
        if (coveredBy == null) {
            if (record) {
                warn("gate failed open before a " + eventKind + ": " + failure);
            }
            return Decision.ADMIT;
        }
        String reason = "judging under required book " + coveredBy + " failed: " + failure;
        if (record) {
            warn(reason);
        }
        return counted(coveredBy, Decision.refuse(Decision.RULE_ERROR, "", "", reason), record);
    }

    /** The first required book that covers a type, or null. */
    private String coveringBook(String simple) {
        for (Map.Entry<String, Set<String>> r : required.entrySet()) {
            if (r.getValue().contains(simple)) {
                return r.getKey();
            }
        }
        return null;
    }

    private Decision counted(String book, Decision d, boolean record) {
        if (record && !d.admitted()) {
            String b = book == null || book.isBlank() ? "-" : book;
            refusals.computeIfAbsent(b + "/" + d.kind(), k -> new java.util.concurrent.atomic.AtomicLong()).incrementAndGet();
            for (java.util.function.BiConsumer<String, Decision> l : refusalListeners) {
                try {
                    l.accept(b, d);
                } catch (RuntimeException e) {
                    warn("a refusal listener failed: " + e);
                }
            }
        }
        return d;
    }

    private final List<java.util.function.BiConsumer<String, Decision>> refusalListeners = new java.util.concurrent.CopyOnWriteArrayList<>();

    /**
     * Runs a listener on every refusal the gate makes (dry checks excluded) with its book ({@code -} for none), for meters
     * (srad/springai-callback-updates.md SCU-R-06). It runs on the judging thread, under the gate's lock: it must be quick.
     *
     * @param listener the listener
     * @return a handle that removes it
     */
    public AutoCloseable onRefusal(java.util.function.BiConsumer<String, Decision> listener) {
        java.util.function.BiConsumer<String, Decision> l = Objects.requireNonNull(listener, "listener");
        refusalListeners.add(l);
        return () -> refusalListeners.remove(l);
    }

    /** A bound approval to use up once every unit has admitted the entry (review finding 4, 2026-12-10). */
    private record PendingUse(Version v, Constraint c, String desk, String approval, String hash) {
    }

    private synchronized Decision decide(Event e, String entryId, String eventKind, boolean record) {
        List<PendingUse> uses = new ArrayList<>();
        for (Version v : versions.values()) {
            if (!v.names(e.type())) {
                continue;
            }
            for (Constraint c : v.constraints()) {
                // a unit that names a desk says a person decides: judged whatever its enforcement list (finding 11)
                if (!c.gated() && !c.bound()) {
                    continue;
                }
                String simple = e.type();
                // the unit judges this entry only when it is the unit's A or B under the unit's guard
                boolean isA = Guards.matches(e, c.a(), Guards.parse(c.aGuard()));
                boolean isB = !c.b().isBlank() && Guards.matches(e, c.b(), Guards.parse(c.bGuard()));
                if (!isA && !isB) {
                    continue;
                }
                if (isB && c.bound()) {
                    if (!ConstraintViolated.RESULT.equals(eventKind)) {
                        // D9 (owner 2026-12-10): a bound approval is judged and used where its entry is written; a
                        // claim of the written entry is not judged again (who may write a B at all is warrants' job,
                        // AS-132), so a pipeline that takes the approved entry downstream is not refused
                        continue;
                    }
                    // a desk decides this B, entry by entry: A entries on the key do not admit it (SCU-R-04). Checked
                    // here; used up only after every unit admits, so a later refusal does not burn the approval
                    Decision d = bound(v, c, e, entryId, eventKind, record, false);
                    if (!d.admitted()) {
                        return d;
                    }
                    if (record && ConstraintViolated.RESULT.equals(eventKind)) {
                        uses.add(new PendingUse(v, c, c.desk(), ApprovalBinding.approvalOf(e), ApprovalBinding.hash(e.type(), e.fields())));
                    }
                    continue;
                }
                String key = e.keyValue(c.key());
                if (key == null) {
                    continue; // the entry names no key the gate can read: admitted (FR-9)
                }
                Version single = new Version(v.vocabulary(), List.of(c));
                Marking m = MarkingEngine.mark(single, key, events(key), clock.instant(), decisions(v.book(), key));
                if (!m.allows(simple)) {
                    String reason = m.explain(simple);
                    if (record) {
                        refuse(v, c, key, entryId, eventKind);
                    }
                    // a refusal a person's approval would lift says so (SCU-R-03); phase 2 adds the approval itself
                    String kind = isB && c.approvable() ? Decision.APPROVAL_REQUIRED : Decision.RULE;
                    return counted(v.book(), Decision.refuse(kind, c.unit(), key,
                            reason.isBlank() ? simple + " is not enabled" : reason), record);
                }
            }
        }
        // every unit admitted: use each approval up once (two bound units naming one approval use it once)
        Set<String> used = new LinkedHashSet<>();
        for (PendingUse u : uses) {
            if (!used.add(u.desk() + "|" + u.approval())) {
                continue;
            }
            Decision d = bound(u.v(), u.c(), e, entryId, eventKind, record, true);
            if (!d.admitted()) {
                return d;
            }
        }
        return Decision.ADMIT;
    }

    /**
     * A B under a unit that names a desk (SCU-R-04): admitted only when it carries an approval the verifier accepts for
     * this entry's hash. A result being written uses the approval up; a claim and a dry check do not. This always fails
     * closed: a unit that names a desk says a person decides, so a missing verifier, a missing approval or a verifier
     * that throws refuses.
     */
    private Decision bound(Version v, Constraint c, Event e, String entryId, String eventKind, boolean record, boolean consume) {
        String key = Objects.requireNonNullElse(e.keyValue(c.key()), "");
        String role = Constraint.roleOf(c.desk());
        // SCU-R-08: an entry this peer writes, under a unit whose approver is a role it holds, is the authorized user
        // performing the action: no approval. Only a real write (record); a dry check cannot know who will write
        Optional<Set<String>> mine = role.isEmpty() ? Optional.empty() : rolesOf(self);
        if (record && mine.isPresent() && mine.get().contains(role)) {
            return Decision.ADMIT;
        }
        String id = ApprovalBinding.approvalOf(e);
        String kind;
        String reason;
        ApprovalVerifier verifier = approvals;
        if (id.isEmpty()) {
            kind = Decision.APPROVAL_REQUIRED;
            reason = role.isEmpty()
                    ? e.type() + " needs an approval of " + c.desk() + " bound to it: ask the desk for this entry and carry "
                    + ApprovalBinding.FIELD + "=<the ask's invocation id>"
                    : e.type() + " needs a holder of role " + role + ": one writes it, or approves this entry and it carries "
                    + ApprovalBinding.FIELD + "=<the approval's id>"
                    + (roles == null || rolesOf(self).isEmpty() ? " (this group has no warrants to prove the role)" : "");
        } else if (verifier == null) {
            kind = Decision.APPROVAL_REQUIRED;
            reason = "no approval verifier on this peer for " + c.desk();
        } else {
            ApprovalVerifier.Result r;
            try {
                r = verifier.verify(c.desk(), id, ApprovalBinding.hash(e.type(), e.fields()), consume);
            } catch (RuntimeException ex) {
                r = new ApprovalVerifier.Result(ApprovalVerifier.Outcome.PENDING, "the approval could not be checked: " + ex);
            }
            if (r.accepted()) {
                return Decision.ADMIT;
            }
            kind = switch (r.outcome()) {
                case MISMATCH -> Decision.APPROVAL_MISMATCH;
                case USED -> Decision.APPROVAL_USED;
                default -> Decision.APPROVAL_REQUIRED;
            };
            reason = r.reason().isEmpty() ? r.outcome().name().toLowerCase(java.util.Locale.ROOT) : r.reason();
        }
        if (record) {
            refuse(v, c, key, entryId, eventKind);
        }
        return counted(v.book(), new Decision(false, c.unit(), key, reason, kind, c.desk()), record);
    }

    private void refuse(Version v, Constraint c, String key, String entryId, String eventKind) {
        String mark = c.unit() + "|" + key + "|" + entryId + "|" + eventKind;
        if (!violated.add(mark)) {
            return;
        }
        if (violated.size() > cacheKeys) {
            violated.remove(violated.iterator().next());
        }
        LOG.log(System.Logger.Level.INFO, "constraint {0} of {1} refuses {2} for key {3}", c.unit(), v.book(), eventKind, key);
        try {
            constraints.write(new ConstraintViolated(ConstraintViolated.VERSION, v.book(), v.vocabulary().version(), c.unit(), key,
                    clock.instant(), by, eventKind), Lease.of(VIOLATION_LEASE), c.tags(v.hash()));
        } catch (RuntimeException e) {
            warn("cannot write the violation: " + e);
        }
    }

    private void warn(String message) {
        long now = clock.millis();
        if (now - lastWarn > 10_000) {
            lastWarn = now;
            LOG.log(System.Logger.Level.WARNING, "constraint gate: {0} (admitting)", message);
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        subscriptions.forEach(h -> {
            try {
                h.current.close();
            } catch (RuntimeException ignored) {
                // closing
            }
        });
        subscriptions.clear();
    }
}
