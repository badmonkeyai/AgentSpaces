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
package ai.badmonkey.agentspaces.space.replicated;

import ai.badmonkey.agentspaces.api.observation.AgentSpacesInstrumentation;
import ai.badmonkey.agentspaces.api.space.ReplicaState;
import ai.badmonkey.agentspaces.api.space.ReplicaStatus;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.common.time.ChangeSignal;
import ai.badmonkey.agentspaces.common.time.TimeSource;
import ai.badmonkey.agentspaces.common.time.Waits;
import ai.badmonkey.agentspaces.peering.gossip.ReconcilableState;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.CaughtUpSettings;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.StandingHints;
import io.micrometer.observation.Observation;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

/**
 * One replica's caught-up state (SPEC §7.3, srad/replica-caught-up.md §3, §4): the {@link CatchUpRule} fed by the
 * bus's evidence and the space's own participant, with the listeners, the wait, the log line, and the observation of
 * each transition.
 *
 * <p>Threads: evidence arrives on the bus's threads and the view and the deadlines on the space's participant. Each
 * goes through the rule under this object's monitor, which nothing else takes, so the space's own lock is never held
 * here. A transition updates the state at once, under the monitor, and is published after it: one publisher at a time,
 * in order, with no space lock held, so a listener may call back into the space.
 */
final class CatchUp {

    private static final System.Logger LOG = System.getLogger(ReplicatedSpace.class.getName());
    /** The observation each transition makes: a span, and a timer whose count is the transitions by reason. */
    static final String OBSERVATION = "agentspaces.space.catch_up";

    private final String space;
    /** Null for a local space, whose state never moves. */
    private final GroupRuntime runtime;
    private final InstantSource clock;
    private final TimeSource waits;
    private final PeerId self;
    private final Supplier<AgentSpacesInstrumentation> instrumentation;
    private final IntSupplier entries;
    private final Runnable wakeDue;
    private final CaughtUpSettings settings;
    private final ChangeSignal signal;

    // Under this object's monitor.
    private final CatchUpRule<PeerId> rule;
    private final ArrayDeque<Published> pending = new ArrayDeque<>();
    private final List<Once> once = new ArrayList<>();
    private long viewVersion = Long.MIN_VALUE;
    /** The last transition's detail; "opened" before the first. */
    private String detail = "opened";

    private final List<Consumer<ReplicaState>> stateListeners = new CopyOnWriteArrayList<>();
    private final Object publishing = new Object();
    private volatile ReplicaState state;
    /** Whether the last turn to {@code CAUGHT_UP} was by the fallback; cleared by a re-arm (§22.1). */
    private volatile boolean byFallback;
    private volatile ReplicaStatus status;
    private volatile boolean imported;

    /** A transition and the one-shot listeners it runs, taken from the list as the state turned. */
    private record Published(CatchUpRule.Transition<PeerId> transition, List<Once> once, ReplicaStatus status) {
    }

    /** A one-shot listener and whether it ran or was removed. */
    private static final class Once {
        final Runnable listener;
        final AtomicBoolean done = new AtomicBoolean();

        Once(Runnable listener) {
            this.listener = listener;
        }
    }

    private CatchUp(String space, GroupRuntime runtime, InstantSource clock, CaughtUpSettings settings,
                    Supplier<AgentSpacesInstrumentation> instrumentation, IntSupplier entries, Runnable wakeDue) {
        this.space = space;
        this.runtime = runtime;
        this.clock = clock;
        this.waits = Waits.base(clock);
        this.self = runtime == null ? null : runtime.self();
        this.instrumentation = instrumentation;
        this.entries = entries;
        this.wakeDue = wakeDue;
        this.settings = settings;
        this.signal = new ChangeSignal(waits);
        long now = clock.millis();
        this.rule = runtime == null ? CatchUpRule.local()
                : CatchUpRule.replicated(settings.peers(), settings.alone().toMillis(), settings.ceiling().toMillis(),
                settings.rearmAfter().toMillis(), settings.preferKeeper(), now);
        this.state = rule.state();
        this.status = runtime == null ? ReplicaStatus.LOCAL : statusLocked("opened");
    }

    /** A local or writer-local space: caught up for good. */
    static CatchUp local(String space, InstantSource clock) {
        return new CatchUp(space, null, clock, CaughtUpSettings.DEFAULTS, () -> AgentSpacesInstrumentation.NOOP,
                () -> 0, () -> { });
    }

    /**
     * A replicated space's state, opened now: catching up, its view as the membership holds it.
     *
     * @param space           the space name
     * @param runtime         the group
     * @param clock           the space's clock
     * @param settings        the rule's bounds
     * @param instrumentation the space's current instrumentation
     * @param entries         the entries the replica holds, for the log line
     * @param wakeDue         wakes the space's participant, whose deadline this may have moved
     * @return the state
     */
    static CatchUp replicated(String space, GroupRuntime runtime, InstantSource clock, CaughtUpSettings settings,
                              Supplier<AgentSpacesInstrumentation> instrumentation, IntSupplier entries,
                              Runnable wakeDue) {
        CatchUp catchUp = new CatchUp(space, Objects.requireNonNull(runtime, "runtime"), clock, settings,
                instrumentation, entries, wakeDue);
        synchronized (catchUp) {
            catchUp.observeViewLocked(clock.millis());
        }
        catchUp.drain();
        return catchUp;
    }

    // ---- reads

    /** Whether the replica catches up now: the bus reads it on every probe and opening, so it is one volatile read. */
    boolean catching() {
        return state == ReplicaState.CATCHING_UP;
    }

    ReplicaState state() {
        return state;
    }

    /**
     * Whether the replica is caught up, but only by the fallback: its node lists the space in {@code space.catching}
     * and names it in {@code space.fallback}, so peers count its covers only in a fallback of their own (§22.1).
     */
    boolean caughtUpByFallback() {
        return byFallback && state == ReplicaState.CAUGHT_UP;
    }

    ReplicaStatus status() {
        if (state == ReplicaState.CATCHING_UP) {
            synchronized (this) {
                return statusLocked(detail);
            }
        }
        return status;
    }

    /** The node's settings as this space took them. */
    CaughtUpSettings settings() {
        return settings;
    }

    // ---- the evidence, from the bus

    void held(PeerId from) {
        if (!catching()) {
            return; // sticky: a caught-up replica pays nothing
        }
        synchronized (this) {
            long now = clock.millis();
            if (sync(from, now)) {
                enqueue(rule.held(from, now));
            }
        }
        drain();
    }

    void covered(PeerId from, ReconcilableState.Cover how) {
        if (!catching()) {
            return;
        }
        synchronized (this) {
            long now = clock.millis();
            if (sync(from, now)) {
                enqueue(rule.covered(from, how.name(), now));
            }
        }
        drain();
    }

    /** A durable import merged into the replica: no state change (srad/replica-caught-up.md §2.5), noted in the log. */
    void imported() {
        imported = true;
    }

    // ---- the view and the deadlines, from the space's participant

    /**
     * Reads the view when it moved, then the deadlines; answers the next deadline on the space's clock.
     *
     * @param nowMillis the space's clock
     * @return the next deadline, or {@link CatchUpRule#NEVER}
     */
    long run(long nowMillis) {
        if (runtime == null) {
            return CatchUpRule.NEVER;
        }
        long next;
        synchronized (this) {
            observeViewLocked(nowMillis);
            enqueue(rule.tick(nowMillis));
            next = rule.nextDeadline();
        }
        drain();
        return next;
    }

    // ---- listeners and the wait

    AutoCloseable onCaughtUp(Runnable listener) {
        Objects.requireNonNull(listener, "listener");
        Once entry = new Once(listener);
        synchronized (this) {
            if (state == ReplicaState.CATCHING_UP) {
                once.add(entry);
                return () -> {
                    entry.done.set(true);
                    synchronized (CatchUp.this) {
                        once.remove(entry);
                    }
                };
            }
        }
        run(entry); // caught up already: at once, on the caller's thread
        return () -> { };
    }

    AutoCloseable onState(Consumer<ReplicaState> listener) {
        Objects.requireNonNull(listener, "listener");
        stateListeners.add(listener);
        return () -> stateListeners.remove(listener);
    }

    boolean await(Duration max) throws InterruptedException {
        Objects.requireNonNull(max, "max");
        long deadline = Waits.deadline(waits, max);
        while (true) {
            long seen = signal.seen(); // before the look: a transition after it wakes the wait
            if (state == ReplicaState.CAUGHT_UP) {
                return true;
            }
            if (!signal.await(seen, deadline)) {
                return state == ReplicaState.CAUGHT_UP;
            }
        }
    }

    // ---- under the monitor

    /** Brings a member that sent evidence into the rule's view when the membership holds it. */
    private boolean sync(PeerId from, long now) {
        if (from == null || from.equals(self)) {
            return false;
        }
        standingLocked(from, now); // before the admission and the evidence, so neither counts a catching member
        if (!rule.inView(from)) {
            if (runtime.membership().member(from).isPresent()) {
                enqueue(rule.admit(from, runtime.isKeeper(from), now));
            }
        } else {
            enqueue(rule.keeper(from, runtime.isKeeper(from), now));
        }
        return true;
    }

    /** Tells the rule a member's standing hints for this space (srad/replica-caught-up.md §3.5, step 2). */
    private void standingLocked(PeerId member, long now) {
        StandingHints.Standing standing = runtime.standing(member, space);
        // a member caught up only by the fallback lists the space too: not trusted, as a catching one (§22.1)
        enqueue(rule.standing(member, standing.reports(), !standing.trusted(), now));
    }

    private void observeViewLocked(long now) {
        GroupMembership membership = runtime.membership();
        long version = membership.viewVersion();
        if (version != viewVersion) {
            viewVersion = version;
            Set<PeerId> members = new HashSet<>();
            for (GroupMembership.Member member : membership.allMembers()) {
                if (!member.id().equals(self)) {
                    members.add(member.id());
                }
            }
            for (PeerId gone : new ArrayList<>(rule.view())) {
                if (!members.contains(gone)) {
                    enqueue(rule.leave(gone, now));
                }
            }
            for (PeerId member : members) {
                if (!rule.inView(member)) {
                    standingLocked(member, now);
                    enqueue(rule.admit(member, runtime.isKeeper(member), now));
                }
            }
        }
        if (state == ReplicaState.CATCHING_UP) {
            for (PeerId member : new ArrayList<>(rule.view())) {
                standingLocked(member, now); // a card's standing hints move as its spaces turn
                enqueue(rule.keeper(member, runtime.isKeeper(member), now)); // a card's keeper hint may move
            }
        }
    }

    private void enqueue(CatchUpRule.Transition<PeerId> transition) {
        if (transition == null) {
            return;
        }
        byFallback = transition.state() == ReplicaState.CAUGHT_UP && transition.fallback();
        state = transition.state();
        List<Once> run = List.of();
        if (transition.state() == ReplicaState.CAUGHT_UP && !once.isEmpty()) {
            run = new ArrayList<>(once);
            once.clear();
        }
        detail = detail(transition);
        ReplicaStatus now = statusLocked(detail);
        status = now;
        pending.add(new Published(transition, run, now));
        signal.run(); // takes only the signal's own lock
    }

    private ReplicaStatus statusLocked(String detail) {
        String text = imported ? detail + "; imported" : detail;
        return new ReplicaStatus(rule.state(), rule.reason(), Instant.ofEpochMilli(rule.sinceMillis()),
                rule.covers(), rule.holdersNow(), text);
    }

    // ---- publishing, with no monitor of this object held

    private void drain() {
        if (pending.isEmpty()) { // a racy peek: a transition enqueued now is drained by its own thread
            return;
        }
        synchronized (publishing) {
            while (true) {
                Published next;
                synchronized (this) {
                    next = pending.poll();
                }
                if (next == null) {
                    return;
                }
                publish(next);
            }
        }
    }

    private void publish(Published published) {
        CatchUpRule.Transition<PeerId> t = published.transition();
        log(t);
        observe(t);
        if (t.rearm()) {
            runtime.wake(); // the catch-up pace: the node's anti-entropy leaves its idle stretch (§3.4)
        }
        runtime.catchUpMoved(); // the node's space.catching hint (§3.5), bounded to one change a second
        wakeDue.run();
        for (Once entry : published.once()) {
            run(entry);
        }
        for (Consumer<ReplicaState> listener : stateListeners) {
            try {
                listener.accept(t.state());
            } catch (RuntimeException e) {
                stateListeners.remove(listener);
                LOG.log(System.Logger.Level.WARNING, "space " + space + ": a replica-state listener threw; dropped", e);
            }
        }
    }

    private void run(Once entry) {
        if (!entry.done.compareAndSet(false, true)) {
            return;
        }
        try {
            entry.listener.run();
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "space " + space + ": a caught-up listener threw; dropped", e);
        }
    }

    private void log(CatchUpRule.Transition<PeerId> t) {
        String held = String.format(Locale.ROOT, "%,d entries held", entries.getAsInt());
        String from = imported ? ", imported from disk" : "";
        String took = seconds(t.tookMillis());
        switch (t.reason()) {
            case COVERED -> LOG.log(System.Logger.Level.INFO, "space " + space + " caught up in " + took
                    + " (covered by peer " + t.by().display() + " by " + kind(t.how()) + covers(t) + ", " + held
                    + from + (t.fallback() ? "; no holder that was itself caught up appeared in "
                    + seconds(settings.alone().toMillis()) + ", so the group counts as restarted" : "") + ")");
            case ALONE -> LOG.log(System.Logger.Level.INFO, "space " + space + " caught up in " + took
                    + " (no other holder heard in " + seconds(settings.alone().toMillis())
                    + "; this replica counts as the group's only one, " + held + from + ")");
            case CEILING -> LOG.log(System.Logger.Level.WARNING, "space " + space + " counts as caught up after "
                    + took + ", its ceiling, without the covers the rule asks (" + t.covers().size() + " of "
                    + settings.peers() + " covers, holders " + names(t.holders()) + ", " + held + from + ")");
            case PENDING -> LOG.log(System.Logger.Level.INFO, "space " + space + " is catching up again: the view was"
                    + " empty for " + seconds(t.emptyMillis()) + " and a member entered it");
            default -> { }
        }
    }

    private void observe(CatchUpRule.Transition<PeerId> t) {
        AgentSpacesInstrumentation observing = instrumentation.get();
        if (observing == null || observing == AgentSpacesInstrumentation.NOOP) {
            return;
        }
        try {
            observing.observe(() -> {
                Observation.Context context = new Observation.Context();
                context.setName(OBSERVATION);
                context.setContextualName("space.catch_up " + space);
                context.addLowCardinalityKeyValue(io.micrometer.common.KeyValue.of("space", space));
                context.addLowCardinalityKeyValue(io.micrometer.common.KeyValue.of("state", t.state().name()));
                context.addLowCardinalityKeyValue(io.micrometer.common.KeyValue.of("reason", t.reason().name()));
                context.addHighCardinalityKeyValue(io.micrometer.common.KeyValue.of("took.ms",
                        Long.toString(t.tookMillis())));
                context.addHighCardinalityKeyValue(io.micrometer.common.KeyValue.of("covers", names(t.covers())));
                context.addHighCardinalityKeyValue(io.micrometer.common.KeyValue.of("holders", names(t.holders())));
                return context;
            }, context -> null);
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.DEBUG, "space " + space + ": the catch-up observation failed", e);
        }
    }

    private static String detail(CatchUpRule.Transition<PeerId> t) {
        return switch (t.reason()) {
            case COVERED -> "covered by " + t.by().display() + " by " + kind(t.how())
                    + (t.fallback() ? " (group restart)" : "");
            case ALONE -> "no other holder in view";
            case CEILING -> "the ceiling passed";
            case PENDING -> "re-armed after an empty view of " + seconds(t.emptyMillis());
            case LOCAL -> "local";
        };
    }

    private static String covers(CatchUpRule.Transition<PeerId> t) {
        return t.covers().size() <= 1 ? "" : ", " + t.covers().size() + " covers";
    }

    private static String kind(String how) {
        if (how == null) {
            return "evidence";
        }
        return switch (how) {
            case "MATCHED" -> "a matching opening";
            case "PULLED" -> "pull";
            case "AUDITED" -> "audit";
            case "PROBED" -> "probe";
            default -> how.toLowerCase(Locale.ROOT);
        };
    }

    private static String names(Set<PeerId> peers) {
        List<String> out = new ArrayList<>();
        for (PeerId peer : peers) {
            out.add(peer.display());
        }
        return out.isEmpty() ? "none" : String.join(",", out);
    }

    private static String seconds(long millis) {
        if (millis >= 60_000 && millis % 60_000 == 0) {
            return (millis / 60_000) + " min";
        }
        return String.format(Locale.ROOT, "%.1f s", millis / 1000.0);
    }
}
