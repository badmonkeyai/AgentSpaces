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

import ai.badmonkey.agentspaces.api.space.ReplicaState;
import ai.badmonkey.agentspaces.api.space.ReplicaStatus.Reason;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * The caught-up rule of SPEC §7.3 (srad/replica-caught-up.md §2.5), as a pure function of the events a replica sees
 * and a clock reading: no thread, no clock and no I/O of its own, so every port mirrors it exactly and the conformance
 * traces in {@code tools/conformance/caughtup/} are its traces. The caller serialises the calls and passes the time of
 * each; each call returns the transition it made, or null.
 *
 * <p>The rule:
 * <ul>
 *   <li>A replicated space opens {@link ReplicaState#CATCHING_UP} (reason {@code PENDING}); a durable import does not
 *       change that. A local one is {@code CAUGHT_UP} (reason {@code LOCAL}) for good.</li>
 *   <li><b>Holder.</b> A member that named the space since the catch-up began (E2, E5) and is in view now.</li>
 *   <li><b>Cover.</b> E1, E3, E4, or E5 with an equal hash, from a member in view; one per member counts.</li>
 *   <li><b>COVERED</b> once {@code peers} distinct holders in view covered the replica and, when
 *       {@code preferKeeper} holds and a keeper holder is in view, one cover is a keeper's.</li>
 *   <li><b>ALONE</b> once no holder is in view and {@code alone} passed since the later of the catch-up's start and
 *       the last admission.</li>
 *   <li><b>CEILING</b> once {@code ceiling} (when not 0) passed since the catch-up's start.</li>
 *   <li>Sticky: evidence is ignored once caught up. A replica whose view was empty for at least {@code rearm}
 *       (when not 0) re-arms to {@code CATCHING_UP} when a member then enters it.</li>
 * </ul>
 * Silence never counts: a member that says nothing is neither a holder nor a cover. With fewer holders than
 * {@code peers}, only the ceiling ends a catch-up that has holders.
 *
 * <p>Standing (step 2, srad/replica-caught-up.md §3.5): a member's {@code space.standing} and {@code space.catching}
 * hints say whether it is itself still catching the space up.
 * <ul>
 *   <li>A member that reports no standing (an older node, a port without the hints) counts as above.</li>
 *   <li>A cover counts only from a member that was not catching up when it covered and has not said so since. A
 *       holder that is catching up is still a holder: it names the space, so it holds back {@code ALONE}.</li>
 *   <li>A member caught up only by the fallback lists the space too (its {@code space.fallback} hint says why), so
 *       its covers are not trusted either: they count only in a fallback of this replica's own (§22.1).</li>
 *   <li><b>The fallback.</b> When no holder in view is free of catching up (the whole group restarted) and
 *       {@code alone} has passed since the later of the catch-up's start and the last admission, covers from catching
 *       holders count again, the keeper's first by the keeper rule; but only covers received at or after that moment,
 *       the fallback's start, so a cover a holder gave before it had filled does not count (§22.1, run 111). Such a turn
 *       is {@code COVERED} with {@link Transition#fallback()} set. A holder free of catching up that appears ends the
 *       fallback, and an admission moves its start.</li>
 * </ul>
 *
 * @param <P> how a member is named: a {@code PeerId} in the space, a string in the traces
 */
final class CatchUpRule<P> {

    /** No deadline. */
    static final long NEVER = Long.MAX_VALUE;
    private static final long NONE = Long.MIN_VALUE;

    /**
     * One transition of the state.
     *
     * @param state       the state entered
     * @param reason      why
     * @param atMillis    when, the time of the event that made it
     * @param tookMillis  how long the catch-up lasted, for a turn to {@code CAUGHT_UP}; 0 for a re-arm
     * @param covers      the covering holders in view
     * @param holders     the holders in view
     * @param by          the member whose cover made a {@code COVERED} turn, else null
     * @param how         that cover's kind, else null
     * @param emptyMillis for a re-arm, how long the view had been empty; else 0
     * @param fallback    for a {@code COVERED} turn, whether it counted covers from catching holders because no holder
     *                    free of catching up appeared within the lone bound (the group restarted)
     * @param <P>         how a member is named
     */
    record Transition<P>(ReplicaState state, Reason reason, long atMillis, long tookMillis, Set<P> covers,
                         Set<P> holders, P by, String how, long emptyMillis, boolean fallback) {

        boolean rearm() {
            return state == ReplicaState.CATCHING_UP;
        }
    }

    private final int peers;
    private final long aloneMillis;
    private final long ceilingMillis;
    private final long rearmMillis;
    private final boolean preferKeeper;

    private ReplicaState state;
    private Reason reason;
    private long sinceMillis;
    /** When the current catch-up began: the opening, or the last re-arm. */
    private long startedMillis;
    private long lastAdmissionMillis;
    /** When the view last became empty, while it is; {@link #NONE} while it holds a member. */
    private long emptySinceMillis = NONE;
    /** The members in view, each with whether it is a keeper. */
    private final Map<P, Boolean> view = new LinkedHashMap<>();
    /** The members that named the space in the current catch-up. */
    private final Set<P> held = new LinkedHashSet<>();
    /** A member's latest cover: its kind and when it came. */
    private record Cover(String how, long atMillis) {
    }

    /**
     * The members that covered the replica in the current catch-up, in the order of their first covers, each with its
     * latest cover: the fallback counts only covers from its start on.
     */
    private final Map<P, Cover> covers = new LinkedHashMap<>();
    /** The covers taken from a member that was not catching up then and has not said so since (step 2). */
    private final Map<P, String> trusted = new LinkedHashMap<>();
    /** The members whose standing hints say they are still catching the space up (step 2). */
    private final Set<P> catching = new LinkedHashSet<>();
    /** Whether the last judgement counted catching holders' covers: none free of catching up within the bound. */
    private boolean fallback;
    /** The covers and holders as of the last turn to {@code CAUGHT_UP}. */
    private Set<P> coversAtTurn = Set.of();
    private Set<P> holdersAtTurn = Set.of();

    private CatchUpRule(int peers, long aloneMillis, long ceilingMillis, long rearmMillis, boolean preferKeeper,
                        ReplicaState state, Reason reason, long nowMillis) {
        if (peers < 1) {
            throw new IllegalArgumentException("peers must be at least 1: " + peers);
        }
        this.peers = peers;
        this.aloneMillis = aloneMillis;
        this.ceilingMillis = ceilingMillis;
        this.rearmMillis = rearmMillis;
        this.preferKeeper = preferKeeper;
        this.state = state;
        this.reason = reason;
        this.sinceMillis = nowMillis;
        this.startedMillis = nowMillis;
        this.lastAdmissionMillis = nowMillis;
        this.emptySinceMillis = nowMillis; // the view starts empty; the caller admits who is in it at the opening
    }

    /**
     * A replicated space's rule, opened now: {@code CATCHING_UP}, its deadlines armed.
     *
     * @param peers         the holders it takes covers from, at least 1
     * @param aloneMillis   the lone bound
     * @param ceilingMillis the ceiling, 0 for none
     * @param rearmMillis   the empty view that re-arms, 0 for never
     * @param preferKeeper  whether a keeper holder in view must cover
     * @param openMillis    the opening
     * @param <P>           how a member is named
     * @return the rule
     */
    static <P> CatchUpRule<P> replicated(int peers, long aloneMillis, long ceilingMillis, long rearmMillis,
                                         boolean preferKeeper, long openMillis) {
        return new CatchUpRule<>(peers, aloneMillis, ceilingMillis, rearmMillis, preferKeeper,
                ReplicaState.CATCHING_UP, Reason.PENDING, openMillis);
    }

    /**
     * A local space's rule: {@code CAUGHT_UP} for the reason {@code LOCAL}, for good.
     *
     * @param <P> how a member is named
     * @return the rule
     */
    static <P> CatchUpRule<P> local() {
        return new CatchUpRule<>(1, 0, 0, 0, false, ReplicaState.CAUGHT_UP, Reason.LOCAL, 0);
    }

    ReplicaState state() {
        return state;
    }

    Reason reason() {
        return reason;
    }

    long sinceMillis() {
        return sinceMillis;
    }

    /** The covering holders in view that count: now while catching up, else as of the last turn. */
    Set<P> covers() {
        if (state != ReplicaState.CATCHING_UP) {
            return coversAtTurn;
        }
        Set<P> holders = holders();
        return fallback ? covering(holders, fresh(fallbackStart())) : covering(standing(holders), trusted);
    }

    /** The holders in view: now while catching up, else as of the last turn. */
    Set<P> holdersNow() {
        return state == ReplicaState.CATCHING_UP ? holders() : holdersAtTurn;
    }

    /** Whether a member is in view, as this rule was told. */
    boolean inView(P member) {
        return view.containsKey(member);
    }

    /** The members in view, as this rule was told. */
    Set<P> view() {
        return Collections.unmodifiableSet(view.keySet());
    }

    // ---- the events

    /**
     * A member entered the view (or was in it at the opening), or its keeper flag is now known. A first member after an
     * empty view of at least the re-arm wait re-arms a caught-up replica.
     */
    Transition<P> admit(P member, boolean keeper, long nowMillis) {
        if (reason == Reason.LOCAL) {
            return null;
        }
        if (view.containsKey(member)) {
            view.put(member, keeper);
            return evaluate(nowMillis, null, null);
        }
        Transition<P> rearmed = null;
        if (view.isEmpty() && state == ReplicaState.CAUGHT_UP && rearmMillis > 0 && emptySinceMillis != NONE
                && nowMillis - emptySinceMillis >= rearmMillis) {
            long empty = nowMillis - emptySinceMillis;
            state = ReplicaState.CATCHING_UP;
            reason = Reason.PENDING;
            sinceMillis = nowMillis;
            startedMillis = nowMillis;
            held.clear();
            covers.clear();
            trusted.clear();
            fallback = false;
            rearmed = new Transition<>(state, reason, nowMillis, 0, Set.of(), Set.of(), null, null, empty, false);
        }
        view.put(member, keeper);
        emptySinceMillis = NONE;
        lastAdmissionMillis = nowMillis;
        return rearmed != null ? rearmed : evaluate(nowMillis, null, null);
    }

    /** A member's keeper flag changed while it is in view. */
    Transition<P> keeper(P member, boolean keeper, long nowMillis) {
        if (reason == Reason.LOCAL || !view.containsKey(member) || view.get(member) == keeper) {
            return null;
        }
        view.put(member, keeper);
        return evaluate(nowMillis, null, null);
    }

    /**
     * A member's standing hints, read when it enters the view and whenever its card changes (step 2). A member that
     * says it is catching up loses the cover it gave, which counts again only if it covers once more when it is not.
     *
     * @param member   the member
     * @param reports  whether its card carries {@code space.standing=1}
     * @param catching whether its {@code space.catching} names this space (or is {@code *}), whether it still catches up
     *                 or is caught up only by the fallback; ignored unless it reports
     * @param nowMillis the time
     * @return the transition it made, or null
     */
    Transition<P> standing(P member, boolean reports, boolean catching, long nowMillis) {
        if (reason == Reason.LOCAL) {
            return null;
        }
        boolean was = this.catching.contains(member);
        boolean is = reports && catching;
        if (was == is) {
            return null;
        }
        if (is) {
            this.catching.add(member);
            trusted.remove(member);
        } else {
            this.catching.remove(member);
        }
        return view.containsKey(member) ? evaluate(nowMillis, null, null) : null;
    }

    /** A member left the view. */
    Transition<P> leave(P member, long nowMillis) {
        if (reason == Reason.LOCAL || view.remove(member) == null) {
            return null;
        }
        if (view.isEmpty()) {
            emptySinceMillis = nowMillis;
        }
        return evaluate(nowMillis, null, null);
    }

    /** E2 or E5: a member named the space. */
    Transition<P> held(P member, long nowMillis) {
        if (state != ReplicaState.CATCHING_UP) {
            return null;
        }
        held.add(member);
        return evaluate(nowMillis, null, null);
    }

    /** E1, E3, E4 or E5-equal: a member covered the replica. Ignored from a member not in view. */
    Transition<P> covered(P member, String how, long nowMillis) {
        if (state != ReplicaState.CATCHING_UP || !view.containsKey(member)) {
            return null;
        }
        held.add(member);
        covers.put(member, new Cover(how, nowMillis)); // the latest; the order stays that of the first
        if (!catching.contains(member)) {
            trusted.putIfAbsent(member, how);
        }
        return evaluate(nowMillis, member, how);
    }

    /** Time passed: the lone bound and the ceiling. */
    Transition<P> tick(long nowMillis) {
        return evaluate(nowMillis, null, null);
    }

    /**
     * When the rule next turns by time alone, if no other event comes first: the ceiling, and the lone bound while no
     * holder is in view or, until the fallback began, no holder free of catching up; {@link #NEVER} when caught up.
     */
    long nextDeadline() {
        if (state != ReplicaState.CATCHING_UP) {
            return NEVER;
        }
        long next = ceilingMillis > 0 ? startedMillis + ceilingMillis : NEVER;
        Set<P> holders = holders();
        if (holders.isEmpty() || !fallback && standing(holders).isEmpty()) {
            next = Math.min(next, Math.max(startedMillis, lastAdmissionMillis) + aloneMillis);
        }
        return next;
    }

    // ---- the rule

    private Transition<P> evaluate(long nowMillis, P by, String how) {
        if (state != ReplicaState.CATCHING_UP) {
            return null;
        }
        Set<P> holders = holders();
        Set<P> standing = standing(holders);
        boolean bound = nowMillis - Math.max(startedMillis, lastAdmissionMillis) >= aloneMillis;
        // step 2: covers count from holders free of catching up, or from every holder once none appeared in the bound,
        // and then only the covers that came from the fallback's start on (§22.1)
        fallback = standing.isEmpty() && !holders.isEmpty() && bound;
        Set<P> counting = fallback ? holders : standing;
        Map<P, String> counted = fallback ? fresh(fallbackStart()) : trusted;
        Set<P> covering = covering(counting, counted);
        int need = peers;
        boolean keeperCovers = true;
        P keeperCover = null;
        if (preferKeeper) {
            boolean keeperHolder = false;
            keeperCovers = false;
            for (P holder : counting) {
                if (Boolean.TRUE.equals(view.get(holder))) {
                    keeperHolder = true;
                    if (covering.contains(holder)) {
                        keeperCovers = true;
                        keeperCover = keeperCover == null ? holder : keeperCover;
                    }
                }
            }
            keeperCovers |= !keeperHolder;
        }
        if (covering.size() >= need && keeperCovers) {
            if (by == null || !covering.contains(by)) {
                // the turn came from a view change or the bound: name the keeper's cover in a fallback, else the eldest
                by = fallback && keeperCover != null ? keeperCover : covering.iterator().next();
                how = counted.get(by);
            }
            return turn(Reason.COVERED, nowMillis, covering, holders, by, how, fallback);
        }
        if (holders.isEmpty() && bound) {
            return turn(Reason.ALONE, nowMillis, covering, holders, null, null, false);
        }
        if (ceilingMillis > 0 && nowMillis - startedMillis >= ceilingMillis) {
            return turn(Reason.CEILING, nowMillis, covering, holders, null, null, false);
        }
        return null;
    }

    private Transition<P> turn(Reason why, long nowMillis, Set<P> covering, Set<P> holders, P by, String how,
                               boolean fellBack) {
        state = ReplicaState.CAUGHT_UP;
        reason = why;
        sinceMillis = nowMillis;
        coversAtTurn = Set.copyOf(covering);
        holdersAtTurn = Set.copyOf(holders);
        return new Transition<>(state, reason, nowMillis, nowMillis - startedMillis, orderedCopy(covering),
                orderedCopy(holders), by, how, 0, fellBack);
    }

    /** When the fallback begins, or began: the lone bound after the later of the start and the last admission. */
    private long fallbackStart() {
        return Math.max(startedMillis, lastAdmissionMillis) + aloneMillis;
    }

    /** The covers received at or after a moment, each with its kind, in the order of the members' first covers. */
    private Map<P, String> fresh(long fromMillis) {
        Map<P, String> in = new LinkedHashMap<>();
        for (Map.Entry<P, Cover> e : covers.entrySet()) {
            if (e.getValue().atMillis() >= fromMillis) {
                in.put(e.getKey(), e.getValue().how());
            }
        }
        return in;
    }

    private Set<P> holders() {
        Set<P> in = new LinkedHashSet<>();
        for (P member : held) {
            if (view.containsKey(member)) {
                in.add(member);
            }
        }
        return in;
    }

    /** The holders free of catching up: those whose hints do not say they still catch the space up. */
    private Set<P> standing(Set<P> holders) {
        if (catching.isEmpty()) {
            return holders;
        }
        Set<P> in = new LinkedHashSet<>();
        for (P member : holders) {
            if (!catching.contains(member)) {
                in.add(member);
            }
        }
        return in;
    }

    /** The members of {@code holders} with a cover in {@code from}, in the order the covers came. */
    private static <P> Set<P> covering(Set<P> holders, Map<P, String> from) {
        Set<P> in = new LinkedHashSet<>();
        for (P member : from.keySet()) {
            if (holders.contains(member)) {
                in.add(member);
            }
        }
        return in;
    }

    private static <P> Set<P> orderedCopy(Set<P> set) {
        return Collections.unmodifiableSet(new LinkedHashSet<>(set));
    }
}
