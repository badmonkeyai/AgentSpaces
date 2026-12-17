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
package ai.badmonkey.agentspaces.api.space;

import ai.badmonkey.agentspaces.api.entry.EntryId;
import ai.badmonkey.agentspaces.api.entry.LeaseInfo;
import ai.badmonkey.agentspaces.common.hlc.HlcTimestamp;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.SpaceId;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The AgentSpace: a typed, leased tuple space (spec §7). The API is the Linda
 * quartet plus events, all lease-aware. Implementations range from a single-JVM
 * {@code LocalSpace} to the CRDT-replicated space; the interface is identical, and
 * replication is orthogonal to application code.
 *
 * <p>Reads and takes match associatively via {@link Template}s and run against
 * local state, so they never block on the network (spec P7). Blocking variants wait
 * for a matching entry to arrive, up to a timeout, and suit virtual threads.
 *
 * <p>Thread-safety: implementations MUST be safe for concurrent use.
 */
public interface Space {

    /** Returns the space's name within its group. */
    String name();

    /** Returns the space's identifier. */
    SpaceId id();

    /**
     * The agent this handle attributes its writes to, when the implementation
     * knows it. Every entry written through this handle is signed and reported
     * by {@code readAllIssued} and {@code SpaceEvent} as coming from this agent,
     * whatever the entry itself declares.
     *
     * <p>Exposed so that a component holding both a handle and an identity can
     * check they agree before it writes something only the matching identity
     * could have written — a ballot names its voter, and a ballot whose declared
     * voter is not this agent is dropped as forged at every replica, including
     * the writer's own (QA4 A4-4). Empty when the implementation does not track
     * a single writer; a caller that cannot tell must not guess.
     *
     * @return the writing agent, or empty when unknown
     */
    default java.util.Optional<AgentId> writer() {
        return java.util.Optional.empty();
    }

    /**
     * Publishes an entry under a write lease. The lease is the entry's TTL: an
     * unrenewed entry vanishes when the lease lapses (spec P2).
     *
     * @param entry the entry to publish
     * @param lease the write lease
     * @param <T>   the entry type
     * @return a handle for renewing or cancelling the entry
     */
    <T> EntryHandle write(T entry, Lease lease);

    /**
     * Publishes an entry under a write lease, tagged for routing and sharding.
     * Tags are free-form key-value pairs carried on the entry record and covered
     * by the writer's signature; a replica configured with a tag shard stores
     * only entries whose tags match its shard (spec §7.5).
     *
     * @param entry the entry to publish
     * @param lease the write lease
     * @param tags  free-form tags, e.g. {@code region=eu}, {@code tier=gold}
     * @param <T>   the entry type
     * @return a handle for renewing or cancelling the entry
     */
    <T> EntryHandle write(T entry, Lease lease, java.util.Map<String, String> tags);

    /**
     * Non-destructive, non-blocking match against current local state.
     *
     * @param template the template to match
     * @param <T>      the entry type
     * @return a matching entry, if one exists now
     */
    <T> Optional<T> read(Template<T> template);

    /**
     * Non-destructive match, waiting up to the timeout for a matching entry.
     *
     * @param template the template to match
     * @param timeout  how long to wait for a match
     * @param <T>      the entry type
     * @return a matching entry, or empty when the timeout elapses first
     */
    <T> Optional<T> read(Template<T> template, Duration timeout);

    /**
     * Non-destructive match returning up to {@code limit} entries present now.
     *
     * @param template the template to match
     * @param limit    the maximum number of entries to return
     * @param <T>      the entry type
     * @return the matching entries, possibly empty
     */
    <T> List<T> readAll(Template<T> template, int limit);

    /**
     * One matched entry with its authenticated writer. In a replicated space the
     * issuer is authenticated by the entry record's signature, so a reader that
     * makes trust decisions per entry (a vote tally, an audit reader, a result
     * consumer) uses this rather than a self-declared field inside the entry.
     *
     * @param entry  the entry value
     * @param issuer the entry's authenticated writer
     * @param <T>    the entry type
     */
    record Issued<T>(T entry, AgentId issuer, Attestation attestation) {
        /** Peer-asserted attribution: the pre-subordinate-key shape, still the default. */
        public Issued(T entry, AgentId issuer) {
            this(entry, issuer, Attestation.PEER_ASSERTED);
        }
    }

    /**
     * How far an entry's issuer is proven (spec §4.2, QA4 A4-7). Every entry is
     * signed by a key that hashes to its issuer's peer, so the peer is always
     * authenticated; whether the <em>agent</em> name within that peer is proven
     * depends on how the record was signed.
     */
    enum Attestation {
        /** Signed by the peer key; the agent's local name is the peer's own assertion. */
        PEER_ASSERTED,
        /** Signed by the agent's own key under a certificate the peer issued for that name. */
        AGENT_ATTESTED
    }

    /**
     * Non-destructive match returning up to {@code limit} entries present now,
     * each paired with its authenticated writer.
     *
     * @param template the template to match
     * @param limit    the maximum number of entries to return
     * @param <T>      the entry type
     * @return the matching entries with their issuers, possibly empty
     */
    <T> List<Issued<T>> readAllIssued(Template<T> template, int limit);

    /**
     * Takes as {@link #take(Template, Lease, Duration)} does, in the given mode (srad/provisional-take.md). A
     * {@link TakeMode#PROVISIONAL} take returns as soon as its claim is published, and its race is judged after the
     * settle window ({@link TakenEntry#settlement()}); a result it completes with is withdrawn if it lost. This default
     * takes guarded, which is correct for any space; a replicated lease-race space implements the provisional take.
     *
     * @param template  the template to match
     * @param takeLease the take lease
     * @param timeout   how long to wait for a match
     * @param mode      guarded or provisional
     * @param <T>       the entry type
     * @return the taken entry, or empty
     */
    default <T> Optional<TakenEntry<T>> take(Template<T> template, Lease takeLease, Duration timeout, TakeMode mode) {
        java.util.Objects.requireNonNull(mode, "mode");
        return take(template, takeLease, timeout);
    }

    /**
     * Non-destructive match returning up to {@code limit} entries present now whose
     * authenticated writer {@code issuer} accepts, each paired with that writer. The
     * writer is judged before the limit applies, so entries other members wrote never
     * push a trusted writer's entries out of the result: a reader that trusts one
     * writer (a configuration issuer, a console's bridge) cannot be flooded by the
     * rest of the group. Local only; nothing crosses the wire.
     *
     * <p>This default reads every match and filters, which is correct for any space;
     * the spaces of this library judge the writer while they scan, before decoding.
     *
     * @param template the template to match
     * @param issuer   the writers whose entries count; called with each entry's authenticated issuer
     * @param limit    the maximum number of entries to return
     * @param <T>      the entry type
     * @return the matching entries the issuer test accepts, possibly empty
     */
    default <T> List<Issued<T>> readAllIssued(Template<T> template, java.util.function.Predicate<AgentId> issuer, int limit) {
        java.util.Objects.requireNonNull(issuer, "issuer");
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive: " + limit);
        }
        List<Issued<T>> out = new java.util.ArrayList<>();
        for (Issued<T> i : readAllIssued(template, Integer.MAX_VALUE)) {
            if (i.issuer() != null && issuer.test(i.issuer())) {
                out.add(i);
                if (out.size() == limit) {
                    break;
                }
            }
        }
        return out;
    }

    /**
     * One matched entry with the metadata its record carries (issue #16 §9.2):
     * the decoded value, the entry id, the authenticated issuer and how far it
     * is attested, the tags, the lease in force, and the issue stamp. An
     * interface rather than a record, so a later accessor (the key epoch, the
     * writer's certificate) can be added without touching any constructor or
     * breaking a record pattern. {@link Issued} is unchanged beside it.
     *
     * @param <T> the entry type
     */
    interface Entry<T> {

        /** The decoded entry value. */
        T value();

        /** The entry's identifier. */
        EntryId entryId();

        /** The entry's authenticated writer. */
        AgentId issuer();

        /** How far the issuer is proven. */
        Attestation attestation();

        /** The record's tags; empty when the writer gave none. */
        Map<String, String> tags();

        /** The lease in force on the record at the time of the read or event. */
        LeaseInfo lease();

        /** The record's issue stamp. */
        HlcTimestamp issued();

        /**
         * The record's schema name as the writer named it. A view over a record decoded into a foreign
         * representation (a lenient registry decoding an unknown type as a map) still names the writer's type;
         * the default is the decoded value's class name.
         */
        default String type() {
            return value() == null ? "" : value().getClass().getName();
        }
    }

    /**
     * Non-destructive match returning up to {@code limit} entries present now,
     * each as an {@link Entry} view over its record. Visibility is that of
     * {@link #readAll}: live, unclaimed, and decodable now.
     *
     * <p>The default throws; both library spaces implement it.
     *
     * @param template the template to match
     * @param limit    the maximum number of entries to return
     * @param <T>      the entry type
     * @return the matching entries with their metadata, possibly empty
     * @throws UnsupportedOperationException when the implementation predates this method
     */
    default <T> List<Entry<T>> readAllEntries(Template<T> template, int limit) {
        throw new UnsupportedOperationException(
                "readAllEntries is not supported by " + getClass().getName());
    }

    /**
     * A counter that moves with every change a reader of this space could act on, so a caller that looked and found
     * nothing waits for the next change instead of looking again on a timer. Only its equality between two reads
     * means anything.
     *
     * <p>The default keeps no counter and answers {@code -1}; {@link #awaitChange} then simply waits.
     *
     * @return the change count, or {@code -1} when this space keeps none
     */
    default long changeSignals() {
        return -1;
    }

    /**
     * Waits until {@link #changeSignals()} moves past {@code seen}, or {@code max} passes, whichever is first. A
     * change between the caller's read of {@code seen} and this call returns at once. The default, for a space that
     * keeps no counter, waits {@code max}.
     *
     * @param seen the count the caller read before it looked
     * @param max  the longest wait
     * @throws InterruptedException when interrupted while waiting
     */
    default void awaitChange(long seen, java.time.Duration max) throws InterruptedException {
        Thread.sleep(max);
    }

    /**
     * Registers a listener run whenever {@link #changeSignals()} moves, right after the change (srad/agentspaces-event-loop.md
     * DW-2): due work that reads the space wakes its own participant from it, because entries that arrive by gossip
     * wake no loop participant on their own. The listener may run while the space holds its own lock, so it must only
     * wake (a {@code DueWork.Registration.wake()} or a flag): it must not block and must not call back into the space.
     * The default, for a space that keeps no counter, never calls it.
     *
     * @param listener the listener
     * @return a handle that removes the listener
     */
    default AutoCloseable onChangeSignal(Runnable listener) {
        return () -> { };
    }

    // ---- the caught-up state (SPEC §7.3, srad/replica-caught-up.md): additive, with defaults for a local space

    /**
     * Whether this replica holds what the members it can reach held when it opened (SPEC §7.3, <em>The caught-up
     * state</em>). A product that reads a space at start and acts on what it does not find waits for
     * {@link ReplicaState#CAUGHT_UP} first. The default, for a local space or one that is not replicated, is
     * {@code CAUGHT_UP}; so is the answer of a wrapper that does not forward it.
     *
     * @return the state
     */
    default ReplicaState replicaState() {
        return ReplicaState.CAUGHT_UP;
    }

    /**
     * The caught-up state with its reason, since when, and the holders and covers behind it.
     *
     * @return the status; the default is {@link ReplicaStatus#LOCAL}
     */
    default ReplicaStatus replicaStatus() {
        return ReplicaStatus.LOCAL;
    }

    /**
     * Runs a listener once, when this replica is caught up. When it is already caught up the listener runs at once on
     * the caller's thread, before this returns. Otherwise it runs once, on the thread that made the transition, after
     * every space lock is released, so it may call back into the space. It must not block: hand long work to an
     * executor. A listener that throws is logged and dropped.
     *
     * @param listener the listener
     * @return a handle that removes the listener if it has not run
     */
    default AutoCloseable onCaughtUp(Runnable listener) {
        listener.run();
        return () -> { };
    }

    /**
     * Registers a listener told of every transition of {@link #replicaState()}, re-arms included, under the thread
     * rule of {@link #onCaughtUp}. The default, for a space that never changes state, never calls it.
     *
     * @param listener the listener
     * @return a handle that removes it
     */
    default AutoCloseable onReplicaState(java.util.function.Consumer<ReplicaState> listener) {
        return () -> { };
    }

    /**
     * Waits until this replica is caught up, or {@code max} passes. A timeout is an ordinary outcome, so it returns
     * {@code false} and never throws for it. The default, for a space that is always caught up, returns {@code true}
     * at once.
     *
     * @param max the longest wait
     * @return whether the replica is caught up
     * @throws InterruptedException when interrupted while waiting
     */
    default boolean awaitCaughtUp(java.time.Duration max) throws InterruptedException {
        return true;
    }

    /**
     * The entries {@link #readAllEntries} matches by type and tags but cannot decode (HLC round
     * six, 2026-11-08, ruling R3): live, unclaimed, held here in the clear, and holding no value
     * of the template's type. The reads skip them; a reader that counts the records it refuses,
     * as the ref heads do, learns of them here.
     *
     * <p>The default reports none: a space that holds the values its writers gave it decodes
     * every one of them.
     *
     * @param template the template to match by type and tags
     * @param limit    the maximum number of entries to return
     * @return the ids of the matched entries that do not decode, possibly empty
     */
    default List<EntryId> undecodableEntries(Template<?> template, int limit) {
        return List.of();
    }

    /**
     * Destructive, exclusive match under the space's conflict strategy (spec §7.4),
     * waiting up to the timeout for a matching entry. The returned take holds a
     * TAKE lease: if the taker dies or lets the lease lapse without
     * {@link #complete(TakenEntry) completing}, the entry reappears for other
     * takers. That reappearance is the crash-recovery idiom of the model.
     *
     * @param template  the template to match
     * @param takeLease the TAKE lease requested
     * @param timeout   how long to wait for a match
     * @param <T>       the entry type
     * @return the taken entry, or empty when the timeout elapses or the strategy
     *         awards the entry elsewhere
     */
    <T> Optional<TakenEntry<T>> take(Template<T> template, Lease takeLease, Duration timeout);

    /**
     * Consumes a taken entry permanently.
     *
     * @param taken the take to complete
     * @throws ai.badmonkey.agentspaces.api.error.LeaseExpiredException if the TAKE lease lapsed
     */
    void complete(TakenEntry<?> taken);

    /**
     * Consumes a taken entry permanently and atomically writes a result entry.
     *
     * @param taken       the take to complete
     * @param result      the result entry to write
     * @param resultLease the write lease for the result entry
     * @param <R>         the result entry type
     * @return a handle for the written result entry
     * @throws ai.badmonkey.agentspaces.api.error.LeaseExpiredException if the TAKE lease lapsed
     */
    <R> EntryHandle complete(TakenEntry<?> taken, R result, Lease resultLease);

    /**
     * Consumes a taken entry permanently and atomically writes a tagged result
     * entry (issue #16 §9.2): as {@link #complete(TakenEntry, Object, Lease)},
     * with {@code tags} carried on the result's record exactly as
     * {@link #write(Object, Lease, Map)} would carry them.
     *
     * <p>The default throws; both library spaces and their per-agent views
     * implement it.
     *
     * @param taken       the take to complete
     * @param result      the result entry to write
     * @param resultLease the write lease for the result entry
     * @param tags        free-form tags for the result record
     * @param <R>         the result entry type
     * @return a handle for the written result entry
     * @throws ai.badmonkey.agentspaces.api.error.LeaseExpiredException if the TAKE lease lapsed
     * @throws UnsupportedOperationException when the implementation predates this method
     */
    default <R> EntryHandle complete(TakenEntry<?> taken, R result, Lease resultLease,
                                     Map<String, String> tags) {
        throw new UnsupportedOperationException(
                "complete(taken, result, lease, tags) is not supported by " + getClass().getName());
    }

    /**
     * Registers a leased subscription for events on entries matching the template.
     * Delivery is at-least-once with entry-record deduplication; listeners receive
     * a foundation for complex event processing over the entry stream.
     *
     * @param template the template events must match
     * @param listener the listener to invoke
     * @param lease    the subscription's lease
     * @param <T>      the entry type
     * @return the subscription; closing or letting it lapse stops delivery
     */
    <T> Subscription notify(Template<T> template, SpaceListener<T> listener, Lease lease);
}
