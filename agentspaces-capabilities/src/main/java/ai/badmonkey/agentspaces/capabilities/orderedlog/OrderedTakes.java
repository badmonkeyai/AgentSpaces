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
package ai.badmonkey.agentspaces.capabilities.orderedlog;

import ai.badmonkey.agentspaces.api.entry.EntryId;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.crypto.Ed25519;
import ai.badmonkey.agentspaces.common.hlc.HybridLogicalClock;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.space.replicated.TakeClaim;

import java.time.Duration;
import java.time.InstantSource;
import java.util.List;
import ai.badmonkey.agentspaces.capabilities.runtime.CapabilityPipes;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;

/**
 * The {@code ORDERED} strategy (spec §7.4) as a coordinator over the
 * {@link RaftLog}: signed take claims are submitted as log commands, the log's
 * commit order arbitrates identically on every member, and the first valid
 * committed claim per entry generation wins. Takes are exactly-once at the price
 * of quorum liveness: a partitioned minority cannot take at all (spec P1), which
 * is precisely the trade the strategy sells.
 *
 * <p>Use this coordinator as the take API for ORDERED spaces; {@code Space.take}
 * stays reserved for LEASE_RACE and AUCTION. Reads, writes, and completes go
 * through the space as usual.
 */
public final class OrderedTakes {

    private record ClaimCommand(EntryId entryId, TakeClaim claim,
                                byte[] holderKey, byte[] signature,
                                // v0.1.13: the holder agent's certificate when its
                                // own key signed the claim; omitted otherwise.
                                @com.fasterxml.jackson.annotation.JsonInclude(
                                        com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                                ai.badmonkey.agentspaces.api.security.AgentCertificate holderCertificate) {
    }

    private final RaftLog raft;
    private final ReplicatedSpace space;
    private final PeerIdentity identity;
    private final AgentId issuer;
    /** The holder's own identity when it signs as itself (v0.1.13); null signs with the peer key. */
    private final ai.badmonkey.agentspaces.api.spi.AgentIdentity holderIdentity;
    private final HybridLogicalClock hlc;
    private final CborCodec codec;
    private final InstantSource clock;
    /** Listeners told of every claim this member commits from the log (issue #16, the ordered join). */
    private final CopyOnWriteArrayList<BiConsumer<EntryId, TakeClaim>> committedListeners =
            new CopyOnWriteArrayList<>();

    /**
     * Creates the coordinator. Register the returned instance's
     * {@link #onCommand(byte[], long)} as (part of) the Raft applied listener on
     * every member, including members that never take.
     *
     * @param raft      this member's Raft log
     * @param space     the ORDERED space
     * @param identity  the local peer identity
     * @param agentName the local agent name takes are attributed to
     * @param codec     the CBOR codec
     * @param clock     the time source
     */
    public OrderedTakes(RaftLog raft, ReplicatedSpace space, PeerIdentity identity,
                        String agentName, CborCodec codec, InstantSource clock) {
        this.raft = Objects.requireNonNull(raft, "raft");
        this.space = Objects.requireNonNull(space, "space");
        this.identity = Objects.requireNonNull(identity, "identity");
        this.issuer = identity.agent(Objects.requireNonNull(agentName, "agentName"));
        this.holderIdentity = null;
        this.codec = Objects.requireNonNull(codec, "codec");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.hlc = new HybridLogicalClock(clock, issuer.encoded());
    }

    /**
     * A coordinator whose claims are signed by the holder agent's own identity
     * (SPEC §11a.4, v0.1.13): a subordinate holder signs each claim command with
     * its key and attaches the certificate covering the claim's stamp, and the
     * claim it adopts completes as that agent. The space's writer must be the
     * same identity, so its completions are the holder's.
     *
     * @param raft     the ordered log
     * @param space    the coordinated space
     * @param identity this peer's identity
     * @param holder   the holder agent's identity
     * @param codec    the CBOR codec
     * @param clock    the clock
     */
    public OrderedTakes(RaftLog raft, ReplicatedSpace space, PeerIdentity identity,
                        ai.badmonkey.agentspaces.api.spi.AgentIdentity holder, CborCodec codec,
                        InstantSource clock) {
        this.raft = Objects.requireNonNull(raft, "raft");
        this.space = Objects.requireNonNull(space, "space");
        this.identity = Objects.requireNonNull(identity, "identity");
        this.holderIdentity = Objects.requireNonNull(holder, "holder");
        if (!holder.id().peer().equals(identity.peerId())) {
            throw new IllegalArgumentException("holder " + holder.id().encoded()
                    + " is not an agent of " + identity.peerId().display());
        }
        this.issuer = holder.id();
        this.codec = Objects.requireNonNull(codec, "codec");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.hlc = new HybridLogicalClock(clock, issuer.encoded());
    }

    /**
     * Applies one committed log command. This must be a pure function of
     * committed state so that every member reaches the identical decision no
     * matter when it applies the entry (apply lag, a follower catching up in a
     * burst after an election, clock skew). It therefore reads no wall clock:
     * the signature is verified, and the claim is accepted iff its epoch is
     * exactly one past the epoch currently committed for the entry. Because a
     * claim's epoch is {@code observedGeneration + 1}, this accepts the first
     * claim of each generation and rejects every duplicate or stale one from
     * the committed state alone.
     *
     * <p>An earlier version judged the prior claim's expiry against
     * {@code clock.instant()} here; two members applying the same entry at
     * different real times could then disagree on whether a lease had lapsed
     * and grant the same entry to two agents. Lease-expiry-driven re-take is
     * now decided entirely on the submission side (see {@link #take}, which
     * only submits a fresh-generation claim once it observes the prior claim as
     * expired), exactly as LEASE_RACE decides it; the applier only enforces
     * per-generation uniqueness, which is what makes ORDERED takes exactly-once.
     *
     * @param command  the committed command bytes
     * @param logIndex the command's log index
     */
    /**
     * Builds a log member and its take coordinator together, wiring the log's
     * apply callback to the coordinator, so a consumer never writes the
     * {@code AtomicReference} cycle by hand. Register {@link #raft()} on the
     * peer's {@code CapabilityRuntime} so the peer tick drives elections and the
     * leader lease is advertised.
     *
     * @param pipes     the group's capability pipes
     * @param codec     the codec
     * @param identity  this peer's identity
     * @param agentName the agent the coordinator takes as
     * @param members   every log member's PeerId, the same list on every member
     * @param clock     the time source
     * @param seed      a per-member election-timer seed
     * @param space     the space takes are coordinated over
     * @return the coordinator, its {@link #raft()} constructed and wired
     */
    public static OrderedTakes over(CapabilityPipes pipes, CborCodec codec, PeerIdentity identity,
                                    String agentName, List<PeerId> members, InstantSource clock,
                                    long seed, ReplicatedSpace space) {
        return over(pipes, codec, identity, agentName, members, clock, seed, space,
                new MemoryLogStore());
    }

    /**
     * As {@link #over(CapabilityPipes, CborCodec, PeerIdentity, String, List, InstantSource, long,
     * ReplicatedSpace)}, with the log's term, vote, and entries kept in {@code store}
     * (srad/agentspaces-js.md JS-N-06), so a voter built over a {@link FileLogStore}
     * rejoins after a restart with its vote intact.
     *
     * @param pipes     the group's capability pipes
     * @param codec     the codec
     * @param identity  this peer's identity
     * @param agentName the agent the coordinator takes as
     * @param members   every log member's PeerId, the same list on every member
     * @param clock     the time source
     * @param seed      a per-member election-timer seed
     * @param space     the space takes are coordinated over
     * @param store     the log's durable state
     * @return the coordinator, its {@link #raft()} constructed and wired
     */
    public static OrderedTakes over(CapabilityPipes pipes, CborCodec codec, PeerIdentity identity,
                                    String agentName, List<PeerId> members, InstantSource clock,
                                    long seed, ReplicatedSpace space, LogStore store) {
        java.util.concurrent.atomic.AtomicReference<OrderedTakes> ref =
                new java.util.concurrent.atomic.AtomicReference<>();
        RaftLog raft = new RaftLog(pipes, codec, identity.peerId(), members, clock, seed,
                (command, index) -> {
                    OrderedTakes ordered = ref.get();
                    if (ordered != null) {
                        ordered.onCommand(command, index);
                    }
                }, store);
        OrderedTakes ordered = new OrderedTakes(raft, space, identity, agentName, codec, clock);
        ref.set(ordered);
        return ordered;
    }

    /** The log this coordinator submits to. */
    /**
     * As {@link #over(CapabilityPipes, CborCodec, PeerIdentity, String, List, InstantSource, long,
     * ReplicatedSpace)}, with claims signed by the holder agent's own identity (v0.1.13).
     */
    public static OrderedTakes over(CapabilityPipes pipes, CborCodec codec, PeerIdentity identity,
                                    ai.badmonkey.agentspaces.api.spi.AgentIdentity holder,
                                    List<PeerId> members, InstantSource clock, long seed,
                                    ReplicatedSpace space) {
        return over(pipes, codec, identity, holder, members, clock, seed, space,
                new MemoryLogStore());
    }

    /**
     * As {@link #over(CapabilityPipes, CborCodec, PeerIdentity,
     * ai.badmonkey.agentspaces.api.spi.AgentIdentity, List, InstantSource, long,
     * ReplicatedSpace)}, with the log's durable state in {@code store} (JS-N-06).
     */
    public static OrderedTakes over(CapabilityPipes pipes, CborCodec codec, PeerIdentity identity,
                                    ai.badmonkey.agentspaces.api.spi.AgentIdentity holder,
                                    List<PeerId> members, InstantSource clock, long seed,
                                    ReplicatedSpace space, LogStore store) {
        java.util.concurrent.atomic.AtomicReference<OrderedTakes> ref =
                new java.util.concurrent.atomic.AtomicReference<>();
        RaftLog raft = new RaftLog(pipes, codec, identity.peerId(), members, clock, seed,
                (command, index) -> {
                    OrderedTakes ordered = ref.get();
                    if (ordered != null) {
                        ordered.onCommand(command, index);
                    }
                }, store);
        OrderedTakes ordered = new OrderedTakes(raft, space, identity, holder, codec, clock);
        ref.set(ordered);
        return ordered;
    }

    public RaftLog raft() {
        return raft;
    }

    /** The space takes are coordinated over. */
    public ReplicatedSpace space() {
        return space;
    }

    /** The agent every claim this coordinator submits names as holder. */
    public AgentId holder() {
        return issuer;
    }

    /** Whether claims are signed by the holder agent's own identity rather than the peer key. */
    public boolean signsAsHolder() {
        return holderIdentity != null;
    }

    public void onCommand(byte[] command, long logIndex) {
        ClaimCommand parsed;
        try {
            parsed = codec.fromWire(command, ClaimCommand.class);
        } catch (RuntimeException e) {
            return;
        }
        if (parsed == null || parsed.entryId() == null || parsed.claim() == null
                || parsed.holderKey() == null || parsed.signature() == null
                || parsed.holderKey().length != Ed25519.RAW_PUBLIC_KEY_LENGTH
                || !PeerId.fromPublicKey(parsed.holderKey())
                        .equals(parsed.claim().holder().peer())
                // ASF-002: the signed claim is bound to its entry, so a claim
                // signed for one entry cannot be committed against another.
                || !parsed.claim().entryId().equals(parsed.entryId())) {
            return;
        }
        long committedEpoch = space.currentClaim(parsed.entryId())
                .map(TakeClaim::epoch).orElse(0L);
        if (parsed.claim().epoch() != committedEpoch + 1) {
            // Duplicate, stale, or conflicting generation: the log already decided,
            // or gossip delivered this very claim before the log applied it here.
            // Nothing to install, but listeners on the committed order (issue #16)
            // must still hear of every authentic claim, in the log's order.
            if (space.verifiesAuthorizedClaim(parsed.entryId(), parsed.claim(), parsed.holderKey(),
                    parsed.signature(), parsed.holderCertificate())) {
                notifyCommitted(parsed.entryId(), parsed.claim());
            }
            return;
        }
        // Install the claim exactly as the holder signed it, attestation and all
        // (QA4 A4-5). Re-stamping it with the log index used to buy arbitration
        // priority at the cost of the holder's signature, and a claim signed by
        // the wrong key cannot authenticate the holder's completion anywhere
        // else. Commit order is carried by the epoch — the check above admits
        // exactly one claim per epoch — and the space treats a log-decided
        // epoch as authoritative against gossip, so nothing is lost.
        //
        // The signature is verified by the space's own claim verifier (the
        // two-key rule for an agent-signed claim, SPEC §4.2), so the log and
        // gossip judge a claim identically; an inauthentic command is dropped.
        try {
            space.applyAuthorizedClaim(parsed.entryId(), parsed.claim(),
                    parsed.holderKey(), parsed.signature(), parsed.holderCertificate());
        } catch (IllegalArgumentException inauthentic) {
            return; // dropped: not authentic, or bound to another entry
        }
        notifyCommitted(parsed.entryId(), parsed.claim());
    }

    private void notifyCommitted(EntryId entryId, TakeClaim claim) {
        for (BiConsumer<EntryId, TakeClaim> listener : committedListeners) {
            try {
                listener.accept(entryId, claim);
            } catch (RuntimeException e) {
                // a listener's failure is its own; the log's apply must not stall
            }
        }
    }

    /**
     * Registers a listener told, in commit order, of every claim this member
     * applies from the log, whoever its holder is (issue #16). Because every
     * member applies the same committed sequence, a rule a listener derives
     * from that sequence ("the first committed claim for key K") is the same
     * at every member, which is what lets the ordered {@code @SpaceJoin} fire
     * once fleet-wide. Called on the log's apply path: keep it quick.
     *
     * @param listener receives the entry id and the claim as committed
     * @return a handle that removes the listener
     */
    public AutoCloseable onCommitted(BiConsumer<EntryId, TakeClaim> listener) {
        Objects.requireNonNull(listener, "listener");
        committedListeners.add(listener);
        return () -> committedListeners.remove(listener);
    }

    /**
     * Refuses a take whose claims this coordinator could never adopt (owner-approved, 2026-12-14): a coordinator
     * built with an agent name adopts a decided claim as the space's writer, so a name other than the writer's
     * commits claims that nobody adopts and holds each entry for its whole lease. It fails here, before any claim
     * reaches the log. A coordinator that only applies the log never takes, so it is not refused.
     */
    private void requireAdoptable() {
        if (holderIdentity != null) {
            return; // adopts as the holder it signs as
        }
        Optional<ai.badmonkey.agentspaces.common.id.AgentId> writer = space.writer();
        if (writer.isPresent() && !writer.get().equals(issuer)) {
            throw new IllegalStateException("this ordered-take coordinator claims as " + issuer.encoded()
                    + " but the space " + space.name() + " writes as " + writer.get().encoded()
                    + ", so a decided claim could never be adopted; build it with the writer's local name, or"
                    + " with the holder's identity (OrderedTakes.over(..., agentIdentity, ...)) on that agent's view");
        }
    }

    /**
     * Takes one matching entry with exactly-once semantics: submit a signed claim
     * through the log, wait for commitment, and adopt the entry when this agent's
     * claim was the first committed for the entry's current generation.
     *
     * <p>An interrupt is how a closing binding stops a take in flight. The take submits no new claim after it and
     * returns empty with the thread's interrupt status kept, except for a claim it already has out: that one is
     * waited on for the rest of its attempt window, as a timeout waits on it, and handed to the caller when the log
     * grants it, so the caller can finish or release it. Abandoning it instead would make the stop a little faster
     * and leave a claim the log may still commit, holding the entry for its whole lease with nobody to adopt it.
     *
     * @param template  the template to match
     * @param takeLease the TAKE lease
     * @param timeout   how long to keep trying (spans leader elections); a claim already submitted is waited on
     *                  for its attempt window even past it
     * @param <T>       the entry type
     * @return the taken entry, or empty when out-arbitrated, timed out, or interrupted
     */
    public <T> Optional<TakenEntry<T>> take(Template<T> template, Lease takeLease,
                                            Duration timeout) {
        Objects.requireNonNull(template, "template");
        Objects.requireNonNull(takeLease, "takeLease");
        requireAdoptable();
        // Every wait on the space's time source (EL-W-01, decision 12): the deadline, the attempt window and the
        // wait between scans, so a virtual source releases them on its advance and the scenarios get hard bounds.
        ai.badmonkey.agentspaces.common.time.TimeSource waits = ai.badmonkey.agentspaces.common.time.Waits.base(clock);
        long deadline = ai.badmonkey.agentspaces.common.time.Waits.deadline(waits, timeout);
        while (true) {
            if (Thread.currentThread().isInterrupted()) {
                return Optional.empty(); // the caller is stopping: submit nothing new
            }
            long seen = space.changeSignals();
            long now = clock.instant().toEpochMilli();
            boolean attempted = false;
            List<T> candidates = space.readAll(template, 16);
            for (T candidate : candidates) {
                Optional<EntryId> entryId = space.entryIdOf(candidate);
                if (entryId.isEmpty()) {
                    continue;
                }
                Optional<TakeClaim> current = space.currentClaim(entryId.get());
                if (current.isPresent() && !current.get().expired(now)) {
                    continue;
                }
                long epoch = current.map(c -> c.epoch() + 1).orElse(1L);
                TakeClaim claim = new TakeClaim(entryId.get(), space.id(), epoch,
                        hlc.now(), issuer, 0.0,
                        now + takeLease.duration().toMillis());
                byte[] claimBytes = codec.toBytes(claim);
                byte[] command = codec.toBytes(signedCommand(entryId.get(), claim, claimBytes));
                attempted = true;
                long attemptSeen = space.changeSignals();
                raft.submit(command);
                // Wait for the log to decide this generation, but only for a
                // bounded attempt window: a command lost to a leader election is
                // resubmitted on the next scan rather than waited on forever. The
                // window holds even past the caller's timeout: a claim the log
                // commits after the caller gave up would hold the entry for its whole
                // lease with nobody to adopt it (the 0.6.0 regression, 2026-11-10).
                // An interrupt does not cut the window short (see the method's comment): the wait goes on through
                // it and sets the status again on the way out. The decision lands in the space as a claim, which
                // moves its change signal, so the window waits on that signal, not on a 20 ms poll.
                long attemptDeadline = ai.badmonkey.agentspaces.common.time.Waits.deadline(waits, ATTEMPT_WINDOW);
                boolean interrupted = false;
                try {
                    while (waits.monoNanos() - attemptDeadline < 0) {
                        Optional<TakeClaim> decided = space.currentClaim(entryId.get());
                        if (decided.isPresent() && decided.get().epoch() >= epoch) {
                            if (decided.get().holder().equals(issuer)
                                    && decided.get().epoch() == epoch) {
                                Optional<TakenEntry<T>> adopted = holderIdentity == null
                                        ? space.adoptClaim(template, entryId.get())
                                        : space.adoptClaim(template, entryId.get(), holderIdentity);
                                if (adopted.isPresent()) {
                                    return adopted;
                                }
                            }
                            break; // someone else won this generation; try another entry
                        }
                        interrupted |= awaitThrough(attemptSeen, attemptDeadline, waits);
                        attemptSeen = space.changeSignals();
                    }
                } finally {
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
                break; // re-scan candidates (and resubmit when still undecided), unless interrupted
            }
            if (waits.monoNanos() - deadline >= 0) {
                return Optional.empty();
            }
            // Nothing claimable: wait for a change (a write, a lapse the sweep signals, a cancel) or the deadline,
            // under the one take-wait rule. After an attempt, scan again at once: a command lost to an election is
            // resubmitted, and a generation someone else won leaves the next scan to find nothing and wait.
            if (!attempted && !awaitChange(seen, deadline, waits)) {
                return Optional.empty();
            }
            if (Thread.currentThread().isInterrupted()) {
                return Optional.empty();
            }
        }
    }

    /** How long a submitted claim is waited on for the log's decision before the take scans again. */
    static final Duration ATTEMPT_WINDOW = Duration.ofSeconds(3);

    /**
     * Waits for the space's next change after {@code seen}, the deadline, or the look's slice (the one take-wait rule,
     * srad/agentspaces-event-loop.md EL-W-07: a plain clock a test moves by hand looks again each second).
     *
     * @return false when interrupted, with the status set again for the caller
     */
    private boolean awaitChange(long seen, long deadline, ai.badmonkey.agentspaces.common.time.TimeSource waits) {
        long slice = (ai.badmonkey.agentspaces.common.time.Waits.movedByHand(clock)
                ? ai.badmonkey.agentspaces.common.time.Waits.HAND_CLOCK_LOOK
                : ai.badmonkey.agentspaces.common.time.Waits.BACKSTOP).toNanos();
        long left = Math.min(deadline - waits.monoNanos(), slice);
        if (left <= 0) {
            return true;
        }
        try {
            space.awaitChange(seen, Duration.ofNanos(left));
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * Waits for the space's next change after {@code seen} or the attempt's deadline, whatever interrupts arrive, and
     * answers whether one did; the status is left clear for the caller to set again. Waiting on a claim already out
     * uses it, so the wait neither stops early nor spins on a kept status (every wait would throw at once).
     */
    private boolean awaitThrough(long seen, long attemptDeadline, ai.badmonkey.agentspaces.common.time.TimeSource waits) {
        boolean interrupted = false;
        while (true) {
            long left = attemptDeadline - waits.monoNanos();
            if (left <= 0 || space.changeSignals() != seen) {
                return interrupted;
            }
            try {
                space.awaitChange(seen, Duration.ofNanos(left));
                return interrupted;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
    }

    /** The claim command, signed by the holder: its own key and certificate, or the peer key. */
    private ClaimCommand signedCommand(EntryId entryId, TakeClaim claim, byte[] claimBytes) {
        if (holderIdentity == null || !holderIdentity.isSubordinate()) {
            byte[] signature = holderIdentity == null ? identity.sign(claimBytes)
                    : holderIdentity.sign(claimBytes);
            return new ClaimCommand(entryId, claim, identity.rawPublicKey(), signature, null);
        }
        java.time.Instant signingTime = java.time.Instant.ofEpochMilli(claim.stamp().physical());
        ai.badmonkey.agentspaces.api.security.AgentCertificate certificate =
                holderIdentity.certificateCovering(signingTime).orElseThrow(() ->
                        new IllegalStateException("holder " + issuer.encoded()
                                + " holds no certificate covering " + signingTime));
        return new ClaimCommand(entryId, claim, identity.rawPublicKey(),
                holderIdentity.sign(claimBytes), certificate);
    }
}
