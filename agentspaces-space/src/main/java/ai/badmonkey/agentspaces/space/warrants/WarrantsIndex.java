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

package ai.badmonkey.agentspaces.space.warrants;

import ai.badmonkey.agentspaces.api.warrants.Permission;
import ai.badmonkey.agentspaces.api.warrants.Posture;
import ai.badmonkey.agentspaces.api.warrants.Role;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules.Standing;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.space.replicated.SpaceCredential;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

/**
 * The warrants one replica holds for one warranted group (SPEC §7.5a; srad/authorization.md §3.5 to §3.10, AZ-M-04,
 * M-06, M-07, M-10 to M-12, J-04, J-05, J-06, J-09, J-10): every verified book and grant it was offered, from the
 * {@code warrants} space and from members' {@value WarrantRules#ROLES_HINT} hints, compiled into one view: the newest
 * valid book, the newest valid grant per subject, and the standing of every signer, rooted at the founder.
 *
 * <p><b>Standing.</b> The founder always has standing and always holds {@code officer} (D17). Any other peer has
 * standing while the newest valid grant naming {@code peer:<it>} is live and names {@code officer} (and the newest book
 * lists it, D14) or {@code steward}, and its signer has standing, through a chain of at most
 * {@value WarrantRules#MAX_CHAIN} grants. A grant or book counts only while its signer has standing, so a revoked
 * signer's books and grants lapse with it (D15). Only peers sign (D21): an {@code agent:} officer holds the data rights
 * and signs nothing. The view is computed by iterating "standing gives the counted records, the counted records give
 * standing" to a fixed point; two signers that revoke each other in a loop never reach one, and then only the standing
 * both of the last two rounds agree on counts (fail closed).
 *
 * <p><b>Before the book.</b> Until a book counts, every space is {@code closed} (D27): only the founder's agents act,
 * and every other write is refused as {@code no-book}, not struck, and judged again when the book moves the view. The
 * {@code warrants} space keeps its own rule, so the book and the grants from signers with standing still arrive.
 *
 * <p><b>Cost.</b> The view is recompiled when a record is offered and when the clock passes the earliest
 * {@code notBefore} or {@code notAfter} it depends on; a judgement is lookups in the compiled view
 * (AZ-Q-PERF-01). The index holds at most {@value #MAX_SUBJECTS} subjects and {@value #MAX_PER_ISSUER} grants per
 * subject and signer; an offer past a bound is counted and dropped, and a compile that would pass a bound keeps the
 * last complete view (AZ-J-10). The delegations peers proved are bounded too (D64): a revoked delegation is never
 * kept; a peer that left the view loses its proof at its delegation's expiry, once no live grant has named any of its
 * subjects for {@link #UNGRANTED_GRACE}, and past {@link #maxProvedPeers()} ({@value #DEFAULT_MAX_PROVED_PEERS} by
 * default), the least recently proven first, each counted. A present peer's proof stays but for revocation. The
 * clean-up runs in the compile, so on a hint, a grant change and the warrants tick; it needs no thread.
 *
 * <p>Thread-safe. Listeners ({@link #onChange}) run on the thread whose offer or judgement moved the view, outside the
 * index's lock; they must be quick and must not call into a space.
 */
public final class WarrantsIndex {

    /** The most subjects the index holds grants for (AZ-J-10). */
    public static final int MAX_SUBJECTS = 4096;
    /** The most grants kept per subject and signer: the newest of them. */
    public static final int MAX_PER_ISSUER = 4;
    /** The most books kept per signer: the newest of them. */
    public static final int MAX_BOOKS_PER_ISSUER = 4;
    /** The most signers whose books the index keeps. */
    public static final int MAX_BOOK_ISSUERS = 64;
    /** The most peers whose proved delegations the index keeps by default, per group (D64). */
    public static final int DEFAULT_MAX_PROVED_PEERS = 4096;
    /** How long a departed peer's proof stays while no live grant names any of its subjects (D64). */
    public static final java.time.Duration UNGRANTED_GRACE = java.time.Duration.ofHours(1);
    /** The rounds of the standing fixed point before the fail-closed intersection. */
    static final int MAX_ROUNDS = 2 * WarrantRules.MAX_CHAIN + 4;

    /** The local name an authorizer judges a bare peer under: its peer and delegation subjects, never an agent's. */
    public static final String PEER_ASKS = "*";

    /** The schema name of {@link SpaceCredential}, a reserved kind. */
    public static final String CREDENTIAL_TYPE = SpaceCredential.class.getName() + "#v1";

    /** What one offer did. */
    public enum Offer {
        /** Added; the view may have moved. */
        ADDED,
        /** Already held. */
        KNOWN,
        /** Not a valid record of this group: bad signature, other group. */
        INVALID,
        /** Over a bound of the index: counted and dropped. */
        BOUND
    }

    /**
     * A decision about one act of one agent.
     *
     * @param permitted whether the act counts
     * @param reason    the refusal reason (AZ-E-07), or null when permitted
     * @param explain   the explanation: the posture, the roles checked and why
     * @param officer   whether the agent acted as an officer
     */
    public record Decision(boolean permitted, String reason, String explain, boolean officer) {
        static Decision allow(String explain, boolean officer) {
            return new Decision(true, null, explain, officer);
        }

        static Decision refuse(String reason, String explain) {
            return new Decision(false, reason, explain, false);
        }
    }

    /**
     * The verdict on one book or grant written into the {@code warrants} space.
     *
     * @param counts  whether it is admitted
     * @param reason  the refusal reason, or null
     * @param strikes whether the refusal is witnessed misbehaviour (a forgery), not late evidence
     * @param explain the explanation
     */
    public record RecordVerdict(boolean counts, String reason, boolean strikes, String explain) {
    }

    /** The standing of one signer: its role and its distance from the founder. */
    public record SignerStanding(Standing standing, int depth) {
    }

    /** The compiled view. Immutable. */
    private record View(RoleBook book,
                        Map<PeerId, SignerStanding> standing,
                        Map<String, RoleGrant> newest,
                        Map<String, RoleGrant> lapsedNewer,
                        Set<String> officers,
                        Map<String, List<Permission>> rolePermissions,
                        Map<PeerId, Set<String>> liveDelegations,
                        long validFrom,
                        long validUntil,
                        long generation,
                        boolean contested) {
    }

    private final GroupId group;
    private final PeerId founder;
    private final Refusals refusals;
    private final Predicate<PeerId> signerRevoked;
    private final Predicate<PeerId> present;
    private final Predicate<ProvedDelegation> proofRevoked;
    private volatile int maxProvedPeers = DEFAULT_MAX_PROVED_PEERS;
    private final AtomicLong provedEvictedByCap = new AtomicLong();
    private final AtomicLong provedDroppedUngranted = new AtomicLong();
    private final AtomicLong provedDroppedExpired = new AtomicLong();

    /** Books by signer, newest last; guarded by this. */
    private final Map<PeerId, List<RoleBook>> books = new HashMap<>();
    /** Grants by subject, then by signer, newest last; guarded by this. */
    private final Map<String, Map<PeerId, List<RoleGrant>>> grants = new HashMap<>();
    /**
     * Delegation subjects each peer proved, each with its delegation's expiry and signer; replaced per peer. A subject
     * counts only before its expiry on the space clock (AZ-J-09, J-06), and only while its signer is the founder or a
     * key the counted book trusts (D25). Bounded per group (D64, {@link #sweepDelegations(long, Map)}).
     */
    private final Map<PeerId, Map<String, ProvedDelegation>> delegations = new java.util.concurrent.ConcurrentHashMap<>();
    /** The peers in {@link #delegations}, the least recently proven first; guarded by this (D64). */
    private final java.util.LinkedHashMap<PeerId, Long> provenOrder = new java.util.LinkedHashMap<>();
    /** Since when each departed peer's proof has had no live grant naming any of its subjects; guarded by this. */
    private final Map<PeerId, Long> ungrantedSince = new HashMap<>();

    /**
     * One delegation a peer proved (AZ-J-09, D25).
     *
     * @param subject      the {@code delegation:<hash>} subject
     * @param notAfter     the delegation's expiry
     * @param signerKeyHex  the signer's raw Ed25519 key as lower-case hex, or null when the founder signed it
     * @param credentialHex the SHA-256 of the delegated credential that proved it, as lower-case hex, or null when not
     *                      known: a revocation of that credential drops the proof (D64)
     * @param person        the {@code person:<hex>} a person-bound delegation binds its credentials to (SPEC §5.1,
     *                      v0.1.45), or null: attribution only, never a subject this proof proves
     */
    public record ProvedDelegation(String subject, java.time.Instant notAfter, String signerKeyHex,
                                   String credentialHex, String person) {
        public ProvedDelegation {
            Objects.requireNonNull(subject, "subject");
            Objects.requireNonNull(notAfter, "notAfter");
            person = ai.badmonkey.agentspaces.peering.node.JoinCredentials.personOf(person).orElse(null);
        }

        /** A proof whose delegation binds no person. */
        public ProvedDelegation(String subject, java.time.Instant notAfter, String signerKeyHex, String credentialHex) {
            this(subject, notAfter, signerKeyHex, credentialHex, null);
        }

        /** A proof whose credential is not known. */
        public ProvedDelegation(String subject, java.time.Instant notAfter, String signerKeyHex) {
            this(subject, notAfter, signerKeyHex, null, null);
        }

        /** Whether it proves its subject at an instant under a book: live, and signed by the founder or a trusted key. */
        boolean provesAt(long nowMillis, RoleBook book) {
            return nowMillis < notAfter.toEpochMilli()
                    && (signerKeyHex == null || (book != null && book.trustsDelegationKey(signerKeyHex)));
        }
    }
    private final List<Runnable> listeners = new CopyOnWriteArrayList<>();
    private final AtomicLong boundHits = new AtomicLong();
    private final AtomicLong compiles = new AtomicLong();
    private long generation;
    private boolean dirty = true;
    private volatile View view;

    /**
     * An empty index for one group.
     *
     * @param group   the warranted group
     * @param founder the group's founder, the root of standing
     */
    public WarrantsIndex(GroupId group, PeerId founder) {
        this(group, founder, peer -> false);
    }

    /**
     * An empty index for one group whose revoked peers have no standing.
     *
     * @param group         the warranted group
     * @param founder       the group's founder, the root of standing
     * @param signerRevoked whether the group revoked a peer (its revocations): a revoked signer has no standing
     */
    public WarrantsIndex(GroupId group, PeerId founder, Predicate<PeerId> signerRevoked) {
        this(group, founder, signerRevoked, peer -> true, proof -> false);
    }

    /**
     * An empty index for one group that bounds its table of proved delegations (D64).
     *
     * @param group             the warranted group
     * @param founder           the group's founder, the root of standing
     * @param signerRevoked     whether the group revoked a peer (its revocations): a revoked signer has no standing
     * @param present           whether a peer is in the group's view now (or is this node): a present peer's proof is
     *                          never dropped but by revocation
     * @param proofRevoked      whether the group revoked what a proof stands on: its delegation, or the credential
     *                          that proved it
     */
    public WarrantsIndex(GroupId group, PeerId founder, Predicate<PeerId> signerRevoked, Predicate<PeerId> present,
                         Predicate<ProvedDelegation> proofRevoked) {
        this.group = Objects.requireNonNull(group, "group");
        this.founder = Objects.requireNonNull(founder, "founder");
        this.signerRevoked = Objects.requireNonNull(signerRevoked, "signerRevoked");
        this.present = Objects.requireNonNull(present, "present");
        this.proofRevoked = Objects.requireNonNull(proofRevoked, "proofRevoked");
        this.refusals = new Refusals(group.value());
        this.view = new View(null, Map.of(founder, new SignerStanding(Standing.FOUNDER, 0)), Map.of(), Map.of(),
                Set.of(), Map.of(), Map.of(), Long.MIN_VALUE, Long.MIN_VALUE, 0, false);
    }

    /** The group. */
    public GroupId group() {
        return group;
    }

    /** The founder, the root of standing. */
    public PeerId founder() {
        return founder;
    }

    /** The refusal and officer counters of this group (AZ-E-07, E-08, E-14). */
    public Refusals refusals() {
        return refusals;
    }

    // ---------------------------------------------------------------- offers

    /**
     * Offers a book: kept when it verifies and names this group.
     *
     * @param book      the book
     * @param nowMillis the space clock
     * @return what the offer did
     */
    public Offer offer(RoleBook book, long nowMillis) {
        Objects.requireNonNull(book, "book");
        if (!group.equals(book.group()) || !book.verifies()) {
            return Offer.INVALID;
        }
        Offer result;
        synchronized (this) {
            List<RoleBook> held = books.get(book.issuer());
            if (held == null && books.size() >= MAX_BOOK_ISSUERS) {
                boundHits.incrementAndGet();
                return Offer.BOUND;
            }
            if (held == null) {
                held = new ArrayList<>();
                books.put(book.issuer(), held);
            }
            if (held.contains(book)) {
                return Offer.KNOWN;
            }
            held.add(book);
            held.sort(RoleBook.NEWEST);
            if (held.size() > MAX_BOOKS_PER_ISSUER) {
                held.removeFirst();
            }
            result = held.contains(book) ? Offer.ADDED : Offer.KNOWN;
            dirty = true;
        }
        refresh(nowMillis);
        return result;
    }

    /**
     * Offers a grant: kept when it verifies and names this group.
     *
     * @param grant     the grant
     * @param nowMillis the space clock
     * @return what the offer did
     */
    public Offer offer(RoleGrant grant, long nowMillis) {
        Offer result = add(grant);
        if ((result == Offer.ADDED || result == Offer.KNOWN) && inSpace(grant) && result == Offer.KNOWN) {
            fire(); // a hinted grant now read from the space: its grantee may drop it from the hint
        }
        if (result == Offer.ADDED) {
            refresh(nowMillis);
        }
        return result;
    }

    /** Grants this replica holds as entries of the {@code warrants} space (bounded with the index). */
    private final Set<RoleGrant> spaceHeld = java.util.concurrent.ConcurrentHashMap.newKeySet();

    private boolean inSpace(RoleGrant grant) {
        if (spaceHeld.size() >= MAX_SUBJECTS * MAX_PER_ISSUER) {
            spaceHeld.clear(); // bounded: a grant forgotten here only rides a hint again
        }
        return spaceHeld.add(grant);
    }

    /**
     * Whether this replica holds the grant as an entry of the {@code warrants} space, where every member reads it: such
     * a grant need not ride its grantee's hint (AZ-Q-PERF-02).
     *
     * @param grant the grant
     * @return whether it came from the space
     */
    public boolean heldInSpace(RoleGrant grant) {
        return spaceHeld.contains(grant);
    }

    /**
     * Offers the grants of a member's {@value WarrantRules#ROLES_HINT} hint (AZ-J-01, J-04).
     *
     * @param grants    the hint's grants
     * @param nowMillis the space clock
     * @return how many were added
     */
    public int offerHint(List<RoleGrant> grants, long nowMillis) {
        int added = 0;
        for (RoleGrant grant : grants) {
            if (add(grant) == Offer.ADDED) {
                added++;
            }
        }
        if (added > 0) {
            refresh(nowMillis);
        }
        return added;
    }

    private Offer add(RoleGrant grant) {
        Objects.requireNonNull(grant, "grant");
        if (!group.equals(grant.group()) || !grant.verifies()) {
            return Offer.INVALID;
        }
        synchronized (this) {
            Map<PeerId, List<RoleGrant>> bySigner = grants.get(grant.subject());
            if (bySigner == null && grants.size() >= MAX_SUBJECTS && !forgetOneUnstood()) {
                boundHits.incrementAndGet();
                return Offer.BOUND;
            }
            if (bySigner == null) {
                bySigner = new HashMap<>();
                grants.put(grant.subject(), bySigner);
            }
            List<RoleGrant> held = bySigner.computeIfAbsent(grant.issuer(), k -> new ArrayList<>());
            if (held.contains(grant)) {
                return Offer.KNOWN;
            }
            held.add(grant);
            held.sort(RoleGrant.NEWEST);
            if (held.size() > MAX_PER_ISSUER) {
                held.removeFirst();
            }
            if (!held.contains(grant)) {
                return Offer.KNOWN; // older than every grant kept from this signer for this subject
            }
            dirty = true;
            return Offer.ADDED;
        }
    }

    /**
     * At the subject bound, forgets one subject no signer with standing has named, so a flood from signers without
     * standing never crowds out a real grant (AZ-J-10). Under the lock.
     *
     * @return whether a subject was forgotten
     */
    private boolean forgetOneUnstood() {
        Map<PeerId, SignerStanding> standing = view.standing();
        var it = grants.entrySet().iterator();
        while (it.hasNext()) {
            Map<PeerId, List<RoleGrant>> bySigner = it.next().getValue();
            boolean stood = false;
            for (PeerId signer : bySigner.keySet()) {
                if (standing.containsKey(signer)) {
                    stood = true;
                    break;
                }
            }
            if (!stood) {
                it.remove();
                return true;
            }
        }
        return false;
    }

    /**
     * Records the delegation subjects a peer proved under delegations the founder signed (AZ-J-09). Replaces what the
     * peer proved before. Each counts until its expiry (AZ-J-06).
     *
     * @param peer      the peer
     * @param subjects  its {@code delegation:<hash>} subjects, each with its delegation's expiry, possibly empty
     * @param nowMillis the space clock
     */
    public void proveDelegations(PeerId peer, Map<String, java.time.Instant> subjects, long nowMillis) {
        List<ProvedDelegation> proofs = new ArrayList<>();
        if (subjects != null) {
            subjects.forEach((subject, notAfter) -> proofs.add(new ProvedDelegation(subject, notAfter, null)));
        }
        proveDelegations(peer, proofs, nowMillis);
    }

    /**
     * Records the delegations a peer proved (AZ-J-09, D25): each delegated credential it presents under a delegation the
     * founder or another key signed. Replaces what the peer proved before. A subject counts until its delegation's
     * expiry, judged on the space clock as a grant's {@code notAfter} is (AZ-J-06), and, for a signer other than the
     * founder, only while the counted book names the signer's key in {@code delegationKeys}: a book that drops the key
     * ends its delegations at once.
     *
     * @param peer      the peer
     * @param proofs    its delegations, possibly empty
     * @param nowMillis the space clock
     */
    public void proveDelegations(PeerId peer, java.util.Collection<ProvedDelegation> proofs, long nowMillis) {
        Objects.requireNonNull(peer, "peer");
        Map<String, ProvedDelegation> next = new java.util.TreeMap<>();
        if (proofs != null) {
            for (ProvedDelegation p : proofs) {
                if (proofRevoked.test(p)) {
                    continue; // D64: a revoked delegation is never kept
                }
                ProvedDelegation held = next.get(p.subject());
                // the same delegation presented twice: the founder's signature, else the one that lives longer
                if (held == null || (held.signerKeyHex() != null && p.signerKeyHex() == null)
                        || (Objects.equals(held.signerKeyHex(), p.signerKeyHex()) && p.notAfter().isAfter(held.notAfter()))) {
                    next.put(p.subject(), p);
                }
            }
        }
        Map<String, ProvedDelegation> before;
        synchronized (this) {
            before = next.isEmpty() ? delegations.remove(peer) : delegations.put(peer, Map.copyOf(next));
            provenOrder.remove(peer); // D64: proven now, so the most recently proven
            ungrantedSince.remove(peer);
            if (!next.isEmpty()) {
                provenOrder.put(peer, nowMillis);
            }
            boolean evicted = evictPastCap(peer);
            if (!evicted && Objects.equals(before == null ? Map.of() : before, next)) {
                return; // only a changed proof moves the view
            }
            dirty = true; // its expiry is a bound of the view
        }
        refresh(nowMillis); // fires when the subjects live now moved
    }

    /**
     * The delegation subjects a peer proved that prove now: before their delegation's expiry, and signed by the founder
     * or a key the counted book trusts.
     */
    public Set<String> delegationsOf(PeerId peer, long nowMillis) {
        return liveDelegations(peer, nowMillis, view(nowMillis).book());
    }

    private Set<String> liveDelegations(PeerId peer, long nowMillis, RoleBook book) {
        Map<String, ProvedDelegation> proved = delegations.get(peer);
        if (proved == null) {
            return Set.of();
        }
        Set<String> live = new TreeSet<>();
        proved.forEach((subject, p) -> {
            if (p.provesAt(nowMillis, book)) {
                live.add(subject);
            }
        });
        return live;
    }

    /**
     * The person a peer is bound to now (SPEC §5.1, v0.1.45, {@code boundPerson}): the person its person-bound
     * delegations name, when each of them proves now (before its {@code notAfter} on the space clock, signed by the
     * founder or a key the counted book lists in {@code delegationKeys}), the group revoked neither the delegation nor
     * the credential that proved it, and they all name the same person; empty otherwise. Attribution only: the
     * binding is not a subject, so it grants no role, permission, standing or read, and {@code person:} grants stay
     * looked up only.
     *
     * @param peer      the peer
     * @param nowMillis the space clock
     * @return the {@code person:<hex>}, or empty
     */
    public Optional<String> boundPerson(PeerId peer, long nowMillis) {
        Map<String, ProvedDelegation> proved = delegations.get(Objects.requireNonNull(peer, "peer"));
        if (proved == null) {
            return Optional.empty();
        }
        RoleBook book = view(nowMillis).book();
        String bound = null;
        for (ProvedDelegation p : proved.values()) {
            if (p.person() == null || !p.provesAt(nowMillis, book) || proofRevoked.test(p)) {
                continue;
            }
            if (bound == null) {
                bound = p.person();
            } else if (!bound.equals(p.person())) {
                return Optional.empty(); // two persons bind no one
            }
        }
        return Optional.ofNullable(bound);
    }

    /** The delegation subjects a peer proved whose delegation has expired at an instant. */
    private Set<String> expiredDelegationsOf(PeerId peer, long nowMillis) {
        Map<String, ProvedDelegation> proved = delegations.get(peer);
        if (proved == null) {
            return Set.of();
        }
        Set<String> out = new TreeSet<>();
        proved.forEach((subject, p) -> {
            if (nowMillis >= p.notAfter().toEpochMilli()) {
                out.add(subject);
            }
        });
        return out;
    }

    /** The delegation subjects a peer proved under a signer the counted book does not trust (D25). */
    private Set<String> untrustedDelegationsOf(PeerId peer, long nowMillis, RoleBook book) {
        Map<String, ProvedDelegation> proved = delegations.get(peer);
        if (proved == null) {
            return Set.of();
        }
        Set<String> out = new TreeSet<>();
        proved.forEach((subject, p) -> {
            if (nowMillis < p.notAfter().toEpochMilli() && !p.provesAt(nowMillis, book)) {
                out.add(subject);
            }
        });
        return out;
    }

    /**
     * Sets the most peers whose proved delegations this index keeps (D64); {@value #DEFAULT_MAX_PROVED_PEERS} by
     * default. Past it the least recently proven departed peer's proof is dropped first.
     *
     * @param max at least 1
     */
    public void maxProvedPeers(int max) {
        if (max < 1) {
            throw new IllegalArgumentException("maxProvedPeers must be at least 1: " + max);
        }
        maxProvedPeers = max;
    }

    /** The most peers whose proved delegations this index keeps (D64). */
    public int maxProvedPeers() {
        return maxProvedPeers;
    }

    /**
     * Runs the clean-up of the proved delegations now (D64), as a hint, a grant change and the warrants tick do.
     *
     * @param nowMillis the space clock
     */
    public void sweepDelegations(long nowMillis) {
        synchronized (this) {
            dirty = true; // the clean-up runs in the compile, beside the grants it reads
        }
        refresh(nowMillis);
    }

    /** How many peers' proved delegations the index holds (D64). */
    public synchronized int provedPeerCount() {
        return delegations.size();
    }

    /**
     * Past the cap, drops the least recently proven departed peers' proofs, never a present peer's or the one just
     * proven (D64). Under the lock.
     *
     * @param keep the peer just proven, or null
     * @return whether a proof was dropped
     */
    private boolean evictPastCap(PeerId keep) {
        int max = maxProvedPeers;
        boolean evicted = false;
        var it = provenOrder.keySet().iterator();
        while (delegations.size() > max && it.hasNext()) {
            PeerId eldest = it.next();
            if (eldest.equals(keep) || present.test(eldest)) {
                continue; // a live writer's proof stays: the view bounds how many there are
            }
            it.remove();
            delegations.remove(eldest);
            ungrantedSince.remove(eldest);
            provedEvictedByCap.incrementAndGet();
            evicted = true;
        }
        return evicted;
    }

    /**
     * The clean-up of the proved delegations (D64), run in each compile under the lock: a revoked delegation goes
     * whoever proved it; a departed peer's proof goes at its delegation's expiry, once no live grant has named any of
     * its subjects for {@link #UNGRANTED_GRACE}, and past the cap. A present peer's proof stays (but for revocation),
     * so no live writer's admission changes; it goes when the peer leaves the view.
     *
     * @param now    the space clock
     * @param newest the counted grants
     */
    private void sweepDelegations(long now, Map<String, RoleGrant> newest) {
        if (delegations.isEmpty()) {
            return;
        }
        java.time.Instant at = java.time.Instant.ofEpochMilli(now);
        for (PeerId peer : List.copyOf(delegations.keySet())) {
            Map<String, ProvedDelegation> proved = delegations.get(peer);
            boolean here = present.test(peer);
            Map<String, ProvedDelegation> kept = new TreeMap<>();
            for (Map.Entry<String, ProvedDelegation> e : proved.entrySet()) {
                if (proofRevoked.test(e.getValue())) {
                    continue; // revocation wins, present or not
                }
                if (!here && now >= e.getValue().notAfter().toEpochMilli()) {
                    provedDroppedExpired.incrementAndGet();
                    continue;
                }
                kept.put(e.getKey(), e.getValue());
            }
            if (!here && !kept.isEmpty() && !anyGranted(kept.keySet(), newest, at)) {
                Long since = ungrantedSince.putIfAbsent(peer, now);
                if (since != null && now - since >= UNGRANTED_GRACE.toMillis()) {
                    kept.clear();
                    provedDroppedUngranted.incrementAndGet();
                }
            } else {
                ungrantedSince.remove(peer);
            }
            if (kept.isEmpty()) {
                delegations.remove(peer);
                provenOrder.remove(peer);
                ungrantedSince.remove(peer);
            } else if (kept.size() != proved.size()) {
                delegations.put(peer, Map.copyOf(kept));
            }
        }
        evictPastCap(null);
    }

    /** Whether a counted grant that names a role and has not passed its {@code notAfter} names any of the subjects. */
    private static boolean anyGranted(Set<String> subjects, Map<String, RoleGrant> newest, java.time.Instant at) {
        for (String subject : subjects) {
            RoleGrant g = newest.get(subject);
            // D65: a grant that names roles keeps counting for the acts stamped in its span, which can still arrive up to a
            // grant's longest span after it ended, so the proof that links the peer to the subject stays that long
            if (g != null && !g.revokes() && at.isBefore(g.notAfter().plus(WarrantRules.MAX_GRANT_LIFETIME))) {
                return true;
            }
        }
        return false;
    }

    /** How many departed peers' proofs the cap evicted, the least recently proven first (D64). */
    public long provedEvictedByCap() {
        return provedEvictedByCap.get();
    }

    /** How many departed peers' proofs were dropped because no live grant named any of their subjects (D64). */
    public long provedDroppedUngranted() {
        return provedDroppedUngranted.get();
    }

    /** How many departed peers' delegation proofs were dropped at their delegation's expiry (D64). */
    public long provedDroppedExpired() {
        return provedDroppedExpired.get();
    }

    /**
     * Registers a listener run whenever the view moves: a new book or grant counts, a signer gains or loses standing,
     * a grant starts or stops being live, a peer proves a delegation.
     *
     * @param listener the listener
     * @return closes the registration
     */
    public AutoCloseable onChange(Runnable listener) {
        listeners.add(Objects.requireNonNull(listener, "listener"));
        return () -> listeners.remove(listener);
    }

    /** How many offers a bound refused (AZ-J-10). */
    public long boundHits() {
        return boundHits.get();
    }

    /** How many times the view was compiled. */
    public long compiles() {
        return compiles.get();
    }

    /** How many grants the index holds, every signer's. */
    public synchronized int grantCount() {
        int n = 0;
        for (Map<PeerId, List<RoleGrant>> bySigner : grants.values()) {
            for (List<RoleGrant> list : bySigner.values()) {
                n += list.size();
            }
        }
        return n;
    }

    /** How many subjects the index holds grants for. */
    public synchronized int subjectCount() {
        return grants.size();
    }

    // ---------------------------------------------------------------- the view

    /** The compiled view at an instant: recompiled when an offer moved it or the clock passed one of its bounds. */
    private View view(long nowMillis) {
        View v = view;
        if (nowMillis >= v.validFrom && nowMillis < v.validUntil) {
            return v;
        }
        return refresh(nowMillis);
    }

    private View refresh(long nowMillis) {
        View before;
        View after;
        synchronized (this) {
            before = view;
            if (!dirty && nowMillis >= before.validFrom && nowMillis < before.validUntil) {
                return before;
            }
            after = compile(nowMillis);
            view = after;
            dirty = false;
        }
        if (moved(before, after)) {
            fire();
        }
        return after;
    }

    private static boolean moved(View a, View b) {
        return a.book != b.book || !a.standing.equals(b.standing) || !a.newest.equals(b.newest)
                || !a.officers.equals(b.officers) || !liveSubjects(a).equals(liveSubjects(b))
                || !a.liveDelegations.equals(b.liveDelegations);
    }

    private static Set<String> liveSubjects(View v) {
        return v.newest.keySet(); // liveness moves through validUntil; the listener re-reads
    }

    private void fire() {
        for (Runnable listener : listeners) {
            try {
                listener.run();
            } catch (RuntimeException e) {
                System.getLogger(WarrantsIndex.class.getName()).log(System.Logger.Level.WARNING,
                        "a warrants listener threw", e);
            }
        }
    }

    /** Compiles the view under the index's lock. */
    private View compile(long now) {
        compiles.incrementAndGet();
        Map<PeerId, SignerStanding> standing = Map.of(founder, new SignerStanding(Standing.FOUNDER, 0));
        Map<PeerId, SignerStanding> previous = null;
        RoleBook book = null;
        Map<String, RoleGrant> newest = Map.of();
        boolean converged = false;
        for (int round = 0; round < MAX_ROUNDS; round++) {
            book = selectBook(standing);
            newest = newestGrants(standing);
            Map<PeerId, SignerStanding> next = deriveStanding(book, newest, now);
            if (next.equals(standing)) {
                converged = true;
                break;
            }
            previous = standing;
            standing = next;
        }
        boolean contested = false;
        if (!converged) {
            // Two signers revoking each other in a loop: only the standing both of the last two rounds agree on counts.
            Map<PeerId, SignerStanding> agreed = new HashMap<>();
            for (Map.Entry<PeerId, SignerStanding> e : standing.entrySet()) {
                if (previous != null && e.getValue().equals(previous.get(e.getKey()))) {
                    agreed.put(e.getKey(), e.getValue());
                }
            }
            agreed.put(founder, new SignerStanding(Standing.FOUNDER, 0));
            standing = Map.copyOf(agreed);
            book = selectBook(standing);
            newest = newestGrants(standing);
            contested = true;
        }
        if (newest.size() > MAX_SUBJECTS && view.generation > 0) {
            boundHits.incrementAndGet();
            return view; // keep the last complete view (AZ-J-10)
        }
        Set<String> officers = new TreeSet<>();
        for (Map.Entry<String, RoleGrant> e : newest.entrySet()) {
            RoleGrant g = e.getValue();
            if (g.names(Role.OFFICER) && g.liveAt(java.time.Instant.ofEpochMilli(now)) && book != null
                    && book.lists(e.getKey())) {
                SignerStanding signer = standing.get(g.issuer());
                if (signer != null && (signer.standing() == Standing.FOUNDER || signer.standing() == Standing.OFFICER)
                        && signer.depth() < WarrantRules.MAX_CHAIN) {
                    officers.add(e.getKey());
                }
            }
        }
        Map<String, RoleGrant> lapsedNewer = lapsedNewer(newest, standing);
        Map<String, List<Permission>> rolePermissions = new HashMap<>();
        if (book != null) {
            book.roles().forEach((name, role) -> rolePermissions.put(name, role.grants()));
        }
        sweepDelegations(now, newest); // D64: bounded lazily, as hints, grants and the tick move the view
        Map<PeerId, Set<String>> liveDelegations = new HashMap<>();
        for (PeerId peer : delegations.keySet()) {
            Set<String> live = liveDelegations(peer, now, book);
            if (!live.isEmpty()) {
                liveDelegations.put(peer, Set.copyOf(live));
            }
        }
        long[] bounds = bounds(now);
        generation++;
        return new View(book, Map.copyOf(standing), Map.copyOf(newest), Map.copyOf(lapsedNewer),
                Set.copyOf(officers), Map.copyOf(rolePermissions), Map.copyOf(liveDelegations), bounds[0], bounds[1],
                generation, contested);
    }

    /** The newest book whose signer has standing, walking every such book oldest first (D23 needs the one before). */
    private RoleBook selectBook(Map<PeerId, SignerStanding> standing) {
        List<RoleBook> candidates = new ArrayList<>();
        for (Map.Entry<PeerId, List<RoleBook>> e : books.entrySet()) {
            if (standing.containsKey(e.getKey())) {
                candidates.addAll(e.getValue());
            }
        }
        candidates.sort(RoleBook.NEWEST);
        RoleBook counted = null;
        for (RoleBook b : candidates) {
            Standing s = standing.get(b.issuer()).standing();
            if (WarrantRules.refusalAfter(b, s, counted).isEmpty()) {
                counted = b;
            }
        }
        return counted;
    }

    /**
     * Per subject, the grant that counts: of each signer with standing, its newest grant its rules allow; then, oldest
     * first, each replaces the one counted before it only when it outranks it (D46, {@link WarrantRules#replaceRefusal}).
     * A newer grant that does not outrank the counted one is dropped, and the counted one keeps counting. Every replica
     * folds the same grants in the same order, so they agree.
     */
    private Map<String, RoleGrant> newestGrants(Map<PeerId, SignerStanding> standing) {
        Map<String, RoleGrant> out = new HashMap<>();
        for (Map.Entry<String, Map<PeerId, List<RoleGrant>>> e : grants.entrySet()) {
            List<RoleGrant> candidates = new ArrayList<>(e.getValue().size());
            for (Map.Entry<PeerId, List<RoleGrant>> bySigner : e.getValue().entrySet()) {
                SignerStanding s = standing.get(bySigner.getKey());
                if (s == null) {
                    continue;
                }
                List<RoleGrant> list = bySigner.getValue();
                for (int i = list.size() - 1; i >= 0; i--) {
                    RoleGrant g = list.get(i);
                    if (WarrantRules.refusal(g, s.standing()).isEmpty()) {
                        candidates.add(g);
                        break; // the newest from this signer that its rules allow
                    }
                }
            }
            candidates.sort(RoleGrant.NEWEST);
            RoleGrant counted = null;
            for (RoleGrant g : candidates) {
                if (counted == null || WarrantRules.replaceRefusal(standing.get(counted.issuer()).standing(), counted.roles(),
                        standing.get(g.issuer()).standing(), g.roles()).isEmpty()) {
                    counted = g;
                }
            }
            if (counted != null) {
                out.put(e.getKey(), counted);
            }
        }
        return out;
    }

    /** Standing from the counted book and grants: a tree rooted at the founder, at most MAX_CHAIN grants deep. */
    private Map<PeerId, SignerStanding> deriveStanding(RoleBook book, Map<String, RoleGrant> newest, long now) {
        java.time.Instant at = java.time.Instant.ofEpochMilli(now);
        Map<PeerId, SignerStanding> out = new HashMap<>();
        out.put(founder, new SignerStanding(Standing.FOUNDER, 0));
        for (int depth = 1; depth <= WarrantRules.MAX_CHAIN; depth++) {
            boolean grew = false;
            for (Map.Entry<String, RoleGrant> e : newest.entrySet()) {
                String subject = e.getKey();
                if (!WarrantRules.isPeerSubject(subject)) {
                    continue; // D21: only peers sign
                }
                PeerId peer = PeerId.of(subject.substring(WarrantRules.PEER_PREFIX.length()));
                if (out.containsKey(peer) || signerRevoked.test(peer)) {
                    continue;
                }
                RoleGrant g = e.getValue();
                if (!g.liveAt(at)) {
                    continue;
                }
                SignerStanding signer = out.get(g.issuer());
                if (signer == null || signer.depth() != depth - 1) {
                    continue;
                }
                boolean signerIsOfficer = signer.standing() == Standing.FOUNDER || signer.standing() == Standing.OFFICER;
                if (g.names(Role.OFFICER) && signerIsOfficer && book != null && book.lists(subject)) {
                    out.put(peer, new SignerStanding(Standing.OFFICER, depth));
                    grew = true;
                } else if (g.names(Role.STEWARD)) {
                    // an officer grant the book does not list gives no standing; only steward does below officer
                    out.put(peer, new SignerStanding(Standing.STEWARD, depth));
                    grew = true;
                }
            }
            if (!grew) {
                break;
            }
        }
        return Map.copyOf(out);
    }

    /** Per subject, the newest grant from a signer without standing that is newer than the counted one, for explain. */
    private Map<String, RoleGrant> lapsedNewer(Map<String, RoleGrant> newest, Map<PeerId, SignerStanding> standing) {
        Map<String, RoleGrant> out = new HashMap<>();
        for (Map.Entry<String, Map<PeerId, List<RoleGrant>>> e : grants.entrySet()) {
            RoleGrant counted = newest.get(e.getKey());
            for (Map.Entry<PeerId, List<RoleGrant>> bySigner : e.getValue().entrySet()) {
                if (standing.containsKey(bySigner.getKey()) || bySigner.getValue().isEmpty()) {
                    continue;
                }
                RoleGrant g = bySigner.getValue().getLast();
                if ((counted == null || RoleGrant.NEWEST.compare(g, counted) > 0)
                        && (out.get(e.getKey()) == null || RoleGrant.NEWEST.compare(g, out.get(e.getKey())) > 0)) {
                    out.put(e.getKey(), g);
                }
            }
        }
        return out;
    }

    /**
     * The instants between which the view's liveness does not move: from the latest boundary already passed to the
     * earliest still ahead, over every grant held (a grant that becomes live may change standing and the counted
     * grants).
     */
    private long[] bounds(long now) {
        long from = Long.MIN_VALUE;
        long until = Long.MAX_VALUE;
        for (Map<PeerId, List<RoleGrant>> bySigner : grants.values()) {
            for (List<RoleGrant> list : bySigner.values()) {
                for (RoleGrant g : list) {
                    long start = g.notBefore().minus(WarrantRules.MAX_DRIFT).toEpochMilli();
                    long end = g.notAfter().toEpochMilli();
                    for (long edge : new long[] {start, end}) {
                        if (edge > now) {
                            until = Math.min(until, edge);
                        } else {
                            from = Math.max(from, edge);
                        }
                    }
                }
            }
        }
        for (Map<String, ProvedDelegation> proved : delegations.values()) {
            for (ProvedDelegation p : proved.values()) { // a delegation's expiry moves which subjects a peer proves
                long edge = p.notAfter().toEpochMilli();
                if (edge > now) {
                    until = Math.min(until, edge);
                } else {
                    from = Math.max(from, edge);
                }
            }
        }
        return new long[] {from, until};
    }

    // ---------------------------------------------------------------- reading the view

    /** The newest valid book from a signer with standing, or empty before any. */
    public Optional<RoleBook> book(long nowMillis) {
        return Optional.ofNullable(view(nowMillis).book());
    }

    /** The version of the counted book, 0 before any. */
    public long bookVersion(long nowMillis) {
        RoleBook b = view(nowMillis).book();
        return b == null ? 0 : b.version();
    }

    /** The standing of a signer at an instant. */
    public Standing standing(PeerId signer, long nowMillis) {
        SignerStanding s = view(nowMillis).standing().get(signer);
        return s == null ? Standing.NONE : s.standing();
    }

    /** Every signer with standing, and its role and depth. */
    public Map<PeerId, SignerStanding> signers(long nowMillis) {
        return view(nowMillis).standing();
    }

    /** The newest counted grant for a subject, live or not, or empty. */
    public Optional<RoleGrant> grant(String subject, long nowMillis) {
        return Optional.ofNullable(view(nowMillis).newest().get(subject));
    }

    /** Every subject's newest counted grant. */
    public Map<String, RoleGrant> grants(long nowMillis) {
        return view(nowMillis).newest();
    }

    /** Whether the last compile found two signers revoking each other in a loop and failed closed. */
    public boolean contested(long nowMillis) {
        return view(nowMillis).contested();
    }

    /**
     * The officers (AZ-M-11, D14, D17): the founder, then every subject the counted book lists whose newest grant is
     * live, names {@code officer} and comes from the founder or an officer with standing.
     *
     * @param nowMillis the space clock
     * @return the officer subjects, the founder first
     */
    public List<String> officers(long nowMillis) {
        List<String> out = new ArrayList<>();
        out.add(WarrantRules.peerSubject(founder));
        out.addAll(view(nowMillis).officers());
        return out;
    }

    /**
     * The subjects an agent is judged under at an instant: its peer, itself, and each delegation its peer proved that
     * has not expired (§3.8, AZ-J-09).
     *
     * @param agent     the agent
     * @param nowMillis the space clock
     * @return the subjects
     */
    public List<String> subjectsOf(AgentId agent, long nowMillis) {
        return subjectsOf(agent, nowMillis, view(nowMillis));
    }

    private List<String> subjectsOf(AgentId agent, long nowMillis, View v) {
        List<String> out = new ArrayList<>(3);
        out.add(WarrantRules.peerSubject(agent.peer()));
        if (!PEER_ASKS.equals(agent.localName())) {
            out.add(WarrantRules.agentSubject(agent));
        }
        out.addAll(liveDelegations(agent.peer(), nowMillis, v.book()));
        return out;
    }

    /** Whether the agent holds {@code officer} now: the founder's agents, or a listed subject with a live grant. */
    public boolean isOfficer(AgentId agent, long nowMillis) {
        return isOfficer(agent, view(nowMillis));
    }

    private boolean isOfficer(AgentId agent, View v) {
        if (agent.peer().equals(founder)) {
            return true;
        }
        if (v.officers().isEmpty()) {
            return false;
        }
        return v.officers().contains(WarrantRules.peerSubject(agent.peer()))
                || (!PEER_ASKS.equals(agent.localName()) && v.officers().contains(WarrantRules.agentSubject(agent)));
    }

    // ---------------------------------------------------------------- read secrecy (D29)

    /** Per-peer answers of the view they were computed under (D29), dropped when the view moves. */
    private record PeerAnswers(View view, java.util.concurrent.ConcurrentHashMap<String, Boolean> answers) {
    }

    /** The most per-peer answers kept for one view; past it an answer is computed afresh each time. */
    static final int PEER_ANSWERS_MAX = 65_536;

    private volatile PeerAnswers peerAnswers;

    /**
     * Whether a peer reads a space now, as a holder judges whom it serves (SPEC §7.5a <em>Read secrecy</em>, D29a): the
     * founder and every officer peer do (an officer listed by its peer subject or by any of its agents); in a space that
     * is not {@code closed} every peer does; in a {@code closed} space a peer does when its peer subject, a delegation it
     * proved that proves now, or the subject of any of its agents holds a live counted grant of a role with
     * {@code read} on the space for every kind ({@code read <space>} or {@code read *}), or with {@code take} on it of
     * any kind, own or any (D29g: take implies serving). A {@code read} limited to one kind serves no stream, since a
     * stream carries every kind. {@code warrants} is read by every peer. Before any book
     * counts every space is {@code closed} (D27), so only the founder reads.
     *
     * @param peer      the peer
     * @param space     the space
     * @param nowMillis the space clock
     * @return whether it reads
     */
    public boolean peerReads(PeerId peer, String space, long nowMillis) {
        return peerMay(peer, Permission.READ, space, nowMillis);
    }

    /**
     * Whether a peer may write into a space now by its roles (D29b), as {@link #peerReads} judges, with {@code write}
     * of any kind, own or any. A {@code closed} space's writer without {@code read} is a drop box.
     *
     * @param peer      the peer
     * @param space     the space
     * @param nowMillis the space clock
     * @return whether it may write
     */
    public boolean peerWrites(PeerId peer, String space, long nowMillis) {
        return peerMay(peer, Permission.WRITE, space, nowMillis);
    }

    private boolean peerMay(PeerId peer, String verb, String space, long nowMillis) {
        Objects.requireNonNull(peer, "peer");
        Objects.requireNonNull(space, "space");
        View v = view(nowMillis);
        PeerAnswers cache = peerAnswers;
        if (cache == null || cache.view() != v) {
            cache = new PeerAnswers(v, new java.util.concurrent.ConcurrentHashMap<>());
            peerAnswers = cache;
        }
        String key = verb + '\u0000' + space + '\u0000' + peer.value();
        Boolean known = cache.answers().get(key);
        if (known != null) {
            return known;
        }
        boolean may = computePeerMay(v, peer, verb, space, nowMillis);
        if (cache.answers().size() < PEER_ANSWERS_MAX) {
            cache.answers().put(key, may);
        }
        return may;
    }

    private boolean computePeerMay(View v, PeerId peer, String verb, String space, long nowMillis) {
        if (WarrantRules.SPACE.equals(space)) {
            return Permission.READ.equals(verb) || peer.equals(founder); // every member reads warrants
        }
        if (peer.equals(founder)) {
            return true;
        }
        for (String officer : v.officers()) {
            if (WarrantRules.namesSigner(officer, peer)) {
                return true;
            }
        }
        if (postureOf(v.book(), space) != Posture.CLOSED) {
            return true;
        }
        java.time.Instant at = java.time.Instant.ofEpochMilli(nowMillis);
        List<String> subjects = new ArrayList<>();
        for (String subject : v.newest().keySet()) {
            if (WarrantRules.namesSigner(subject, peer)) {
                subjects.add(subject);
            }
        }
        subjects.addAll(v.liveDelegations().getOrDefault(peer, Set.of()));
        for (String subject : subjects) {
            RoleGrant g = v.newest().get(subject);
            if (g == null || !g.liveAt(at)) {
                continue;
            }
            for (String role : g.roles()) {
                for (Permission p : v.rolePermissions().getOrDefault(role, List.of())) {
                    if (!p.isOperation() && coversSpace(p, space) && grantsServing(verb, p)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * Whether a permission counts toward a peer's {@code verb} on a closed space for serving (D29a, D29g): for
     * {@code read}, a {@code read} without a kind, or a {@code take} of any kind, own or any (a peer that may take is served
     * as a reader, since it cannot take what its replica cannot see); for {@code write}, a {@code write} of any kind.
     */
    private static boolean grantsServing(String verb, Permission p) {
        if (Permission.READ.equals(verb)) {
            return Permission.READ.equals(p.verb()) && p.kind() == null || Permission.TAKE.equals(p.verb());
        }
        return verb.equals(p.verb());
    }

    /**
     * The roles an agent holds now: the union of the live counted grants of its subjects, with {@code member} unless
     * {@code observer} is the only role (AZ-M-07), and {@code officer} for an officer.
     *
     * @param agent     the agent
     * @param nowMillis the space clock
     * @return the role names, sorted
     */
    public Set<String> roles(AgentId agent, long nowMillis) {
        View v = view(nowMillis);
        Set<String> granted = granted(agent, v, nowMillis);
        Set<String> out = new TreeSet<>(granted);
        if (isOfficer(agent, v)) {
            out.add(Role.OFFICER.wire());
        } else {
            out.remove(Role.OFFICER.wire());
        }
        if (!observerOnly(granted)) {
            out.add(Role.MEMBER.wire());
        }
        return out;
    }

    /**
     * The roles a person holds now (SPEC §7.5a, Person subjects, draft, 2026-12-20): of the
     * counted grant of its {@code person:} subject, when it is live, each role the counted book defines as a custom role
     * that carries no permission. A lookup only: no agent, peer or delegation is ever judged under a person subject
     * ({@link #subjectsOf}), so a person grant admits no write, take or read, gives no standing and never rides the
     * {@value WarrantRules#ROLES_HINT} hint. An app asks it at each act, so a revocation counts from the next act.
     *
     * @param subject   a {@code person:} subject ({@link WarrantRules#personSubject})
     * @param nowMillis the space clock
     * @return the role names, sorted; empty with no live grant or no counted book
     * @throws IllegalArgumentException when the subject is not a {@code person:} subject
     */
    public Set<String> personRoles(String subject, long nowMillis) {
        if (!WarrantRules.isPersonSubject(subject)) {
            throw new IllegalArgumentException("not a person: subject: " + subject);
        }
        View v = view(nowMillis);
        RoleGrant g = v.newest().get(subject);
        if (g == null || g.revokes() || v.book() == null || !g.liveAt(java.time.Instant.ofEpochMilli(nowMillis))) {
            return Set.of();
        }
        Set<String> out = new TreeSet<>();
        for (String role : g.roles()) {
            if (WarrantRules.personRole(role, v.book())) {
                out.add(role);
            }
        }
        return java.util.Collections.unmodifiableSet(out);
    }

    /**
     * The latest {@code notAfter} of every grant this index holds for a subject, from any signer, counted or not: how
     * long a revocation of the subject must be kept (task 3fd3cc49; SPEC §7.5a draft), so a replica that joins later
     * never finds the revoked grant without its revocation.
     *
     * @param subject the subject
     * @return the instant, or empty when the index holds no grant for it
     */
    public synchronized Optional<java.time.Instant> heldUntil(String subject) {
        Map<PeerId, List<RoleGrant>> bySigner = grants.get(subject);
        if (bySigner == null) {
            return Optional.empty();
        }
        java.time.Instant latest = null;
        for (List<RoleGrant> list : bySigner.values()) {
            for (RoleGrant g : list) {
                if (latest == null || g.notAfter().isAfter(latest)) {
                    latest = g.notAfter();
                }
            }
        }
        return Optional.ofNullable(latest);
    }

    private Set<String> granted(AgentId agent, View v, long nowMillis) {
        return granted(agent, v, nowMillis, 0);
    }

    /**
     * The roles an agent holds for an act (srad/authorization.md D65): of each of its subjects' counted grants, one live
     * on the judge's clock, or one that names roles and was live at the act's own time ({@code actMillis}, at most the
     * judge's clock; 0 for an act judged as it happens). A grant that names no role, a revocation, counts for no act.
     */
    private Set<String> granted(AgentId agent, View v, long nowMillis, long actMillis) {
        java.time.Instant at = java.time.Instant.ofEpochMilli(nowMillis);
        java.time.Instant act = actMillis <= 0 ? null : java.time.Instant.ofEpochMilli(actMillis);
        Set<String> roles = new TreeSet<>();
        for (String subject : subjectsOf(agent, nowMillis, v)) {
            RoleGrant g = v.newest().get(subject);
            if (g != null && WarrantRules.countsFor(g, at, act)) {
                roles.addAll(g.roles());
            }
        }
        return roles;
    }

    private static boolean observerOnly(Set<String> granted) {
        Set<String> rest = new HashSet<>(granted);
        rest.remove(Role.MEMBER.wire());
        return rest.size() == 1 && rest.contains(Role.OBSERVER.wire());
    }

    // ---------------------------------------------------------------- judging

    /**
     * Judges one act of one agent on one entry (AZ-E-01 to E-03, E-14; §3.2 to §3.4): an officer may do anything; a
     * reserved kind needs a permission naming it; an attested tag needs {@code stamp} for it; otherwise the space's
     * posture gives a member what §3.2 says and the agent's roles add their permissions.
     *
     * @param agent     the acting agent
     * @param verb      {@link Permission#READ}, {@link Permission#WRITE} or {@link Permission#TAKE}
     * @param space     the space
     * @param kind      the entry's schema name, or null when unknown (a read of the space, a claim before its record)
     * @param own       whether the entry is the agent's own
     * @param tags      the entry's tags (a write's), never null
     * @param nowMillis the space clock
     * @return the decision
     */
    public Decision judge(AgentId agent, String verb, String space, String kind, boolean own, Map<String, String> tags,
                          long nowMillis) {
        return judge(agent, verb, space, kind, own, tags, nowMillis, 0);
    }

    /**
     * As above, for an act stamped at {@code actMillis} (srad/authorization.md D65): a merged entry's write, renewal or
     * completion, or a merged take claim. A grant that names roles and was live at the act's time counts for it even
     * after it ended, so what a party did while it held the role still merges here after the party retired; a
     * revocation, a grant that names no role, counts for no act. 0 judges the act as it happens.
     *
     * @param actMillis the act's own time, or 0
     */
    public Decision judge(AgentId agent, String verb, String space, String kind, boolean own, Map<String, String> tags,
                          long nowMillis, long actMillis) {
        Objects.requireNonNull(agent, "agent");
        Objects.requireNonNull(verb, "verb");
        Objects.requireNonNull(space, "space");
        View v = view(nowMillis);
        String whose = own ? Permission.OWN : Permission.ANY;
        if (isOfficer(agent, v)) {
            return Decision.allow("officer: every right", true);
        }
        Set<String> granted = granted(agent, v, nowMillis, actMillis);
        boolean member = !observerOnly(granted);
        RoleBook book = v.book();
        Posture posture = postureOf(book, space);
        boolean reserved = reserved(kind);
        List<String> attested = book == null ? List.of() : book.attestedOf(space);
        List<String> claimed = new ArrayList<>();
        if (Permission.WRITE.equals(verb) && !attested.isEmpty()) {
            for (String key : tags.keySet()) {
                if (attested.contains(key)) {
                    claimed.add(key);
                }
            }
            Collections.sort(claimed);
        }
        boolean byPosture = !reserved && (member ? posture.memberMay(verb, whose)
                : Permission.READ.equals(verb) && posture != Posture.CLOSED);
        Permission covering = null;
        boolean spaceNamed = false;
        boolean ownOnly = false;
        search:
        for (String role : granted) {
            List<Permission> perms = v.rolePermissions().get(role);
            if (perms == null) {
                continue;
            }
            for (Permission p : perms) {
                if (p.isOperation() || !verb.equals(p.verb()) || !coversSpace(p, space)) {
                    continue;
                }
                spaceNamed = true;
                if (!coversKind(p, kind)) {
                    continue;
                }
                if (!Permission.ANY.equals(p.whose()) && !own) {
                    ownOnly = true;
                    continue;
                }
                covering = p;
                break search;
            }
        }
        boolean acts = byPosture || covering != null;
        boolean stamps = claimed.isEmpty() || stampsAll(v, granted, space, kind, claimed);
        String needed = neededText(verb, space, kind, Permission.WRITE.equals(verb) ? Permission.OWN : whose, claimed);
        if (acts && stamps) {
            return Decision.allow(explainAllow(posture, granted, covering, member), false);
        }
        String holders = holders(v, verb, space, kind, own, claimed);
        String reason;
        if (acts) {
            reason = "stamp";
        } else {
            reason = refusalReason(agent, v, nowMillis, reserved, spaceNamed, ownOnly, granted, posture);
        }
        String explain = needed + " needs " + holders + "; posture " + posture.wire() + (member ? "" : ", observer only")
                + "; roles " + (granted.isEmpty() ? "none" : String.join(",", granted)) + "; book "
                + (book == null ? "none" : "v" + book.version()) + reasonDetail(reason, agent, v, nowMillis);
        return Decision.refuse(reason, explain);
    }

    /**
     * A space's posture under the counted book. Before any book counts, every space is {@code closed} (D27, closed
     * until the book arrives): only the founder, the standing root and the only officer without a book, acts, so a
     * member's write that reaches this replica ahead of the book is refused (never struck) and judged again when the
     * book arrives and the view moves.
     *
     * @param book  the counted book, or null before any
     * @param space the space
     * @return the posture
     */
    static Posture postureOf(RoleBook book, String space) {
        return book == null ? Posture.CLOSED : book.postureOf(space);
    }

    private boolean stampsAll(View v, Set<String> granted, String space, String kind, List<String> claimed) {
        Set<String> covered = new HashSet<>();
        for (String role : granted) {
            List<Permission> perms = v.rolePermissions().get(role);
            if (perms == null) {
                continue;
            }
            for (Permission p : perms) {
                if (Permission.WRITE.equals(p.verb()) && p.stamp() != null && coversSpace(p, space) && coversKind(p, kind)) {
                    covered.addAll(p.stamp());
                }
            }
        }
        return covered.containsAll(claimed);
    }

    private String refusalReason(AgentId agent, View v, long now, boolean reserved, boolean spaceNamed, boolean ownOnly,
                                 Set<String> granted, Posture posture) {
        java.time.Instant at = java.time.Instant.ofEpochMilli(now);
        List<String> subjects = subjectsOf(agent, now, v);
        for (String subject : subjects) {
            RoleGrant lapsed = v.lapsedNewer().get(subject);
            if (lapsed != null) {
                return "standing";
            }
        }
        for (String subject : subjects) {
            RoleGrant g = v.newest().get(subject);
            if (g != null && !g.revokes() && !at.isBefore(g.notAfter())) {
                return "expired";
            }
        }
        for (String subject : expiredDelegationsOf(agent.peer(), now)) {
            RoleGrant g = v.newest().get(subject);
            if (g != null && !g.revokes()) {
                return "expired"; // the grant may be live, but the delegation that proved the subject is not
            }
        }
        for (String subject : untrustedDelegationsOf(agent.peer(), now, v.book())) {
            RoleGrant g = v.newest().get(subject);
            if (g != null && !g.revokes()) {
                return "standing"; // D25: the delegation's signer is no key the counted book trusts
            }
        }
        if (v.book() == null) {
            return "no-book"; // D27: closed until the book arrives
        }
        long bookVersion = v.book().version();
        for (String subject : subjects) {
            RoleGrant g = v.newest().get(subject);
            if (g != null && g.book() > bookVersion) {
                return "late-book";
            }
        }
        if (ownOnly) {
            return "others";
        }
        if (spaceNamed || reserved) {
            return "kind";
        }
        if (granted.isEmpty()) {
            return "no-grant";
        }
        return "posture";
    }

    private String reasonDetail(String reason, AgentId agent, View v, long nowMillis) {
        return switch (reason) {
            case "standing" -> {
                for (String subject : subjectsOf(agent, nowMillis, v)) {
                    RoleGrant lapsed = v.lapsedNewer().get(subject);
                    if (lapsed != null) {
                        yield "; the newest grant for " + subject + " (v" + lapsed.version() + ") is from "
                                + lapsed.issuer().display() + ", which has no standing";
                    }
                }
                Set<String> untrusted = untrustedDelegationsOf(agent.peer(), nowMillis, v.book());
                yield untrusted.isEmpty() ? "" : "; the delegation that proves " + String.join(",", untrusted)
                        + " was signed by a key the book does not trust (delegationKeys)";
            }
            case "expired" -> expiredDelegationsOf(agent.peer(), nowMillis).stream()
                    .anyMatch(d -> v.newest().containsKey(d))
                    ? "; the delegation that proves the granted subject has expired"
                    : "; the newest grant has passed notAfter";
            case "late-book" -> "; a grant names a newer book than this replica holds";
            case "no-book" -> "; this replica holds no counted role book yet, so every space is closed until it"
                    + " arrives (D27)";
            default -> "";
        };
    }

    private String explainAllow(Posture posture, Set<String> granted, Permission covering, boolean member) {
        if (covering != null) {
            return "allowed by " + covering.text() + " (roles " + String.join(",", granted) + ")";
        }
        return "allowed by posture " + posture.wire() + (member ? "" : " (observer)");
    }

    /** Who holds a permission covering the act: the book's custom roles that do, and officer. */
    private String holders(View v, String verb, String space, String kind, boolean own, List<String> claimed) {
        Set<String> names = new TreeSet<>();
        for (Map.Entry<String, List<Permission>> e : v.rolePermissions().entrySet()) {
            for (Permission p : e.getValue()) {
                if (!p.isOperation() && verb.equals(p.verb()) && coversSpace(p, space) && coversKind(p, kind)
                        && (own || Permission.ANY.equals(p.whose()))
                        && (claimed.isEmpty() || (p.stamp() != null && p.stamp().containsAll(claimed)))) {
                    names.add(e.getKey());
                }
            }
        }
        names.add(Role.OFFICER.wire());
        return "role " + String.join(" or ", names);
    }

    /**
     * Judges an {@code op} question (AZ-E-05): whether the agent's roles hold {@code op <operation>} for the scope, and
     * whether the book names the operation at all (when it does not, the group's other authorizer answers).
     *
     * @param agent     the agent
     * @param operation the operation's name
     * @param scope     the scope, or empty
     * @param nowMillis the space clock
     * @return empty when the book names no {@code op} permission for the operation; else whether the agent holds one
     */
    public Optional<Boolean> judgeOperation(AgentId agent, String operation, String scope, long nowMillis) {
        View v = view(nowMillis);
        boolean named = false;
        for (List<Permission> perms : v.rolePermissions().values()) {
            for (Permission p : perms) {
                if (p.isOperation() && p.op().equals(operation)) {
                    named = true;
                }
            }
        }
        if (!named) {
            return Optional.empty();
        }
        if (isOfficer(agent, v)) {
            return Optional.of(true);
        }
        for (String role : granted(agent, v, nowMillis)) {
            for (Permission p : v.rolePermissions().getOrDefault(role, List.of())) {
                if (p.isOperation() && p.op().equals(operation)
                        && (p.scope() == null || p.scope().equals(scope))) {
                    return Optional.of(true);
                }
            }
        }
        return Optional.of(false);
    }

    /**
     * Judges a book or grant written into the {@code warrants} space by an agent (AZ-M-06, M-10 to M-12): it must
     * verify, name this group, be signed by the writer's own peer, and come from a signer whose standing allows it. A
     * forgery strikes; a signer without standing (yet) is late evidence and does not.
     *
     * <p>Accepted as built (D31, see the package documentation). <i>Only a forgery strikes:</i> a record that can never
     * count (bad signature, another group, or a writer other than its signer) is witnessed misbehaviour; a record
     * whose signer lacks standing, or that breaks a signer rule, may be valid once the signer's own grant arrives, so it
     * is dropped and counted without a strike. <i>A signer writes its own records:</i> the issuer must be the writer's
     * peer, so a member cannot re-insert another's signed record; grants that travel by other hands use the
     * {@code aspace:roles} hint.
     *
     * @param value     the decoded entry
     * @param writer    the agent that wrote the entry
     * @param nowMillis the space clock
     * @return the verdict
     */
    public RecordVerdict judgeRecord(Object value, AgentId writer, long nowMillis) {
        if (value instanceof RoleBook b) {
            if (!group.equals(b.group()) || !b.verifies() || !b.issuer().equals(writer.peer())) {
                return new RecordVerdict(false, "forged", true, "a role book that does not verify, names another group"
                        + " or was written by a peer other than its signer");
            }
            View v = view(nowMillis);
            Standing s = standingOf(v, b.issuer());
            Optional<String> refusal = WarrantRules.refusalAfter(b, s, v.book());
            return refusal.map(r -> new RecordVerdict(false, reasonOf(r), false, r))
                    .orElseGet(() -> new RecordVerdict(true, null, false, "book v" + b.version() + " from a " + s));
        }
        if (value instanceof RoleGrant g) {
            if (!group.equals(g.group()) || !g.verifies() || !g.issuer().equals(writer.peer())) {
                return new RecordVerdict(false, "forged", true, "a role grant that does not verify, names another group"
                        + " or was written by a peer other than its signer");
            }
            View v = view(nowMillis);
            Standing s = standingOf(v, g.issuer());
            Optional<String> refusal = WarrantRules.refusal(g, s);
            RoleGrant counted = v.newest().get(g.subject());
            if (refusal.isEmpty() && counted != null && RoleGrant.NEWEST.compare(g, counted) > 0) {
                // D46: a newer grant that does not outrank the counted one never counts; it verifies, so no strike
                refusal = WarrantRules.replaceRefusal(standingOf(v, counted.issuer()), counted.roles(), s, g.roles());
            }
            return refusal.map(r -> new RecordVerdict(false, reasonOf(r), false, r))
                    .orElseGet(() -> new RecordVerdict(true, null, false, "grant v" + g.version() + " for "
                            + g.subject() + " from a " + s));
        }
        return new RecordVerdict(false, "forged", true, "an entry of a reserved warrants kind that does not decode");
    }

    private Standing standingOf(View v, PeerId signer) {
        SignerStanding s = v.standing().get(signer);
        return s == null ? Standing.NONE : s.standing();
    }

    /** The refusal's reason word: the text before its first colon. */
    static String reasonOf(String refusal) {
        int colon = refusal.indexOf(':');
        return colon < 0 ? refusal : refusal.substring(0, colon);
    }

    // ---------------------------------------------------------------- matching

    /** Whether a permission's space covers a space: the same name, or {@code *} for every space but warrants. */
    static boolean coversSpace(Permission p, String space) {
        if (Permission.EVERY_SPACE.equals(p.space())) {
            return !WarrantRules.SPACE.equals(space);
        }
        return p.space().equals(space);
    }

    /**
     * Whether a permission's kind covers an entry's schema name: no kind covers every kind but the reserved ones; a
     * kind covers the same schema name, or one whose tail after a {@code .}, {@code $} or {@code /} boundary it names
     * ({@code Order#v1} covers {@code com.example.Order#v1}; {@code ChatMessage} covers
     * {@code https://example.org/a2ui/v1/ChatMessage}; D36, {@link Permission#kindCovers}).
     */
    static boolean coversKind(Permission p, String kind) {
        if (p.kind() == null) {
            return !reserved(kind);
        }
        return kindMatches(p.kind(), kind);
    }

    static boolean kindMatches(String named, String kind) {
        return Permission.kindCovers(named, kind);
    }

    /** Whether a schema name is one of the reserved kinds: the two warrants records and the space credential. */
    public static boolean reserved(String kind) {
        return kind != null && (kind.equals(WarrantRules.BOOK_TYPE) || kind.equals(WarrantRules.GRANT_TYPE)
                || kind.equals(CREDENTIAL_TYPE));
    }

    /**
     * The permission a refusal says the act needs, as canonical text. It never throws on entry data (D36): a kind no
     * permission can express is left out, and a space or tag no permission can hold is written as it is, since the
     * text only explains a refusal that is counted either way.
     */
    static String neededText(String verb, String space, String kind, String whose, List<String> claimed) {
        List<String> stamp = claimed.isEmpty() ? null : claimed;
        String named = Permission.namingKind(kind); // D36: the kind as a refusal names it, or null
        try {
            return Permission.of(verb, space, named, whose, stamp).text();
        } catch (IllegalArgumentException inexpressible) {
            StringBuilder out = new StringBuilder(verb).append(' ').append(space);
            if (named != null) {
                out.append('/').append(named);
            }
            out.append(' ').append(whose);
            if (stamp != null) {
                out.append(' ').append(Permission.STAMP).append(' ').append(String.join(",", stamp));
            }
            return out.toString();
        }
    }

    @Override
    public String toString() {
        View v = view;
        return "WarrantsIndex[group=" + group.value() + ", book=" + (v.book() == null ? "none" : "v" + v.book().version())
                + ", signers=" + v.standing().size() + ", subjects=" + v.newest().size() + "]";
    }

    /** For tests: a stable digest of the view (the book, the standing and the counted grants), to compare replicas. */
    public String digest(long nowMillis) {
        View v = view(nowMillis);
        Map<String, String> out = new TreeMap<>();
        out.put("book", v.book() == null ? "none" : v.book().version() + "/" + v.book().issuer().value()
                + "/" + Arrays.hashCode(v.book().sig()));
        v.standing().forEach((p, s) -> out.put("s:" + p.value(), s.standing() + "@" + s.depth()));
        v.newest().forEach((subject, g) -> out.put("g:" + subject, g.version() + "/" + g.issuer().value()
                + "/" + g.roles()));
        out.put("officers", String.join(",", new LinkedHashSet<>(v.officers())));
        return out.toString();
    }

}
