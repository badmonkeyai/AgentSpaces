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

import ai.badmonkey.agentspaces.api.ad.CredentialRevocation;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.hlc.HlcTimestamp;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.JoinCredentials;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.warrants.GrantSource;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * One warranted group on one node (srad/authorization.md §3.7, §6.2; AZ-J-01 to J-09, J-06, AZ-M-13): the group's
 * {@link WarrantsIndex}, its {@code warrants} space, the {@value WarrantRules#ROLES_HINT} hints in both directions, the
 * {@value WarrantRules#AUTHZ_HINT}{@code =1} capability, the delegation proofs, the renewer, and the {@code Warrants}
 * view an application, an officer or a steward uses ({@link #roles}, {@link #permits}, {@link #officers},
 * {@link #explain}, {@link #onChange}, {@link #writeBook}, {@link #grant}, {@link #revoke}).
 *
 * <p>The order of a join: {@link #prepare} before joining (the capability, its requirement, and the grants of the
 * {@link GrantSource}s in the self-advertisement), then {@link #create} once the group's runtime exists, then the
 * {@code warrants} space built with {@link #admission(String)} and {@link #schemaRegistry()} (D49) and {@link #attach}ed
 * before any other space of the group, whose spaces each take {@link #admission(String)}.
 *
 * <p>Only a group with a signed founding can be warranted (AZ-M-13): the founder roots standing. The starter refuses a
 * group founded from text; a caller wiring this by hand checks {@link GroupRuntime#founding()} itself.
 */
public final class GroupWarrants implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(GroupWarrants.class.getName());

    /** How often a signer renews the grants it issued: daily (D8). */
    public static final Duration RENEW_EVERY = Duration.ofDays(1);
    /** How often the renewer looks: hourly. */
    static final Duration RENEW_CHECK = Duration.ofHours(1);
    /** A book is re-written at two thirds of its 365-day lease (AZ-J-06). */
    public static final Duration BOOK_RENEW_AFTER = WarrantRules.BOOK_LEASE.multipliedBy(2).dividedBy(3);

    private final PeerNode node;
    private final GroupRuntime runtime;
    private final PeerIdentity identity;
    private final InstantSource clock;
    private final WarrantsIndex index;
    private final List<RoleGrant> sourced;
    private final List<String> credentialHints;
    private final BiConsumer<PeerId, Map<String, String>> hintListener = this::onHints;
    private final Consumer<CredentialRevocation> revocationListener = this::onRevocation;
    private volatile AutoCloseable leaveListener;
    private volatile boolean closed;
    private final AutoCloseable indexListener;
    private volatile ReplicatedSpace space;
    private volatile String publishedHint;
    private volatile AutoCloseable renewer;
    private volatile Instant lastBookWrite;

    private GroupWarrants(PeerNode node, GroupRuntime runtime, PeerIdentity identity, InstantSource clock,
                          List<RoleGrant> sourced, List<String> credentialHints) {
        this.credentialHints = credentialHints;
        this.node = node;
        this.runtime = runtime;
        this.identity = identity;
        this.clock = clock;
        GroupAdvertisement ad = runtime.advertisement();
        this.index = new WarrantsIndex(runtime.id(), ad.issuer(), peer -> runtime.revocations().revoked(peer),
                this::inView, this::proofRevoked);
        this.sourced = List.copyOf(sourced);
        long now = clock.millis();
        index.offerHint(this.sourced, now);
        this.indexListener = index.onChange(this::republish);
        // D29c: a stream of a closed space this node holds no replica of is relayed only to that space's readers
        runtime.gossip().streamGate(this::servingTo);
    }

    /** Whether a peer is this node or in the group's view now: its proved delegations stay (D64). */
    private boolean inView(PeerId peer) {
        return peer.equals(identity.peerId()) || runtime.membership().member(peer).isPresent();
    }

    /**
     * Whether the group revoked what a proof stands on (D64: never kept): the delegation its {@code delegation:<hash>}
     * subject names, or the delegated credential that proved it.
     */
    private boolean proofRevoked(WarrantsIndex.ProvedDelegation proof) {
        return revokedHex(proof.subject().startsWith(WarrantRules.DELEGATION_PREFIX)
                ? proof.subject().substring(WarrantRules.DELEGATION_PREFIX.length()) : null)
                || revokedHex(proof.credentialHex());
    }

    private boolean revokedHex(String hex) {
        if (hex == null) {
            return false;
        }
        try {
            return runtime.credentialRevocations().joinCredentialRevoked(HexFormat.of().parseHex(hex));
        } catch (IllegalArgumentException notHex) {
            return false;
        }
    }

    /**
     * A join credential or a delegation was revoked (D64): the proofs it ends go at once, and the view's move re-judges
     * what was admitted or refused under them (AZ-J-07), with no wait for a hint, a grant change or the tick.
     */
    private void onRevocation(CredentialRevocation revocation) {
        if (closed || !CredentialRevocation.Target.JOIN_CREDENTIAL.equals(revocation.target().kind())) {
            return;
        }
        index.sweepDelegations(clock.millis());
    }

    /**
     * How a stream this node holds no state for is served to a member (D29c): a space's stream ({@code space:<name>})
     * and a ref's push stream ({@code pdt:<space>:<ref>}) as {@link WarrantsIndex#peerReads} judges the space's
     * readers; every other stream, and every space that is not {@code closed}, to everyone.
     *
     * @param streamId the stream
     * @param peer     the member
     * @return the serving
     */
    public ai.badmonkey.agentspaces.peering.gossip.ReconcilableState.Serving servingTo(String streamId, PeerId peer) {
        String space = spaceOf(streamId);
        if (space == null || index.peerReads(peer, space, clock.millis())) {
            return ai.badmonkey.agentspaces.peering.gossip.ReconcilableState.Serving.FULL;
        }
        return ai.badmonkey.agentspaces.peering.gossip.ReconcilableState.Serving.NONE;
    }

    /** The space a gossip stream belongs to, or null for a stream of no space. */
    static String spaceOf(String streamId) {
        if (streamId == null) {
            return null;
        }
        if (streamId.startsWith("space:")) {
            return streamId.substring("space:".length());
        }
        if (streamId.startsWith("pdt:")) {
            int end = streamId.indexOf(':', "pdt:".length());
            return end < 0 ? null : streamId.substring("pdt:".length(), end);
        }
        return null;
    }

    /**
     * Before joining a warranted group (AZ-J-01, J-08): advertise {@code wire.authz=1}, require it of every
     * candidate, and carry the grants the sources hold for this group under {@value WarrantRules#ROLES_HINT}.
     *
     * @param node    the node
     * @param group   the group about to be joined
     * @param sources the grant sources that apply to it
     * @return the grants the sources gave, at most four, newest first
     */
    public static List<RoleGrant> prepare(PeerNode node, GroupId group, List<GrantSource> sources) {
        Objects.requireNonNull(node, "node");
        Objects.requireNonNull(group, "group");
        node.requireMemberHint(group, WarrantRules.AUTHZ_HINT, WarrantRules.AUTHZ_HINT_VALUE);
        node.groupHint(group, WarrantRules.AUTHZ_HINT, WarrantRules.AUTHZ_HINT_VALUE);
        List<RoleGrant> grants = new ArrayList<>();
        for (GrantSource source : sources) {
            for (RoleGrant g : source.grants(group)) {
                // a person: grant never rides the roles hint (SPEC §7.5a, Person subjects)
                if (g.group().equals(group) && g.verifies() && !grants.contains(g) && !WarrantRules.isPersonSubject(g.subject())) {
                    grants.add(g);
                }
            }
        }
        grants.sort(RoleGrant.NEWEST.reversed());
        List<RoleGrant> carried = fitHint(grants);
        node.groupHint(group, WarrantRules.ROLES_HINT, carried.isEmpty() ? null : WarrantRules.hint(carried));
        return carried;
    }

    /**
     * Binds a joined warranted group: builds its index, takes members' hints, and republishes this node's own hint
     * whenever its grants change.
     *
     * @param node     the node
     * @param runtime  the group's runtime
     * @param identity this node's identity, which signs the books and grants it writes
     * @param clock    the space clock
     * @param sourced  the grants {@link #prepare} returned
     * @return the binding
     */
    public static GroupWarrants create(PeerNode node, GroupRuntime runtime, PeerIdentity identity, InstantSource clock,
                                       List<RoleGrant> sourced) {
        return create(node, runtime, identity, clock, sourced, List.of());
    }

    /**
     * As {@link #create(PeerNode, GroupRuntime, PeerIdentity, InstantSource, List)}, proving delegations from more
     * hints than {@code aspace:join} (D25): an application that carries a delegated credential of its own under
     * another hint key names it here, and a peer presenting one there proves its {@code delegation:} subject when the
     * delegation's signer is the founder or a key the role book trusts.
     *
     * @param credentialHints the further hint keys whose values are delegated credentials; the core names none
     */
    public static GroupWarrants create(PeerNode node, GroupRuntime runtime, PeerIdentity identity, InstantSource clock,
                                       List<RoleGrant> sourced, List<String> credentialHints) {
        Objects.requireNonNull(node, "node");
        Objects.requireNonNull(runtime, "runtime");
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(clock, "clock");
        List<String> hints = new ArrayList<>();
        hints.add(JoinCredentials.HINT_KEY);
        for (String key : credentialHints == null ? List.<String>of() : credentialHints) {
            if (key != null && !key.isBlank() && !hints.contains(key.strip())) {
                hints.add(key.strip());
            }
        }
        GroupWarrants warrants = new GroupWarrants(node, runtime, identity, clock,
                sourced == null ? List.of() : sourced, List.copyOf(hints));
        node.onCredentialHints(warrants.hintListener); // hears every member already held, then each change
        runtime.credentialRevocations().addListener(warrants.revocationListener); // D64: a revocation drops at once
        warrants.leaveListener = runtime.onClose(warrants::close); // leaving the group closes its warrants
        return warrants;
    }

    /** The admission every replica of a space of this group asks (D3). */
    public WarrantsAdmission admission(String spaceName) {
        return new WarrantsAdmission(index, spaceName);
    }

    /** The record types of the {@code warrants} space: the role book and the role grant (D49). */
    public static List<Class<?>> recordTypes() {
        return List.of(RoleBook.class, RoleGrant.class);
    }

    /**
     * A schema registry that already knows the {@code warrants} space's record types (D49). Build the space with it
     * (or name {@link #recordTypes()} as its schema hints): the space joins the gossip bus as it is built, before
     * {@link #attach}, and a book or grant that arrived in between with its type unknown decoded to nothing and was
     * judged a forgery, striking its honest signer.
     *
     * @return a new registry with {@link RoleBook} and {@link RoleGrant} registered
     */
    public static ai.badmonkey.agentspaces.api.spi.SchemaRegistry schemaRegistry() {
        ai.badmonkey.agentspaces.api.spi.SchemaRegistry schemas =
                new ai.badmonkey.agentspaces.space.local.SimpleSchemaRegistry();
        recordTypes().forEach(schemas::register);
        return schemas;
    }

    /**
     * Attaches the group's {@code warrants} space, built with {@link #admission(String)} of {@code warrants} and with
     * its record types known from the start ({@link #schemaRegistry()}, D49): every book and grant it already holds is
     * offered to the index, and the renewer starts (AZ-J-03, J-06).
     *
     * @param warrants the space
     * @return this binding
     */
    public GroupWarrants attach(ReplicatedSpace warrants) {
        Objects.requireNonNull(warrants, "warrants");
        if (!WarrantRules.SPACE.equals(warrants.name())) {
            throw new IllegalArgumentException("the warrants space is named " + WarrantRules.SPACE + ": " + warrants.name());
        }
        this.space = warrants;
        long now = clock.millis();
        for (RoleBook book : warrants.readAll(Template.of(RoleBook.class), Integer.MAX_VALUE)) {
            index.offer(book, now);
        }
        for (RoleGrant grant : warrants.readAll(Template.of(RoleGrant.class), Integer.MAX_VALUE)) {
            index.offer(grant, now);
        }
        renewer = runtime.onDueWall("warrants-renewer", clock, this::renewTick);
        republish();
        return this;
    }

    /** The group's index. */
    public WarrantsIndex index() {
        return index;
    }

    /** The group's {@code warrants} space, once attached. */
    public Optional<ReplicatedSpace> space() {
        return Optional.ofNullable(space);
    }

    /** The group's authorizer over this index, with the group's other authorizer for what the book does not name. */
    public WarrantsAuthorizer authorizer(Authorizer fallback) {
        return new WarrantsAuthorizer(index, fallback, clock);
    }

    // ---------------------------------------------------------------- the Warrants view

    /** The roles an agent holds now (AZ-M-07). */
    public Set<String> roles(AgentId agent) {
        return index.roles(agent, clock.millis());
    }

    /** The roles this node's peer holds now. */
    public Set<String> roles() {
        return roles(new AgentId(identity.peerId(), WarrantsIndex.PEER_ASKS));
    }

    /**
     * Whether an agent may act on a space now (AZ-J-03).
     *
     * @param agent the agent
     * @param verb  read, write or take
     * @param space the space
     * @param kind  the entry's schema name, or null for every kind
     * @param own   whether the entries are the agent's own
     * @return whether it may
     */
    public boolean permits(AgentId agent, String verb, String space, String kind, boolean own) {
        return index.judge(agent, verb, space, kind, own, Map.of(), clock.millis()).permitted();
    }

    /** The explanation of a judgement (§5.5): the posture, the roles checked, the book and the reason. */
    public String explain(AgentId agent, String verb, String space, String kind, boolean own) {
        return index.judge(agent, verb, space, kind, own, Map.of(), clock.millis()).explain();
    }

    /** The officers now: the founder first (AZ-M-11). */
    public List<String> officers() {
        return index.officers(clock.millis());
    }

    /** Runs the listener whenever the warrants move (AZ-J-03). */
    public AutoCloseable onChange(Runnable listener) {
        return index.onChange(listener);
    }

    /** The counted book, if any. */
    public Optional<RoleBook> book() {
        return index.book(clock.millis());
    }

    // ---------------------------------------------------------------- writing (officers and stewards)

    /**
     * Signs a book with this node's key and writes it into {@code warrants} under the 365-day lease. The version is the
     * counted book's plus one when the given one is not higher.
     *
     * @param defaultPosture the book's default posture
     * @param officers       the listed officers
     * @param roles          the custom roles
     * @param spaces         the per-space rules
     * @return the signed book written
     * @throws ai.badmonkey.agentspaces.space.SpaceAdmissionException when this node's standing does not allow it
     */
    public RoleBook writeBook(String defaultPosture, List<String> officers, Map<String, RoleBook.CustomRole> roles,
                              Map<String, RoleBook.SpaceRule> spaces) {
        return writeBook(defaultPosture, officers, roles, spaces, null);
    }

    /**
     * As {@link #writeBook(String, List, Map, Map)}, trusting delegation signer keys (D25): a peer presenting a
     * delegated credential under a delegation one of them signed proves its {@code delegation:} subject.
     *
     * @param delegationKeys raw Ed25519 public keys as lower-case hex, or null or empty for none
     */
    public RoleBook writeBook(String defaultPosture, List<String> officers, Map<String, RoleBook.CustomRole> roles,
                              Map<String, RoleBook.SpaceRule> spaces, List<String> delegationKeys) {
        ReplicatedSpace target = requireSpace();
        long now = clock.millis();
        long version = index.bookVersion(now) + 1;
        RoleBook unsigned = new RoleBook(1, runtime.id(), version, stamp(now), defaultPosture, officers, roles, spaces,
                delegationKeys == null || delegationKeys.isEmpty() ? null : delegationKeys,
                identity.peerId(), identity.rawPublicKey(), null);
        RoleBook book = unsigned.withSig(identity.sign(unsigned.signingBytes()));
        target.write(book, Lease.of(WarrantRules.BOOK_LEASE));
        lastBookWrite = Instant.ofEpochMilli(now);
        return book;
    }

    /**
     * Signs a grant with this node's key and writes it into {@code warrants}, as the subject's newest version.
     *
     * @param subject  {@code peer:}, {@code agent:}, {@code delegation:} or {@code person:} (custom roles without permissions only)
     * @param roles    the roles; empty revokes
     * @param lifetime from now; at most 30 days
     * @return the signed grant written
     */
    public RoleGrant grant(String subject, List<String> roles, Duration lifetime) {
        ReplicatedSpace target = requireSpace();
        long now = clock.millis();
        if (WarrantRules.isPersonSubject(subject)) {
            refusePermissionBearing(subject, roles, now);
        }
        if (roles.isEmpty()) {
            return revoke(target, subject, lifetime, now);
        }
        RoleGrant grant = signGrant(subject, roles, lifetime, now);
        write(target, grant, now);
        return grant;
    }

    /**
     * Revokes a subject's roles: a newer grant naming none, for {@link WarrantRules#DEFAULT_GRANT_LIFETIME} or until
     * the latest grant held for the subject would have expired, whichever is later (task 3fd3cc49).
     */
    public RoleGrant revoke(String subject) {
        return grant(subject, List.of(), WarrantRules.DEFAULT_GRANT_LIFETIME);
    }

    /**
     * Task 3fd3cc49 (owner-approved 2026-12-17; SPEC §7.5a draft): a revocation is kept until every grant it revokes
     * would have expired. Its {@code notAfter} reaches the latest {@code notAfter} this replica holds for the subject
     * (at most {@link WarrantRules#MAX_GRANT_LIFETIME} from now, the record's own bound), and its entry's lease reaches
     * that instant even past the bound, so a replica that joins later never finds the revoked grant alone. Before, the
     * revocation lived 7 days while the grant it revoked could live 30.
     */
    private RoleGrant revoke(ReplicatedSpace target, String subject, Duration lifetime, long now) {
        Instant at = Instant.ofEpochMilli(now);
        Instant revoked = index.heldUntil(subject).orElse(at);
        Duration covering = Duration.between(at, revoked);
        Duration life = lifetime;
        if (covering.compareTo(life) > 0) {
            life = covering.compareTo(WarrantRules.MAX_GRANT_LIFETIME) > 0 ? WarrantRules.MAX_GRANT_LIFETIME : covering;
        }
        RoleGrant revocation = signGrant(subject, List.of(), life, now);
        long kept = Math.max(revocation.notAfter().toEpochMilli(), revoked.toEpochMilli()) - now;
        target.write(revocation, Lease.of(Duration.ofMillis(Math.max(1, kept))));
        return revocation;
    }

    /**
     * A {@code person:} grant names custom roles only (SPEC §7.5a, Person subjects): the signer refuses a role
     * the counted book gives permissions, since a person never acts on the fabric. A built-in role is refused by the
     * record itself.
     */
    private void refusePermissionBearing(String subject, List<String> roles, long now) {
        RoleBook book = index.book(now).orElse(null);
        for (String role : roles) {
            RoleBook.CustomRole custom = book == null ? null : book.roles().get(role);
            if (custom != null && !custom.grants().isEmpty()) {
                throw new IllegalArgumentException("a person: grant names custom roles without permissions only; "
                        + role + " carries " + custom.grants().size() + " permission(s) in book v" + book.version()
                        + " (" + subject + ")");
            }
        }
    }

    /**
     * Ends a subject's roles without disowning its past acts (srad/authorization.md D65): a newer grant naming the same
     * roles, from {@link WarrantRules#MAX_GRANT_LIFETIME} ago until now. It counts for no act from now on, and for every
     * act stamped in its span, so what the party did while it held the roles still merges at a replica that hears it
     * late. It is written for the grant's longest span, so it outlives the grant it ends and stays while such acts can
     * arrive. A subject with no counted grant naming roles has nothing to end. Revoke ({@link #revoke}) for cause.
     *
     * @param subject the subject
     * @return the ending grant written, or empty when there was nothing to end
     */
    public Optional<RoleGrant> end(String subject) {
        ReplicatedSpace target = requireSpace();
        long now = clock.millis();
        RoleGrant current = index.grant(subject, now).orElse(null);
        if (current == null || current.revokes()) {
            return Optional.empty();
        }
        Instant until = Instant.ofEpochMilli(now);
        RoleGrant unsigned = new RoleGrant(1, runtime.id(), subject, current.roles(), index.bookVersion(now), current.version() + 1,
                stamp(now), until.minus(WarrantRules.MAX_GRANT_LIFETIME), until, identity.peerId(), identity.rawPublicKey(), null);
        RoleGrant ended = unsigned.withSig(identity.sign(unsigned.signingBytes()));
        target.write(ended, Lease.of(WarrantRules.MAX_GRANT_LIFETIME));
        return Optional.of(ended);
    }

    /**
     * Signs a grant without writing it, for a hint or an invite (AZ-J-02).
     *
     * @param subject  the subject
     * @param roles    the roles
     * @param lifetime from now
     * @return the signed grant
     */
    public RoleGrant signGrant(String subject, List<String> roles, Duration lifetime) {
        return signGrant(subject, roles, lifetime, clock.millis());
    }

    private RoleGrant signGrant(String subject, List<String> roles, Duration lifetime, long now) {
        long version = index.grant(subject, now).map(RoleGrant::version).orElse(0L) + 1;
        Instant at = Instant.ofEpochMilli(now);
        RoleGrant unsigned = new RoleGrant(1, runtime.id(), subject, roles, index.bookVersion(now), version, stamp(now),
                at, at.plus(lifetime), identity.peerId(), identity.rawPublicKey(), null);
        return unsigned.withSig(identity.sign(unsigned.signingBytes()));
    }

    private void write(ReplicatedSpace target, RoleGrant grant, long now) {
        long life = Math.max(1, grant.notAfter().toEpochMilli() - now);
        target.write(grant, Lease.of(Duration.ofMillis(life)));
    }

    private HlcTimestamp stamp(long now) {
        return new HlcTimestamp(now, 0, identity.peerId().value());
    }

    private ReplicatedSpace requireSpace() {
        ReplicatedSpace target = space;
        if (target == null) {
            throw new IllegalStateException("the warrants space of " + runtime.id().value() + " is not attached");
        }
        return target;
    }

    // ---------------------------------------------------------------- the renewer (AZ-J-06, D8)

    /** One look of the renewer, which also runs the proved delegations' clean-up (D64); returns its next due instant. */
    long renewTick(long nowMillis) {
        try {
            index.sweepDelegations(nowMillis);
            renewDue(nowMillis);
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "warrants renewer of " + runtime.id().value() + " failed", e);
        }
        return nowMillis + RENEW_CHECK.toMillis();
    }

    /**
     * Renews what this node signed and is due (AZ-J-06): each live, non-empty grant whose newest counted version this
     * node issued more than a day ago, as a new version with the same roles and lifetime; and the counted book, when
     * this node wrote it and two thirds of its lease have passed.
     *
     * @param nowMillis the space clock
     * @return how many records were written
     */
    public int renewDue(long nowMillis) {
        ReplicatedSpace target = space;
        if (target == null || index.standing(identity.peerId(), nowMillis) == WarrantRules.Standing.NONE) {
            return 0;
        }
        Instant now = Instant.ofEpochMilli(nowMillis);
        int written = 0;
        for (Map.Entry<String, RoleGrant> e : index.grants(nowMillis).entrySet()) {
            RoleGrant g = e.getValue();
            if (!g.issuer().equals(identity.peerId()) || g.revokes() || !g.liveAt(now)
                    || now.isBefore(g.notBefore().plus(RENEW_EVERY))) {
                continue;
            }
            Duration lifetime = Duration.between(g.notBefore(), g.notAfter());
            RoleGrant renewed = signGrant(g.subject(), g.roles(), lifetime, nowMillis);
            try {
                write(target, renewed, nowMillis);
                written++;
            } catch (RuntimeException refused) {
                LOG.log(System.Logger.Level.INFO, "warrants renewer could not renew " + g.subject() + ": "
                        + refused.getMessage());
            }
        }
        RoleBook book = index.book(nowMillis).orElse(null);
        if (book != null && book.issuer().equals(identity.peerId())) {
            Instant last = lastBookWrite != null ? lastBookWrite : Instant.ofEpochMilli(book.issuedAt().physical());
            if (!now.isBefore(last.plus(BOOK_RENEW_AFTER))) {
                target.write(book, Lease.of(WarrantRules.BOOK_LEASE)); // the same signed book under a fresh lease
                lastBookWrite = now;
                written++;
            }
        }
        return written;
    }

    // ---------------------------------------------------------------- hints

    /** A member's hints: its grants, and the delegation its join credential proves (AZ-J-01, J-04, J-09). */
    private void onHints(PeerId peer, Map<String, String> hints) {
        long now = clock.millis();
        String roles = hints.get(WarrantRules.ROLES_HINT);
        if (roles != null) {
            try {
                index.offerHint(WarrantRules.readHint(roles), now);
            } catch (RuntimeException malformed) {
                LOG.log(System.Logger.Level.DEBUG, () -> "a roles hint from " + peer.display() + " does not read: "
                        + malformed.getMessage());
            }
        }
        List<String> credentials = new ArrayList<>();
        for (String key : credentialHints) {
            credentials.add(hints.get(key));
        }
        index.proveDelegations(peer, delegationsOf(peer, credentials), now);
    }

    /**
     * The delegations the credentials prove for a peer, each with its expiry and signer, unless the group revoked the
     * delegation. The index applies the expiry and the signer's trust at each judgement (AZ-J-09, J-06, D25).
     */
    private List<WarrantsIndex.ProvedDelegation> delegationsOf(PeerId peer, List<String> credentials) {
        List<WarrantsIndex.ProvedDelegation> out = new ArrayList<>();
        for (String credential : credentials) {
            JoinCredentials.ProvenDelegation proof = JoinCredentials.provenDelegation(credential, peer,
                    runtime.advertisement());
            if (proof == null || runtime.credentialRevocations().joinCredentialRevoked(proof.hash())) {
                continue;
            }
            byte[] credentialHash = JoinCredentials.hash(credential);
            if (runtime.credentialRevocations().joinCredentialRevoked(credentialHash)) {
                continue; // D64: the credential itself revoked proves nothing either
            }
            out.add(new WarrantsIndex.ProvedDelegation(
                    WarrantRules.DELEGATION_PREFIX + HexFormat.of().formatHex(proof.hash()), proof.notAfter(),
                    proof.founder() ? null : proof.signerKeyHex(), HexFormat.of().formatHex(credentialHash),
                    proof.person()));
        }
        return out;
    }

    /**
     * This node's own delegation (its join credential is a delegated one): judged for its own writes too, and the
     * grants naming it go into its hint.
     *
     * @param credential this node's join credential, or null
     */
    public void ownCredential(String credential) {
        ownCredentials(java.util.Arrays.asList(credential));
    }

    /**
     * This node's own delegated credentials, under {@code aspace:join} and the further credential hints (D25).
     *
     * @param credentials the credentials; nulls are skipped
     */
    public void ownCredentials(List<String> credentials) {
        index.proveDelegations(identity.peerId(), delegationsOf(identity.peerId(), credentials), clock.millis());
        republish();
    }

    /**
     * The person a peer is bound to now (SPEC §5.1, v0.1.45): the person its person-bound delegated credentials name,
     * judged at this call on the space clock (a trusted signer, {@code notAfter} live, neither the delegation nor the
     * credential revoked, one person across them all), or empty. Read-only attribution for an application, such as a
     * store of per-person data that accepts a bound peer's request only for its own person; it grants nothing.
     *
     * @param peer the peer, as an asset invocation's requester names it
     * @return the {@code person:<hex>}, or empty
     */
    public Optional<String> boundPerson(PeerId peer) {
        return index.boundPerson(peer, clock.millis());
    }

    /** The hint keys whose values this group proves delegations from: {@code aspace:join} first. */
    public List<String> credentialHints() {
        return credentialHints;
    }

    /** Republishes this node's hint when its newest grants changed: at most four, within 2 KiB (AZ-J-01). */
    private void republish() {
        long now = clock.millis();
        List<String> mine = index.subjectsOf(new AgentId(identity.peerId(), WarrantsIndex.PEER_ASKS), now);
        List<RoleGrant> grants = new ArrayList<>();
        String agentPrefix = WarrantRules.AGENT_PREFIX + identity.peerId().value() + "/";
        // AZ-Q-PERF-02: a grant every member reads from the warrants space does not ride the hint too; the hint carries
        // what only this peer holds (a grant its launcher or an invite handed it), so idle advertisements stay small
        for (Map.Entry<String, RoleGrant> e : index.grants(now).entrySet()) {
            if ((mine.contains(e.getKey()) || e.getKey().startsWith(agentPrefix)) && !index.heldInSpace(e.getValue())) {
                grants.add(e.getValue());
            }
        }
        for (RoleGrant g : sourced) {
            if (!grants.contains(g) && !index.heldInSpace(g)
                    && index.grant(g.subject(), now).map(c -> RoleGrant.NEWEST.compare(g, c) >= 0).orElse(true)) {
                grants.add(g);
            }
        }
        grants.sort(Comparator.comparing((RoleGrant g) -> g.subject().startsWith(WarrantRules.PEER_PREFIX) ? 0
                : g.subject().startsWith(WarrantRules.DELEGATION_PREFIX) ? 1 : 2).thenComparing(RoleGrant.NEWEST.reversed()));
        List<RoleGrant> carried = fitHint(grants);
        String value = carried.isEmpty() ? null : WarrantRules.hint(carried);
        if (!Objects.equals(value, publishedHint)) {
            publishedHint = value;
            node.groupHint(runtime.id(), WarrantRules.ROLES_HINT, value);
        }
    }

    /** The first grants that fit the hint's bounds: four, 2 KiB. */
    static List<RoleGrant> fitHint(List<RoleGrant> grants) {
        List<RoleGrant> carried = new ArrayList<>(grants.subList(0, Math.min(WarrantRules.MAX_HINT_GRANTS, grants.size())));
        while (!carried.isEmpty()) {
            try {
                WarrantRules.hint(carried);
                return carried;
            } catch (IllegalArgumentException tooLarge) {
                carried.removeLast();
            }
        }
        return carried;
    }

    /** The value this node publishes under {@value WarrantRules#ROLES_HINT}, or null. */
    public String publishedHint() {
        return publishedHint;
    }

    /** The grants the sources gave before join. */
    public List<RoleGrant> sourced() {
        return sourced;
    }

    @Override
    public void close() {
        closed = true;
        node.offCredentialHints(hintListener);
        runtime.credentialRevocations().removeListener(revocationListener); // D64: nothing left in the registry
        runtime.gossip().streamGate(null);
        try {
            AutoCloseable leave = leaveListener;
            if (leave != null) {
                leave.close();
            }
            indexListener.close();
            AutoCloseable r = renewer;
            if (r != null) {
                r.close();
            }
        } catch (Exception ignored) {
            // the registrations close quietly
        }
    }

    @Override
    public String toString() {
        return "GroupWarrants[" + runtime.id().value() + ", " + index + "]";
    }
}
