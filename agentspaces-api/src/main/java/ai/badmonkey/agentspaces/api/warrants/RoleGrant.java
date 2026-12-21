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

package ai.badmonkey.agentspaces.api.warrants;

import ai.badmonkey.agentspaces.common.codec.CanonicalMaps;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.codec.WireRecord;
import ai.badmonkey.agentspaces.common.crypto.Ed25519;
import ai.badmonkey.agentspaces.common.hlc.HlcTimestamp;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.security.PrivateKey;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

import static ai.badmonkey.agentspaces.api.warrants.Permission.require;

/**
 * A role grant of a warranted group (SPEC §7.5a): a signed statement that a subject holds some roles from
 * {@code notBefore} until {@code notAfter}. It travels as a reserved record in the {@code warrants} space and, for the
 * grantee, in its self-advertisement under the hint {@value WarrantRules#ROLES_HINT}. The newest valid grant per subject
 * counts ({@link #NEWEST}); an empty {@code roles} list revokes.
 *
 * <p>The record is a protocol record: a reader decodes it strictly ({@link #read}), so a grant that breaks a bound or
 * a rule below (an {@code officer} grant to a delegation, a built-in role for a {@code person:} subject, a lifetime over
 * 30 days) is undecodable and counts as absent.
 * The signer rules (only the founder or an officer names {@code officer}; a steward never names itself) are
 * {@link WarrantRules#refusal(RoleGrant, WarrantRules.Standing)}; the time rule is {@link #liveAt(Instant)}.
 *
 * @param v         the record's version, 1
 * @param group     the group the grant is made in
 * @param subject   {@code peer:<PeerID>}, {@code agent:<AgentID>}, {@code delegation:<sha-256 hex>}, or
 *                  {@code person:<sha-256 hex of issuer|sub>}, which names custom roles only and is looked up only
 * @param roles     the roles granted: at most {@value #MAX_ROLES} role names, distinct, in canonical order; empty revokes
 * @param book      the role book version the issuer read; a judge holding an older book fetches the newer one
 * @param version   the grant's version for its subject, at least 1
 * @param issuedAt  when the signer wrote it, on its clock
 * @param notBefore from when the grant counts
 * @param notAfter  until when it counts: after {@code notBefore} and at most {@link WarrantRules#MAX_GRANT_LIFETIME} later
 * @param issuer    the signing peer
 * @param issuerKey the signing peer's raw Ed25519 key, which hashes to {@code issuer}
 * @param sig       the Ed25519 signature over {@link #signingBytes()}; absent only on a grant about to be signed
 */
@WireRecord
public record RoleGrant(int v,
                        GroupId group,
                        String subject,
                        List<String> roles,
                        long book,
                        long version,
                        HlcTimestamp issuedAt,
                        Instant notBefore,
                        Instant notAfter,
                        PeerId issuer,
                        byte[] issuerKey,
                        @JsonInclude(JsonInclude.Include.NON_NULL) byte[] sig) {

    /** The most roles one grant names. */
    public static final int MAX_ROLES = 8;

    private static final CborCodec CODEC = CborCodec.defaultCodec();

    public RoleGrant {
        require(v == 1, "grant.v is 1: " + v);
        Objects.requireNonNull(group, "grant.group");
        Objects.requireNonNull(subject, "grant.subject");
        require(WarrantRules.isSubject(subject),
                "grant.subject is peer:<PeerID>, agent:<AgentID>, delegation:<sha-256 hex> or person:<sha-256 hex>: " + subject);
        Objects.requireNonNull(roles, "grant.roles");
        require(roles.size() <= MAX_ROLES, "grant.roles names at most " + MAX_ROLES + " roles: " + roles.size());
        List<String> sorted = new ArrayList<>(roles);
        sorted.sort(CanonicalMaps.KEY_ORDER);
        for (int i = 0; i < sorted.size(); i++) {
            require(Role.validName(sorted.get(i)), "grant.roles has a malformed role name: " + sorted.get(i));
            require(i == 0 || !sorted.get(i).equals(sorted.get(i - 1)), "grant.roles names a role twice: " + sorted.get(i));
        }
        roles = List.copyOf(sorted);
        require(!roles.contains(Role.OFFICER.wire()) || !WarrantRules.isDelegationSubject(subject),
                "an officer is a peer: or agent: subject, never a delegation");
        if (WarrantRules.isPersonSubject(subject)) {
            for (String role : roles) {
                require(!Role.isBuiltIn(role), "a person: subject names custom roles only, never " + role);
            }
        }
        require(book >= 0, "grant.book is at least 0: " + book);
        require(version >= 1, "grant.version is at least 1: " + version);
        Objects.requireNonNull(issuedAt, "grant.issuedAt");
        Objects.requireNonNull(notBefore, "grant.notBefore");
        Objects.requireNonNull(notAfter, "grant.notAfter");
        require(notAfter.isAfter(notBefore), "grant.notAfter is after grant.notBefore");
        require(!notAfter.isAfter(notBefore.plus(WarrantRules.MAX_GRANT_LIFETIME)),
                "grant.notAfter is at most " + WarrantRules.MAX_GRANT_LIFETIME.toDays() + " days after grant.notBefore");
        Objects.requireNonNull(issuer, "grant.issuer");
        WarrantRules.checkKey(issuer, issuerKey, sig, "grant");
        issuerKey = issuerKey.clone();
        sig = sig == null ? null : sig.clone();
    }

    /** Whether this grant revokes: it names no role. */
    public boolean revokes() {
        return roles.isEmpty();
    }

    /** Whether the grant names the built-in role. */
    public boolean names(Role role) {
        return roles.contains(role.wire());
    }

    /**
     * Whether the grant counts at an instant of the judge's clock: from {@code notBefore} less
     * {@link WarrantRules#MAX_DRIFT}, so a grant from a signer whose clock runs ahead is not refused, until
     * {@code notAfter} exactly, so an expired grant never counts.
     *
     * @param now the judge's clock
     * @return whether the grant is live
     */
    public boolean liveAt(Instant now) {
        return !now.isBefore(notBefore.minus(WarrantRules.MAX_DRIFT)) && now.isBefore(notAfter);
    }

    /** The bytes the issuer signs: the label {@value WarrantRules#SIGNING_LABEL} and the grant's encoding without {@code sig}. */
    public byte[] signingBytes() {
        return WarrantRules.labelled(CODEC.toBytes(withSig(null)));
    }

    /** This grant with the given signature. */
    public RoleGrant withSig(byte[] signature) {
        return new RoleGrant(v, group, subject, roles, book, version, issuedAt, notBefore, notAfter, issuer, issuerKey, signature);
    }

    /**
     * This grant signed with the issuer's private key.
     *
     * @param issuerPrivateKey the private half of {@link #issuerKey()}
     * @return the signed grant
     */
    public RoleGrant sign(PrivateKey issuerPrivateKey) {
        return withSig(Ed25519.sign(issuerPrivateKey, signingBytes()));
    }

    /** Whether the grant carries a signature that verifies under {@link #issuerKey()}. */
    public boolean verifies() {
        return sig != null && Ed25519.verifyRaw(issuerKey, signingBytes(), sig);
    }

    /** The canonical encoding. */
    public byte[] encode() {
        return CODEC.toBytes(this);
    }

    /**
     * Reads a grant from its bytes strictly.
     *
     * @param bytes the encoding as received
     * @return the grant
     * @throws IllegalArgumentException or {@link java.io.UncheckedIOException} when the bytes are no valid grant
     */
    public static RoleGrant read(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        return CODEC.fromWire(bytes, RoleGrant.class);
    }

    /**
     * Which of two valid grants for one subject is newer: the higher {@code version}, then the later
     * {@code issuedAt}, then the greater issuer PeerID (UTF-8, bytewise), then the greater signature. A comparator
     * over this order puts the newest grant last.
     */
    public static final Comparator<RoleGrant> NEWEST = Comparator.comparingLong(RoleGrant::version)
            .thenComparing(RoleGrant::issuedAt)
            .thenComparing(grant -> grant.issuer().value(), WarrantRules.BYTEWISE)
            .thenComparing((a, b) -> Arrays.compareUnsigned(a.sig == null ? new byte[0] : a.sig, b.sig == null ? new byte[0] : b.sig));

    @Override
    public byte[] issuerKey() {
        return issuerKey.clone();
    }

    @Override
    public byte[] sig() {
        return sig == null ? null : sig.clone();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof RoleGrant other && v == other.v && book == other.book && version == other.version
                && group.equals(other.group) && subject.equals(other.subject) && roles.equals(other.roles)
                && issuedAt.equals(other.issuedAt) && notBefore.equals(other.notBefore) && notAfter.equals(other.notAfter)
                && issuer.equals(other.issuer) && Arrays.equals(issuerKey, other.issuerKey) && Arrays.equals(sig, other.sig);
    }

    @Override
    public int hashCode() {
        return Objects.hash(group, subject, version, issuedAt, issuer, Arrays.hashCode(sig));
    }

    @Override
    public String toString() {
        return "RoleGrant[group=" + group + ", subject=" + subject + ", roles=" + roles + ", version=" + version
                + ", notAfter=" + notAfter + ", issuer=" + issuer + "]";
    }
}
