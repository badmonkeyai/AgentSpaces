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
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.security.PrivateKey;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static ai.badmonkey.agentspaces.api.warrants.Permission.require;

/**
 * The role book of a warranted group (SPEC §7.5a): a reserved record in the {@code warrants} space that names the
 * group's custom roles and their permissions, its officers, each space's posture and attested tags, and the default
 * posture. The newest valid book from a signer with standing counts ({@link #NEWEST}).
 *
 * <p>The record is a protocol record: a reader decodes it strictly ({@link #read}), so a book that breaks a bound or a
 * rule below is undecodable and counts as absent. The signer rules that depend on who signed (a steward's book holds
 * no sensitive permission and keeps the officers) are {@link WarrantRules#refusal(RoleBook, WarrantRules.Standing, List)}.
 *
 * @param v              the record's version, 1
 * @param group          the group the book governs
 * @param version        the book's version, at least 1; a newer book supersedes an older one
 * @param issuedAt       when the signer wrote it, on its clock
 * @param defaultPosture the posture of a space the book names no posture for ({@code default} on the wire)
 * @param officers       the subjects that may hold {@code officer} beside the founder: at most {@value #MAX_OFFICERS},
 *                       {@code peer:} or {@code agent:} subjects only, distinct, in canonical order
 * @param roles          the custom roles by name: at most {@value #MAX_ROLES}; no built-in name
 * @param spaces         the spaces' rules by name: at most {@value #MAX_SPACES}; never {@code warrants} or {@code *}
 * @param delegationKeys the keys the group trusts to sign delegations (AZ-J-09, D25): a peer presenting a delegated
 *                       credential under a delegation one of these keys signed proves {@code delegation:<hash>}, as it
 *                       does under the founder's own; raw Ed25519 public keys as 64 lower-case hex characters, 1 to
 *                       {@value #MAX_DELEGATION_KEYS}, distinct, in canonical order; absent when the group trusts the
 *                       founder's delegations alone. Only the founder or an officer changes it
 *                       ({@link WarrantRules#refusalAfter(RoleBook, WarrantRules.Standing, RoleBook)})
 * @param issuer         the signing peer
 * @param issuerKey      the signing peer's raw Ed25519 key, which hashes to {@code issuer}
 * @param sig            the Ed25519 signature over {@link #signingBytes()}; absent only on a book about to be signed
 */
@WireRecord
public record RoleBook(int v,
                       GroupId group,
                       long version,
                       HlcTimestamp issuedAt,
                       @JsonProperty("default") String defaultPosture,
                       List<String> officers,
                       Map<String, CustomRole> roles,
                       Map<String, SpaceRule> spaces,
                       @JsonInclude(JsonInclude.Include.NON_NULL) List<String> delegationKeys,
                       PeerId issuer,
                       byte[] issuerKey,
                       @JsonInclude(JsonInclude.Include.NON_NULL) byte[] sig) {

    /** The most officers a book lists. */
    public static final int MAX_OFFICERS = 4;
    /** The most custom roles a book defines. */
    public static final int MAX_ROLES = 32;
    /** The most permissions one custom role holds. */
    public static final int MAX_PERMISSIONS = 64;
    /** The most spaces a book names. */
    public static final int MAX_SPACES = 128;
    /** The most attested tags one space lists. */
    public static final int MAX_ATTESTED = 16;
    /** The longest {@code say} of a custom role, in characters. */
    public static final int MAX_SAY = 200;
    /** The most delegation keys a book trusts (D25). */
    public static final int MAX_DELEGATION_KEYS = 8;
    /** The largest canonical encoding of a book, in bytes (32 KiB). */
    public static final int MAX_BYTES = 32 * 1024;

    private static final CborCodec CODEC = CborCodec.defaultCodec();
    private static final java.util.regex.Pattern KEY_HEX = java.util.regex.Pattern.compile("[0-9a-f]{64}");

    /**
     * A book that trusts the founder's delegations alone: no {@code delegationKeys}.
     *
     * @see #RoleBook(int, GroupId, long, HlcTimestamp, String, List, Map, Map, List, PeerId, byte[], byte[])
     */
    public RoleBook(int v, GroupId group, long version, HlcTimestamp issuedAt, String defaultPosture, List<String> officers,
                    Map<String, CustomRole> roles, Map<String, SpaceRule> spaces, PeerId issuer, byte[] issuerKey, byte[] sig) {
        this(v, group, version, issuedAt, defaultPosture, officers, roles, spaces, null, issuer, issuerKey, sig);
    }

    public RoleBook {
        require(v == 1, "book.v is 1: " + v);
        Objects.requireNonNull(group, "book.group");
        require(version >= 1, "book.version is at least 1: " + version);
        Objects.requireNonNull(issuedAt, "book.issuedAt");
        Objects.requireNonNull(defaultPosture, "book.default");
        Posture.parse(defaultPosture);
        Objects.requireNonNull(officers, "book.officers");
        Objects.requireNonNull(roles, "book.roles");
        Objects.requireNonNull(spaces, "book.spaces");
        require(officers.size() <= MAX_OFFICERS, "book.officers lists at most " + MAX_OFFICERS + " subjects: " + officers.size());
        List<String> sortedOfficers = new ArrayList<>(officers);
        sortedOfficers.sort(CanonicalMaps.KEY_ORDER);
        for (int i = 0; i < sortedOfficers.size(); i++) {
            String officer = sortedOfficers.get(i);
            require(WarrantRules.isPeerSubject(officer) || WarrantRules.isAgentSubject(officer),
                    "book.officers names peer: or agent: subjects only: " + officer);
            require(i == 0 || !officer.equals(sortedOfficers.get(i - 1)), "book.officers names a subject twice: " + officer);
        }
        officers = List.copyOf(sortedOfficers);
        require(roles.size() <= MAX_ROLES, "book.roles defines at most " + MAX_ROLES + " roles: " + roles.size());
        for (Map.Entry<String, CustomRole> role : roles.entrySet()) {
            require(Role.validName(role.getKey()), "book.roles has a malformed role name: " + role.getKey());
            require(!Role.isBuiltIn(role.getKey()), "book.roles cannot redefine the built-in role " + role.getKey());
            Objects.requireNonNull(role.getValue(), "book.roles." + role.getKey());
        }
        roles = Collections.unmodifiableMap(CanonicalMaps.sorted(roles));
        require(spaces.size() <= MAX_SPACES, "book.spaces names at most " + MAX_SPACES + " spaces: " + spaces.size());
        for (Map.Entry<String, SpaceRule> space : spaces.entrySet()) {
            require(Permission.validSpace(space.getKey()), "book.spaces has a malformed space name: " + space.getKey());
            require(!WarrantRules.SPACE.equals(space.getKey()), "book.spaces cannot set the rules of " + WarrantRules.SPACE);
            Objects.requireNonNull(space.getValue(), "book.spaces." + space.getKey());
        }
        spaces = Collections.unmodifiableMap(CanonicalMaps.sorted(spaces));
        if (delegationKeys != null) {
            require(!delegationKeys.isEmpty() && delegationKeys.size() <= MAX_DELEGATION_KEYS,
                    "book.delegationKeys lists 1 to " + MAX_DELEGATION_KEYS + " keys when present: " + delegationKeys.size());
            List<String> sortedKeys = new ArrayList<>(delegationKeys);
            sortedKeys.sort(CanonicalMaps.KEY_ORDER);
            for (int i = 0; i < sortedKeys.size(); i++) {
                String key = sortedKeys.get(i);
                require(key != null && KEY_HEX.matcher(key).matches(),
                        "book.delegationKeys names raw Ed25519 keys as 64 lower-case hex characters: " + key);
                require(i == 0 || !key.equals(sortedKeys.get(i - 1)), "book.delegationKeys names a key twice: " + key);
            }
            delegationKeys = List.copyOf(sortedKeys);
        }
        Objects.requireNonNull(issuer, "book.issuer");
        WarrantRules.checkKey(issuer, issuerKey, sig, "book");
        issuerKey = issuerKey.clone();
        sig = sig == null ? null : sig.clone();
    }

    /**
     * A custom role.
     *
     * @param say    one plain sentence a review shows, at most {@value #MAX_SAY} characters; may be empty
     * @param grants the role's permissions, at most {@value #MAX_PERMISSIONS}, distinct; none on {@code warrants}
     */
    @WireRecord
    public record CustomRole(String say, List<Permission> grants) {
        public CustomRole {
            Objects.requireNonNull(say, "role.say");
            require(say.length() <= MAX_SAY, "role.say is at most " + MAX_SAY + " characters");
            Objects.requireNonNull(grants, "role.grants");
            require(grants.size() <= MAX_PERMISSIONS, "role.grants holds at most " + MAX_PERMISSIONS + " permissions");
            Set<String> seen = new HashSet<>();
            for (Permission p : grants) {
                Objects.requireNonNull(p, "role.grants holds no null");
                require(seen.add(p.text()), "role.grants holds a permission twice: " + p.text());
                require(!WarrantRules.SPACE.equals(p.space()), "a custom role holds no right on " + WarrantRules.SPACE + ": " + p.text());
            }
            grants = List.copyOf(grants);
        }
    }

    /**
     * A space's rule.
     *
     * @param posture  {@code open}, {@code guarded} or {@code closed}
     * @param attested the tag keys an entry carries only from a writer that may stamp them: 1 to
     *                 {@value #MAX_ATTESTED}, distinct, in canonical order; absent when none
     */
    @WireRecord
    public record SpaceRule(String posture, @JsonInclude(JsonInclude.Include.NON_NULL) List<String> attested) {
        public SpaceRule {
            Objects.requireNonNull(posture, "space.posture");
            Posture.parse(posture);
            if (attested != null) {
                attested = Permission.canonicalTags(attested, "space.attested");
            }
        }
    }

    /** The default posture as a value. */
    @JsonIgnore
    public Posture defaultValue() {
        return Posture.parse(defaultPosture);
    }

    /** The posture of a space under this book: its own, else the book's default. */
    public Posture postureOf(String space) {
        SpaceRule rule = spaces.get(space);
        return rule == null ? defaultValue() : Posture.parse(rule.posture());
    }

    /** The attested tags of a space under this book; empty when it lists none. */
    public List<String> attestedOf(String space) {
        SpaceRule rule = spaces.get(space);
        return rule == null || rule.attested() == null ? List.of() : rule.attested();
    }

    /** Whether the book trusts a key to sign delegations (D25): the raw Ed25519 public key as lower-case hex. */
    public boolean trustsDelegationKey(String keyHex) {
        return delegationKeys != null && keyHex != null && delegationKeys.contains(keyHex);
    }

    /** The delegation keys the book trusts; empty when it names none. */
    public List<String> delegationKeysOrEmpty() {
        return delegationKeys == null ? List.of() : delegationKeys;
    }

    /** Whether the book lists the subject among its officers. */
    public boolean lists(String subject) {
        return officers.contains(subject);
    }

    /** The bytes the issuer signs: the label {@value WarrantRules#SIGNING_LABEL} and the book's encoding without {@code sig}. */
    public byte[] signingBytes() {
        return WarrantRules.labelled(CODEC.toBytes(withSig(null)));
    }

    /** This book with the given signature. */
    public RoleBook withSig(byte[] signature) {
        return new RoleBook(v, group, version, issuedAt, defaultPosture, officers, roles, spaces, delegationKeys, issuer, issuerKey,
                signature);
    }

    /**
     * This book signed with the issuer's private key.
     *
     * @param issuerPrivateKey the private half of {@link #issuerKey()}
     * @return the signed book
     */
    public RoleBook sign(PrivateKey issuerPrivateKey) {
        return withSig(Ed25519.sign(issuerPrivateKey, signingBytes()));
    }

    /** Whether the book carries a signature that verifies under {@link #issuerKey()}. */
    public boolean verifies() {
        return sig != null && Ed25519.verifyRaw(issuerKey, signingBytes(), sig);
    }

    /** The canonical encoding, refused over {@value #MAX_BYTES} bytes. */
    public byte[] encode() {
        byte[] bytes = CODEC.toBytes(this);
        require(bytes.length <= MAX_BYTES, "a role book encodes to at most " + MAX_BYTES + " bytes: " + bytes.length);
        return bytes;
    }

    /**
     * Reads a book from its bytes strictly: at most {@value #MAX_BYTES} bytes, the wire encoding of a book that keeps
     * every bound and rule of this record.
     *
     * @param bytes the encoding as received
     * @return the book
     * @throws IllegalArgumentException or {@link java.io.UncheckedIOException} when the bytes are no valid book
     */
    public static RoleBook read(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        require(bytes.length <= MAX_BYTES, "a role book encodes to at most " + MAX_BYTES + " bytes: " + bytes.length);
        return CODEC.fromWire(bytes, RoleBook.class);
    }

    /**
     * Which of two valid books is newer: the higher {@code version}, then the later {@code issuedAt}, then the
     * greater issuer PeerID (UTF-8, bytewise), then the greater signature (bytewise unsigned). A comparator over this
     * order puts the newest book last.
     */
    public static final Comparator<RoleBook> NEWEST = Comparator.comparingLong(RoleBook::version)
            .thenComparing(RoleBook::issuedAt)
            .thenComparing(book -> book.issuer().value(), WarrantRules.BYTEWISE)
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
        return o instanceof RoleBook other && v == other.v && version == other.version && group.equals(other.group)
                && issuedAt.equals(other.issuedAt) && defaultPosture.equals(other.defaultPosture)
                && officers.equals(other.officers) && roles.equals(other.roles) && spaces.equals(other.spaces)
                && Objects.equals(delegationKeys, other.delegationKeys) && issuer.equals(other.issuer) && Arrays.equals(issuerKey, other.issuerKey) && Arrays.equals(sig, other.sig);
    }

    @Override
    public int hashCode() {
        return Objects.hash(group, version, issuedAt, issuer, Arrays.hashCode(sig));
    }

    @Override
    public String toString() {
        return "RoleBook[group=" + group + ", version=" + version + ", issuer=" + issuer + ", officers=" + officers
                + ", roles=" + roles.keySet() + ", spaces=" + spaces.keySet() + "]";
    }
}
