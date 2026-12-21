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
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.PeerId;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * The names, bounds and signer rules of the warrants (SPEC §7.5a, v0.1.39 draft) that hold beside the two records'
 * own validation: the reserved space and type names, the two hints, the signing label, the subject forms, the rules
 * that depend on who signed a book or a grant, the sensitive permission, and the hint's encoding.
 *
 * <p>Standing itself (a chain of live grants from the founder, at most {@value #MAX_CHAIN} long) is computed by a
 * replica's index over every book and grant it holds; this class judges one record given the standing of its signer.
 */
public final class WarrantRules {

    /** The reserved space a warranted group keeps its role books and grants in. */
    public static final String SPACE = "warrants";
    /** The self-advertisement hint key a peer carries its own grants under. */
    public static final String ROLES_HINT = "aspace:roles";
    /** The capability hint every member of a warranted group advertises. */
    public static final String AUTHZ_HINT = "wire.authz";
    /** The value of {@link #AUTHZ_HINT}. */
    public static final String AUTHZ_HINT_VALUE = "1";
    /** The label every book and grant signature is made under. */
    public static final String SIGNING_LABEL = "aspace-warrants-v1";
    /** The schema name of the reserved role book type. */
    public static final String BOOK_TYPE = RoleBook.class.getName() + "#v1";
    /** The schema name of the reserved role grant type. */
    public static final String GRANT_TYPE = RoleGrant.class.getName() + "#v1";
    /** The clock skew a grant's {@code notBefore} is judged with, the fabric's {@code MAX_DRIFT}. */
    public static final Duration MAX_DRIFT = Duration.ofMinutes(10);
    /** The lifetime of a grant when its signer names none; renewed daily. */
    public static final Duration DEFAULT_GRANT_LIFETIME = Duration.ofDays(7);
    /** The longest lifetime a grant may have. */
    public static final Duration MAX_GRANT_LIFETIME = Duration.ofDays(30);

    /**
     * Whether a grant counts for an act (srad/authorization.md D65; SPEC §7.5a, draft): when it is live on the judge's
     * clock, or when it names at least one role and was live at the act's own time, an instant before {@code now}. A
     * grant that names no role, a revocation, counts for no act whenever stamped; an act with no stamp of its own is
     * judged as it happens ({@code act} null).
     *
     * @param grant the counted grant of a subject
     * @param now   the judge's clock
     * @param act   the act's own time (a merged entry's {@code issued}, a merged claim's {@code stamp}), or null
     * @return whether the grant's roles count for the act
     */
    public static boolean countsFor(RoleGrant grant, java.time.Instant now, java.time.Instant act) {
        if (grant.liveAt(now)) {
            return true;
        }
        return act != null && act.isBefore(now) && !grant.revokes() && grant.liveAt(act);
    }
    /** The write lease of a role book entry; renewed at two thirds. */
    public static final Duration BOOK_LEASE = Duration.ofDays(365);
    /** The longest chain of grants from the founder that gives standing. */
    public static final int MAX_CHAIN = 4;
    /** The most grants the hint carries. */
    public static final int MAX_HINT_GRANTS = 4;
    /** The most bytes the hint's decoded value holds. */
    public static final int MAX_HINT_BYTES = 2048;

    public static final String PEER_PREFIX = "peer:";
    public static final String AGENT_PREFIX = "agent:";
    public static final String DELEGATION_PREFIX = "delegation:";
    /**
     * The prefix of a person subject (srad/person-subject.md, SPEC §7.5a draft, 2026-12-20): {@code person:} and the
     * SHA-256, in lower-case hex, of the UTF-8 text {@code issuer|sub}. Looked up only: a person never acts on the
     * fabric, so no agent is judged under it.
     */
    public static final String PERSON_PREFIX = "person:";

    /** UTF-8 text compared bytewise unsigned. */
    public static final Comparator<String> BYTEWISE = (a, b) -> Arrays.compareUnsigned(
            a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));

    private static final Pattern PEER_ID = Pattern.compile("z[1-9A-HJ-NP-Za-km-z]{20,64}");
    private static final Pattern LOCAL_NAME = Pattern.compile("[^\\s/:]{1,128}");
    private static final Pattern SHA256_HEX = Pattern.compile("[0-9a-f]{64}");
    private static final byte[] LABEL = SIGNING_LABEL.getBytes(StandardCharsets.US_ASCII);
    private static final CborCodec CODEC = CborCodec.defaultCodec();

    private WarrantRules() {
    }

    /** The standing a judge gives the signer of a book or grant. */
    public enum Standing {
        /** The group's founder: always has standing and always holds {@code officer}. */
        FOUNDER,
        /** An officer with standing: listed in the newest book and granted {@code officer} through a live chain. */
        OFFICER,
        /** A steward with standing: granted {@code steward} through a live chain. */
        STEWARD,
        /** No standing: everything the signer signed counts as absent. */
        NONE
    }

    /**
     * Why a valid grant does not count from a signer of the given standing, or empty when it counts.
     *
     * @param grant  a grant that decoded and verifies
     * @param signer the standing of its issuer in the judge's view
     * @return the refusal, or empty
     */
    public static Optional<String> refusal(RoleGrant grant, Standing signer) {
        Objects.requireNonNull(grant, "grant");
        Objects.requireNonNull(signer, "signer");
        return switch (signer) {
            case NONE -> Optional.of("standing: the signer has no standing");
            case FOUNDER, OFFICER -> Optional.empty();
            case STEWARD -> {
                if (grant.names(Role.OFFICER)) {
                    yield Optional.of("officer: only the founder or an officer grants officer");
                }
                if (namesSigner(grant.subject(), grant.issuer())) {
                    yield Optional.of("self: a steward never grants to itself");
                }
                yield Optional.empty();
            }
        };
    }

    /**
     * A signer's rank for replacing grants (D46): founder over officer over steward; no standing ranks lowest.
     *
     * @param standing the standing
     * @return 3 for the founder, 2 for an officer, 1 for a steward, 0 for none
     */
    public static int rank(Standing standing) {
        return switch (Objects.requireNonNull(standing, "standing")) {
            case FOUNDER -> 3;
            case OFFICER -> 2;
            case STEWARD -> 1;
            case NONE -> 0;
        };
    }

    /**
     * Whether a signer of this standing may grant the role (D46): the founder and an officer grant every role; a steward
     * every role but {@code officer}; a signer without standing none.
     *
     * @param standing the signer's standing
     * @param role     a role's wire name
     * @return whether it may grant it
     */
    public static boolean mayGrant(Standing standing, String role) {
        return switch (Objects.requireNonNull(standing, "standing")) {
            case FOUNDER, OFFICER -> true;
            case STEWARD -> !Role.OFFICER.wire().equals(role);
            case NONE -> false;
        };
    }

    /**
     * Outrank to replace (D46, SPEC §7.5a): why a newer grant for a subject does not replace the grant counted for it, or
     * empty when it does. It replaces only when its signer stands at least as high as the counted grant's signer
     * (founder over officer over steward) and every role either grant names is one the newer signer may grant.
     * Otherwise the counted grant keeps counting and the newer one is dropped and counted {@code outranked}, without a
     * strike: it verifies. So a steward cannot revoke an officer, another officer's or the founder's grant, or a grant
     * naming {@code officer}, by writing a higher version for its subject.
     *
     * @param olderSigner the standing of the counted grant's signer
     * @param olderRoles  the roles the counted grant names
     * @param newerSigner the standing of the newer grant's signer
     * @param newerRoles  the roles the newer grant names (empty for a revocation)
     * @return the refusal, or empty when the newer grant replaces the counted one
     */
    public static Optional<String> replaceRefusal(Standing olderSigner, java.util.Collection<String> olderRoles, Standing newerSigner,
                                                  java.util.Collection<String> newerRoles) {
        if (rank(newerSigner) < rank(olderSigner)) {
            return Optional.of("outranked: a grant a " + olderSigner.name().toLowerCase(java.util.Locale.ROOT)
                    + " signed is replaced only by a signer that stands as high");
        }
        for (java.util.Collection<String> roles : List.of(olderRoles, newerRoles)) {
            for (String role : roles) {
                if (!mayGrant(newerSigner, role)) {
                    return Optional.of("outranked: a " + newerSigner.name().toLowerCase(java.util.Locale.ROOT)
                            + " may not grant " + role + ", which the grants name");
                }
            }
        }
        return Optional.empty();
    }

    /**
     * Why a valid book does not count from a signer of the given standing, or empty when it counts. A steward signs
     * a book only when it holds no sensitive permission ({@link #sensitive}) and keeps the officers of the book it
     * supersedes.
     *
     * @param book               a book that decoded and verifies
     * @param signer             the standing of its issuer in the judge's view
     * @param supersededOfficers the officers of the newest book the judge counted before this one, or null when it
     *                           counted none
     * @return the refusal, or empty
     */
    public static Optional<String> refusal(RoleBook book, Standing signer, List<String> supersededOfficers) {
        return refusal(book, signer, supersededOfficers, book.delegationKeysOrEmpty());
    }

    /**
     * As {@link #refusal(RoleBook, Standing, List)}, against the book the judge counted before this one: a steward also
     * keeps its {@code delegationKeys} (D25), since trusting a delegation signer, or no longer trusting it, is the
     * founder's or an officer's call, as changing the officers is (D23).
     *
     * @param book       a book that decoded and verifies
     * @param signer     the standing of its issuer in the judge's view
     * @param superseded the newest book the judge counted before this one, or null when it counted none
     * @return the refusal, or empty
     */
    public static Optional<String> refusalAfter(RoleBook book, Standing signer, RoleBook superseded) {
        return refusal(book, signer, superseded == null ? null : superseded.officers(),
                superseded == null ? List.of() : superseded.delegationKeysOrEmpty());
    }

    private static Optional<String> refusal(RoleBook book, Standing signer, List<String> supersededOfficers,
                                            List<String> supersededKeys) {
        Objects.requireNonNull(book, "book");
        Objects.requireNonNull(signer, "signer");
        return switch (signer) {
            case NONE -> Optional.of("standing: the signer has no standing");
            case FOUNDER, OFFICER -> Optional.empty();
            case STEWARD -> {
                for (RoleBook.CustomRole role : book.roles().values()) {
                    for (Permission p : role.grants()) {
                        if (sensitive(p, book)) {
                            yield Optional.of("sensitive: a steward signs no book with the sensitive permission " + p.text());
                        }
                    }
                }
                List<String> before = supersededOfficers == null ? List.of() : supersededOfficers;
                if (!book.officers().equals(before.stream().sorted(CanonicalMaps.KEY_ORDER).toList())) {
                    yield Optional.of("officers: a steward keeps the officers of the book it supersedes");
                }
                if (!book.delegationKeysOrEmpty().equals(supersededKeys.stream().sorted(CanonicalMaps.KEY_ORDER).toList())) {
                    yield Optional.of("delegation keys: a steward keeps the delegation keys of the book it supersedes");
                }
                yield Optional.empty();
            }
        };
    }

    /**
     * Whether a permission is sensitive under a book: it stamps an attested tag, names an operation, or writes into a
     * space the book makes {@code closed} ({@code *} counts as every space, closed ones included).
     *
     * @param permission the permission
     * @param book       the book that holds it
     * @return whether only the founder or an officer may sign a book that holds it
     */
    public static boolean sensitive(Permission permission, RoleBook book) {
        if (permission.isOperation() || permission.stamp() != null) {
            return true;
        }
        if (!Permission.WRITE.equals(permission.verb())) {
            return false;
        }
        if (Permission.EVERY_SPACE.equals(permission.space())) {
            return book.defaultValue() == Posture.CLOSED
                    || book.spaces().values().stream().anyMatch(rule -> Posture.CLOSED.wire().equals(rule.posture()));
        }
        return book.postureOf(permission.space()) == Posture.CLOSED;
    }

    /**
     * The value of the {@value #ROLES_HINT} hint: base64url without padding of the canonical CBOR array of the grants.
     *
     * @param grants 1 to {@value #MAX_HINT_GRANTS} signed grants
     * @return the hint value
     * @throws IllegalArgumentException when the grants break a bound of the hint
     */
    public static String hint(List<RoleGrant> grants) {
        Objects.requireNonNull(grants, "grants");
        Permission.require(!grants.isEmpty() && grants.size() <= MAX_HINT_GRANTS,
                "the roles hint carries 1 to " + MAX_HINT_GRANTS + " grants: " + grants.size());
        for (RoleGrant grant : grants) {
            Permission.require(grant.sig() != null, "the roles hint carries signed grants only");
            Permission.require(!isPersonSubject(grant.subject()), "the roles hint never carries a person: grant");
        }
        byte[] bytes = CODEC.toBytes(grants);
        Permission.require(bytes.length <= MAX_HINT_BYTES, "the roles hint holds at most " + MAX_HINT_BYTES + " bytes: " + bytes.length);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /**
     * Reads the value of the {@value #ROLES_HINT} hint strictly.
     *
     * @param value the hint value
     * @return the grants it carries
     * @throws IllegalArgumentException or {@link java.io.UncheckedIOException} when the value is no valid hint
     */
    public static List<RoleGrant> readHint(String value) {
        Objects.requireNonNull(value, "value");
        Permission.require(value.indexOf('=') < 0, "the roles hint is unpadded base64url");
        byte[] bytes = Base64.getUrlDecoder().decode(value);
        Permission.require(bytes.length <= MAX_HINT_BYTES, "the roles hint holds at most " + MAX_HINT_BYTES + " bytes: " + bytes.length);
        List<RoleGrant> grants = List.of(CODEC.fromWire(bytes, RoleGrant[].class));
        Permission.require(!grants.isEmpty() && grants.size() <= MAX_HINT_GRANTS,
                "the roles hint carries 1 to " + MAX_HINT_GRANTS + " grants: " + grants.size());
        for (RoleGrant grant : grants) {
            Permission.require(grant.sig() != null, "the roles hint carries signed grants only");
            Permission.require(!isPersonSubject(grant.subject()), "the roles hint never carries a person: grant");
        }
        return grants;
    }

    /** The subject that names a peer. */
    public static String peerSubject(PeerId peer) {
        return PEER_PREFIX + peer.value();
    }

    /** The subject that names one agent. */
    public static String agentSubject(AgentId agent) {
        return AGENT_PREFIX + agent.encoded();
    }

    /** The subject that names every peer presenting a credential under the delegation with this SHA-256. */
    public static String delegationSubject(byte[] delegationHash) {
        Permission.require(delegationHash != null && delegationHash.length == 32, "a delegation hash is 32 bytes");
        return DELEGATION_PREFIX + HexFormat.of().formatHex(delegationHash);
    }

    /**
     * The subject that names a person by the pair a trusted door proved (srad/person-subject.md decision 2):
     * {@code person:} and the SHA-256 hex of the UTF-8 text {@code issuer|sub}, so no name or email reaches the
     * replicated {@code warrants} space.
     *
     * @param issuer the identity provider's issuer, as the door verified it
     * @param sub    the person's subject at that issuer
     * @return the subject
     */
    public static String personSubject(String issuer, String sub) {
        Permission.require(issuer != null && !issuer.isEmpty(), "a person subject needs an issuer");
        Permission.require(sub != null && !sub.isEmpty(), "a person subject needs a sub");
        return PERSON_PREFIX + HexFormat.of().formatHex(
                ai.badmonkey.agentspaces.common.crypto.Digests.sha256((issuer + "|" + sub).getBytes(StandardCharsets.UTF_8)));
    }

    /** Whether the text is a subject of one of the four forms. */
    public static boolean isSubject(String subject) {
        return isPeerSubject(subject) || isAgentSubject(subject) || isDelegationSubject(subject) || isPersonSubject(subject);
    }

    /**
     * Whether the text is {@code person:<64 lower-case hex>} (SPEC §7.5a draft, 2026-12-20): a subject that is looked
     * up only, names custom roles only, and never acts, signs or rides the {@value #ROLES_HINT} hint.
     */
    public static boolean isPersonSubject(String subject) {
        return subject != null && subject.startsWith(PERSON_PREFIX)
                && SHA256_HEX.matcher(subject.substring(PERSON_PREFIX.length())).matches();
    }

    /** Whether the text is {@code peer:<PeerID>}. */
    public static boolean isPeerSubject(String subject) {
        return subject != null && subject.startsWith(PEER_PREFIX)
                && PEER_ID.matcher(subject.substring(PEER_PREFIX.length())).matches();
    }

    /** Whether the text is {@code agent:<PeerID>/<name>}. */
    public static boolean isAgentSubject(String subject) {
        if (subject == null || !subject.startsWith(AGENT_PREFIX)) {
            return false;
        }
        String agent = subject.substring(AGENT_PREFIX.length());
        int slash = agent.indexOf('/');
        return slash > 0 && PEER_ID.matcher(agent.substring(0, slash)).matches()
                && LOCAL_NAME.matcher(agent.substring(slash + 1)).matches();
    }

    /** Whether the text is {@code delegation:<64 lower-case hex>}. */
    public static boolean isDelegationSubject(String subject) {
        return subject != null && subject.startsWith(DELEGATION_PREFIX)
                && SHA256_HEX.matcher(subject.substring(DELEGATION_PREFIX.length())).matches();
    }

    /**
     * Whether a person grant's role counts under a book (srad/person-subject.md decision 3): the book defines it as a
     * custom role that carries no permission. A built-in role never does (a person grant naming one is undecodable),
     * and a role that carries a permission never counts for a person, whatever book named it when the grant was
     * signed.
     *
     * @param role a role name a {@code person:} grant names
     * @param book the counted book, or null before any
     * @return whether a lookup counts the role
     */
    public static boolean personRole(String role, RoleBook book) {
        if (book == null || Role.isBuiltIn(role)) {
            return false;
        }
        RoleBook.CustomRole custom = book.roles().get(role);
        return custom != null && custom.grants().isEmpty();
    }

    /** Whether a subject names the peer or one of its agents. */
    public static boolean namesSigner(String subject, PeerId peer) {
        return subject.equals(peerSubject(peer)) || subject.startsWith(AGENT_PREFIX + peer.value() + "/");
    }

    /** The label, then the bytes. */
    static byte[] labelled(byte[] bytes) {
        byte[] out = Arrays.copyOf(LABEL, LABEL.length + bytes.length);
        System.arraycopy(bytes, 0, out, LABEL.length, bytes.length);
        return out;
    }

    /** The issuer's key hashes to the issuer, and a signature, when present, is 64 bytes. */
    static void checkKey(PeerId issuer, byte[] issuerKey, byte[] sig, String record) {
        Permission.require(issuerKey != null && issuerKey.length == 32, record + ".issuerKey is a raw 32-byte Ed25519 key");
        Permission.require(PeerId.fromPublicKey(issuerKey).equals(issuer), record + ".issuerKey hashes to " + record + ".issuer");
        Permission.require(sig == null || sig.length == 64, record + ".sig is 64 bytes");
    }
}
