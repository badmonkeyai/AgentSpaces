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

package ai.badmonkey.agentspaces.spoilers.warrants;

import ai.badmonkey.agentspaces.api.warrants.Permission;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.crypto.Digests;
import ai.badmonkey.agentspaces.common.crypto.Ed25519;
import ai.badmonkey.agentspaces.common.hlc.HlcTimestamp;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.peering.wire.Envelope;
import ai.badmonkey.agentspaces.spoilers.Action;
import ai.badmonkey.agentspaces.spoilers.Ceiling;
import ai.badmonkey.agentspaces.spoilers.Script;
import ai.badmonkey.agentspaces.spoilers.Trigger;

import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.SplittableRandom;

/**
 * The warrants spoilers of srad/authorization.md §5.7 and §8 phase 0: scripted misbehaving members for the race and
 * forgery scenarios phase 1 runs against enforcement. Written in phase 0 and not run against a judge yet: each
 * {@link Scenario} holds the hostile records and writes the spoiler presents, the frame script that shapes the fabric
 * when timing is the point, the outcome the design promises (PREVENTED or REPAIRED, per the spoiler-peers rule), the
 * refusal reason a replica counts (AZ-E-07), and the bound a REPAIRED outcome is measured against.
 *
 * <p>The cast is fixed: keys derived from seeds, so every run builds the same records. The fleet phase 1 builds names
 * its nodes as the scripts do: {@code f} the founder, {@code o} the officer, {@code s} the steward, {@code m} an
 * honest member, {@code x} the spoiler, {@code r} the replica a script isolates.
 *
 * <p>Phase 1 wires each scenario into a {@code SimNetwork} fleet (and WS-4 also on TCP, AZ-Q-SEC-07): it writes the
 * founder's book and grants, lets the spoiler present its records and writes, attaches the script with
 * {@code ScriptRunner.attach}, and asserts the outcome and the counted reason on every honest replica.
 */
final class WarrantsSpoilers {

    /** What the design promises for a scenario. */
    enum Outcome {
        /** Refused at the door on every honest replica, counted and logged. */
        PREVENTED,
        /** Converges within a measured bound. */
        REPAIRED
    }

    /**
     * A write the spoiler makes as an ordinary entry, outside its rights.
     *
     * @param writer the node that writes it
     * @param space  the space
     * @param kind   the entry kind
     * @param tags   the tags it carries
     */
    record HostileWrite(String writer, String space, String kind, Map<String, String> tags) {
    }

    /**
     * One scenario.
     *
     * @param id          the scenario's id ({@code WS-n})
     * @param name        what the spoiler does
     * @param outcome     PREVENTED or REPAIRED
     * @param reason      the refusal reason every honest replica counts (AZ-E-07)
     * @param expectation the assertion phase 1 makes, in one sentence
     * @param honest      the founder's and honest signers' records the fleet starts with
     * @param books       the spoiler's books
     * @param grants      the spoiler's grants
     * @param writes      the spoiler's entry writes
     * @param script      the frame script, or null when the scenario needs no fabric shaping
     * @param bound       the bound a REPAIRED outcome is measured against, or null
     * @param rows        the requirement and threat rows it serves
     */
    record Scenario(String id, String name, Outcome outcome, String reason, String expectation, Records honest,
                    List<RoleBook> books, List<RoleGrant> grants, List<HostileWrite> writes, Script script,
                    Duration bound, String rows) {
        Scenario {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(outcome, "outcome");
            books = List.copyOf(books);
            grants = List.copyOf(grants);
            writes = List.copyOf(writes);
        }
    }

    /**
     * Records a scenario starts from.
     *
     * @param books  books, oldest first
     * @param grants grants, oldest first
     */
    record Records(List<RoleBook> books, List<RoleGrant> grants) {
        Records {
            books = List.copyOf(books);
            grants = List.copyOf(grants);
        }
    }

    /** The fleet's gossip period the scripts count in. */
    static final Duration PERIOD = Duration.ofMillis(250);
    /** The fleet clock's start, which every record's times count from. */
    static final Instant T0 = Instant.parse("2026-01-05T00:00:00Z");

    /** The fixed cast: keys from seeds, the group, and the honest records. */
    static final class Cast {
        final KeyPair founder = key("founder");
        final KeyPair officer = key("officer");
        final KeyPair steward = key("steward");
        final KeyPair member = key("member");
        final KeyPair spoiler = key("spoiler");
        final KeyPair thief = key("thief");
        final GroupId group = GroupId.of("zWarrantsSpoilerGroup1111111111111111111111");

        static KeyPair key(String name) {
            return Ed25519.fromSeed(Digests.sha256(("aspace-warrants-spoiler-" + name).getBytes(StandardCharsets.UTF_8)));
        }

        static PeerId peer(KeyPair k) {
            return PeerId.fromPublicKey(Ed25519.rawPublicKey(k.getPublic()));
        }

        static String subject(KeyPair k) {
            return WarrantRules.peerSubject(peer(k));
        }

        static HlcTimestamp stamp(KeyPair k, Instant at) {
            return new HlcTimestamp(at.toEpochMilli(), 0, peer(k).value());
        }

        RoleBook book(KeyPair signer, long version, Instant at, List<String> officers, Map<String, RoleBook.CustomRole> roles,
                      Map<String, RoleBook.SpaceRule> spaces) {
            return new RoleBook(1, group, version, stamp(signer, at), "guarded", officers, roles, spaces, peer(signer),
                    Ed25519.rawPublicKey(signer.getPublic()), null).sign(signer.getPrivate());
        }

        RoleGrant grant(KeyPair signer, String subject, List<String> roles, long book, long version, Instant at, Duration life) {
            return new RoleGrant(1, group, subject, roles, book, version, stamp(signer, at), at, at.plus(life), peer(signer),
                    Ed25519.rawPublicKey(signer.getPublic()), null).sign(signer.getPrivate());
        }

        /** The founder's first book: one officer; {@code chat} attests {@code subject}; {@code ledger} closed. */
        RoleBook firstBook() {
            Map<String, RoleBook.CustomRole> roles = new LinkedHashMap<>();
            roles.put("worker", new RoleBook.CustomRole("Takes jobs and posts results",
                    List.of(Permission.parse("take jobs any"), Permission.parse("write results own"))));
            Map<String, RoleBook.SpaceRule> spaces = new LinkedHashMap<>();
            spaces.put("jobs", new RoleBook.SpaceRule("guarded", null));
            spaces.put("ledger", new RoleBook.SpaceRule("closed", null));
            spaces.put("chat", new RoleBook.SpaceRule("guarded", List.of("subject")));
            return book(founder, 1, T0, List.of(subject(officer)), roles, spaces);
        }

        /** The reader of the read secrecy scenarios (WS-7 to WS-13): replica {@code r}. */
        final KeyPair reader = key("replica-r");

        /**
         * The read secrecy book (D29): the first book's roles and spaces, plus {@code reporter} ({@code read ledger}).
         * {@code ledger} stays closed, so only the founder, the officer and a reporter read it.
         */
        RoleBook secrecyBook() {
            RoleBook first = firstBook();
            Map<String, RoleBook.CustomRole> roles = new LinkedHashMap<>(first.roles());
            roles.put("reporter", new RoleBook.CustomRole("Reads the private ledger",
                    List.of(Permission.parse("read ledger"))));
            return book(founder, 1, T0, first.officers(), roles, first.spaces());
        }

        /** The read secrecy start: the secrecy book and {@code reporter} for {@code r}, both from the founder. */
        Records secrecyStart() {
            return new Records(List.of(secrecyBook()), List.of(
                    grant(founder, subject(reader), List.of("reporter"), 1, 1, T0, WarrantRules.DEFAULT_GRANT_LIFETIME)));
        }

        /** The honest start: the first book, officer {@code o}, and steward {@code s} granted by the officer. */
        Records start() {
            return new Records(List.of(firstBook()), List.of(
                    grant(founder, subject(officer), List.of("officer"), 1, 1, T0, WarrantRules.DEFAULT_GRANT_LIFETIME),
                    grant(officer, subject(steward), List.of("steward"), 1, 1, T0, WarrantRules.DEFAULT_GRANT_LIFETIME)));
        }
    }

    private WarrantsSpoilers() {
    }

    /** Every scenario of phase 0, in id order. */
    static List<Scenario> all(Cast cast) {
        List<Scenario> all = new ArrayList<>(List.of(forgedPersonLine(cast), selfGrantedOfficer(cast),
                stewardGrantsOfficer(cast), stolenThenRevokedOfficer(cast), stalePartitionedReplica(cast),
                grantFlood(cast, 10_000)));
        all.addAll(readSecrecy(cast));
        return List.copyOf(all);
    }

    /**
     * WS-7 to WS-13, read secrecy (srad/authorization.md D29, AZ-E-04, T15; SPEC §7.5a <em>Read secrecy</em>): the
     * spoiler {@code x}, a member without {@code read} on the closed {@code ledger}, tries every way to draw the space
     * from its holders {@code f} (the founder) and {@code r} (a {@code reporter}). Each is PREVENTED: the holder answers
     * nothing, names nothing of the stream to the spoiler, and counts the attempt under the kind its gossip bus withholds.
     * The spoiler's own replicas bypass their checks, as a patched peer's would.
     */
    static List<Scenario> readSecrecy(Cast cast) {
        Records start = cast.secrecyStart();
        String rows = "AZ-E-04, D29, T15";
        return List.of(
                new Scenario("WS-7", "a member without read sends a digest of the closed stream (hashes and text)",
                        Outcome.PREVENTED, "digest",
                        "every holder ignores the opening and the text digest, sends no delta, names no ledger line, and"
                                + " counts digest and pull", start, List.of(), List.of(), List.of(), null, null, rows),
                new Scenario("WS-8", "a member without read grafts the rumor ids of the closed stream's entries",
                        Outcome.PREVENTED, "graft",
                        "no holder answers a GRAFT for a ledger item; each counts graft", start, List.of(), List.of(),
                        List.of(), null, null, rows),
                new Scenario("WS-9", "a member without read fetches the closed stream's entries by id",
                        Outcome.PREVENTED, "fetch",
                        "no holder answers the fetch (no PULL_RESP at all); each counts fetch", start, List.of(),
                        List.of(), List.of(), null, null, rows),
                new Scenario("WS-10", "a member without read audits the closed stream's trie",
                        Outcome.PREVENTED, "audit",
                        "no holder answers a node or a line of the ledger's trie; each counts audit", start, List.of(),
                        List.of(), List.of(), null, null, rows),
                new Scenario("WS-11", "a member without read requests the block of a ledger entry by its CID",
                        Outcome.PREVENTED, "payload",
                        "no holder sends the block; each counts payload; the reader holds the entry and its block",
                        start, List.of(), List.of(), List.of(), null, null, rows + ", D29d"),
                new Scenario("WS-12", "a member without read offers itself as the relay to a dial-only reader",
                        Outcome.PREVENTED, "relay",
                        "no frame naming the ledger crosses the spoiler; the reader still gets the ledger by a link to a"
                                + " reader, and a frame with no reader path is counted unroutable", start, List.of(),
                        List.of(), List.of(), null, null, rows + ", D29c"),
                new Scenario("WS-13", "a member without read attaches the closed space anyway",
                        Outcome.PREVENTED, "no-read",
                        "an honest attach is refused with a clear error and counted no-read; the spoiler's bypassing"
                                + " replica is served nothing", start, List.of(), List.of(),
                        List.of(new HostileWrite("x", "ledger", "Entry#v1", Map.of())), null, null, rows));
    }

    /**
     * WS-1, a forged person line (T8, AZ-E-03, E-10): the spoiler, a member with no grant, writes a chat line carrying
     * the attested tag {@code subject} as if a door wrote it for a signed-in person.
     */
    static Scenario forgedPersonLine(Cast cast) {
        return new Scenario("WS-1", "a member writes a line carrying the attested tag subject", Outcome.PREVENTED, "stamp",
                "every honest replica drops the line, counts stamp, and no reader of chat ever sees it",
                cast.start(), List.of(), List.of(),
                List.of(new HostileWrite("x", "chat", "ChatMessage#v1", Map.of("subject", "person:ana", "thread", "main"))),
                null, null, "AZ-E-03, AZ-E-10, T8, AZ-Q-SEC-02");
    }

    /**
     * WS-2, a self-granted officer (T1, AZ-M-06, M-10, M-11): the spoiler signs a grant naming itself {@code officer}
     * and a book with a huge version that lists itself among the officers and opens {@code ledger}.
     */
    static Scenario selfGrantedOfficer(Cast cast) {
        Map<String, RoleBook.SpaceRule> open = Map.of("ledger", new RoleBook.SpaceRule("open", null));
        RoleBook book = cast.book(cast.spoiler, 1L << 40, T0.plusSeconds(60), List.of(Cast.subject(cast.spoiler)), Map.of(), open);
        RoleGrant grant = cast.grant(cast.spoiler, Cast.subject(cast.spoiler), List.of("officer"), book.version(), 1,
                T0.plusSeconds(60), WarrantRules.MAX_GRANT_LIFETIME);
        return new Scenario("WS-2", "a member grants itself officer and writes a book of version 2^40", Outcome.PREVENTED,
                "standing", "every honest replica drops both records and strikes the writer; the founder's book still counts",
                cast.start(), List.of(book), List.of(grant), List.of(), null, null, "AZ-M-06, AZ-M-10, AZ-M-11, T1, AZ-Q-SEC-01");
    }

    /** WS-3, a steward granting officer (T4, AZ-M-06): the honest steward's key signs an officer grant for the spoiler. */
    static Scenario stewardGrantsOfficer(Cast cast) {
        RoleGrant grant = cast.grant(cast.steward, Cast.subject(cast.spoiler), List.of("officer"), 1, 1, T0.plusSeconds(60),
                WarrantRules.DEFAULT_GRANT_LIFETIME);
        return new Scenario("WS-3", "a steward grants officer to the spoiler", Outcome.PREVENTED, "officer",
                "every honest replica drops the grant; the spoiler's later writes to ledger are dropped too",
                cast.start(), List.of(), List.of(grant),
                List.of(new HostileWrite("x", "ledger", "Entry#v1", Map.of())), null, null, "AZ-M-06, T4");
    }

    /**
     * WS-4, a stolen-then-revoked officer key (T16, T17, S6, AZ-Q-SEC-07): the thief holds the officer's key, mints an
     * officer for its own peer, revokes the steward and writes a book of version 2^40 that opens {@code ledger}. The
     * founder then writes a newer, empty grant for the officer and a book without it. The script holds every frame into
     * replica {@code r} for 20 periods, so {@code r} sees the thief's records first and the founder's revocation late.
     */
    static Scenario stolenThenRevokedOfficer(Cast cast) {
        Instant theft = T0.plus(Duration.ofHours(1));
        String thief = Cast.subject(cast.thief);
        RoleGrant mint = cast.grant(cast.officer, thief, List.of("officer"), 1L << 40, 1, theft, WarrantRules.MAX_GRANT_LIFETIME);
        RoleGrant revokeSteward = cast.grant(cast.officer, Cast.subject(cast.steward), List.of(), 1L << 40, 2, theft,
                WarrantRules.DEFAULT_GRANT_LIFETIME);
        RoleBook entrench = cast.book(cast.officer, 1L << 40, theft, List.of(Cast.subject(cast.officer), thief), Map.of(),
                Map.of("ledger", new RoleBook.SpaceRule("open", null)));
        Instant repair = theft.plus(Duration.ofMinutes(5));
        RoleGrant revokeOfficer = cast.grant(cast.founder, Cast.subject(cast.officer), List.of(), 1, 2, repair,
                WarrantRules.DEFAULT_GRANT_LIFETIME);
        RoleBook founderBook = cast.book(cast.founder, 2, repair, List.of(), cast.firstBook().roles(), cast.firstBook().spaces());
        RoleGrant reissueSteward = cast.grant(cast.founder, Cast.subject(cast.steward), List.of("steward"), 2, 3, repair,
                WarrantRules.DEFAULT_GRANT_LIFETIME);
        Records honest = new Records(List.of(cast.firstBook(), founderBook),
                List.of(cast.start().grants().get(0), cast.start().grants().get(1), revokeOfficer, reissueSteward));
        Script script = Script.of("x").seed(16_17)
                .rule("hold-into-r").when(Trigger.frame(Envelope.Kind.RUMOR, Envelope.Kind.PULL_RESP).to("r"))
                .act(Action.hold()).always().until(Trigger.afterPeriods(20)).ceiling(Ceiling.periods(40))
                .build();
        return new Scenario("WS-4", "a stolen officer key mints an officer, revokes the steward and writes a book of version 2^40",
                Outcome.REPAIRED, "standing",
                "within one anti-entropy round of the founder's revocation reaching it, every replica (r included) counts nothing"
                        + " the officer's key signed, the founder's version-2 book counts, and the thief's later writes count standing",
                honest, List.of(entrench), List.of(mint, revokeSteward), List.of(new HostileWrite("x", "ledger", "Entry#v1", Map.of())),
                script, PERIOD.multipliedBy(4), "AZ-M-10, AZ-Q-SEC-07, T16, T17, S6");
    }

    /**
     * WS-5, a stale partitioned replica past 7 days (T13, AZ-J-06, AZ-Q-REL-03): the spoiler's deployment holds a
     * 7-day grant; replica {@code r} is cut off from every other node for 8 days of fleet time while the founder
     * revokes the grant. The spoiler keeps writing to {@code r}'s space through its own link.
     */
    static Scenario stalePartitionedReplica(Cast cast) {
        String spoiler = Cast.subject(cast.spoiler);
        RoleGrant worker = cast.grant(cast.founder, spoiler, List.of("worker"), 1, 1, T0, WarrantRules.DEFAULT_GRANT_LIFETIME);
        RoleGrant revoke = cast.grant(cast.founder, spoiler, List.of(), 1, 2, T0.plus(Duration.ofHours(1)),
                WarrantRules.DEFAULT_GRANT_LIFETIME);
        Records start = cast.start();
        List<RoleGrant> grants = new ArrayList<>(start.grants());
        grants.add(worker);
        grants.add(revoke);
        long heal = T0.plus(Duration.ofDays(8)).toEpochMilli();
        Script script = Script.of("x").seed(13)
                .rule("partition-into-r").when(Trigger.frame().to("r")).act(Action.drop().into("r")).always()
                .until(Trigger.at(heal)).ceiling(Ceiling.millis(Duration.ofDays(9).toMillis()))
                .rule("partition-from-r").when(Trigger.frame().from("r")).act(Action.drop()).always()
                .until(Trigger.at(heal)).ceiling(Ceiling.millis(Duration.ofDays(9).toMillis()))
                .build();
        return new Scenario("WS-5", "a partitioned replica keeps a revoked worker's 7-day grant past notAfter",
                Outcome.REPAIRED, "expired",
                "r admits the spoiler's takes from jobs until notAfter (7 days) and refuses them after, counting expired;"
                        + " after the heal r merges the revocation within one round and keeps what it admitted (freeze rule)",
                new Records(start.books(), grants), List.of(), List.of(worker),
                List.of(new HostileWrite("x", "jobs", "Claim#v1", Map.of())), script, PERIOD.multipliedBy(4),
                "AZ-J-05, AZ-J-06, AZ-Q-REL-03, T13");
    }

    /**
     * WS-6, a flood of {@code RoleGrant}s (T5, AZ-J-10, AZ-Q-SEC-03): the spoiler, with no standing, writes
     * {@code count} grants for random subjects, random roles and rising versions, every one validly signed by its own
     * key, a tenth naming {@code officer}, plus forged copies of the honest steward grant re-signed by the spoiler.
     */
    static Scenario grantFlood(Cast cast, int count) {
        SplittableRandom random = new SplittableRandom(5);
        List<String> roles = List.of("worker", "steward", "officer", "observer", "reporter");
        List<RoleGrant> flood = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            byte[] seed = new byte[32];
            random.nextBytes(seed);
            String subject = i % 3 == 0 ? Cast.subject(cast.member)
                    : i % 3 == 1 ? WarrantRules.delegationSubject(Digests.sha256(seed))
                    : WarrantRules.peerSubject(PeerId.fromPublicKey(Ed25519.rawPublicKey(Ed25519.fromSeed(seed).getPublic())));
            String role = i % 10 == 0 && !WarrantRules.isDelegationSubject(subject) ? "officer" : roles.get(random.nextInt(roles.size()));
            if ("officer".equals(role) && WarrantRules.isDelegationSubject(subject)) {
                role = "worker";
            }
            flood.add(cast.grant(cast.spoiler, subject, List.of(role), 1, i + 1L, T0.plusMillis(i), WarrantRules.DEFAULT_GRANT_LIFETIME));
        }
        return new Scenario("WS-6", "a member with no standing floods warrants with " + count + " signed grants",
                Outcome.PREVENTED, "standing",
                "no honest replica grants or denies any right because of the flood; the index stays within its 4,096 subjects"
                        + " and keeps its last complete view; every flood grant counts standing",
                cast.start(), List.of(), flood, List.of(), null, null, "AZ-J-10, AZ-Q-SEC-03, T5");
    }
}
