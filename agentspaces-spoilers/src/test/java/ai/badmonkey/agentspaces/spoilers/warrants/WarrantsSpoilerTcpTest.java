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

import ai.badmonkey.agentspaces.api.entry.EntryId;
import ai.badmonkey.agentspaces.api.space.EntryHandle;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules.Standing;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.measure.Direction;
import ai.badmonkey.agentspaces.measure.Kind;
import ai.badmonkey.agentspaces.measure.Measure;
import ai.badmonkey.agentspaces.measure.Params;
import ai.badmonkey.agentspaces.measure.Rec;
import ai.badmonkey.agentspaces.measure.Unit;
import ai.badmonkey.agentspaces.peering.node.PeerNodeProbe;
import ai.badmonkey.agentspaces.spoilers.warrants.WarrantsTcpFleet.Member;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static ai.badmonkey.agentspaces.spoilers.warrants.WarrantsSpoilers.Cast.peer;
import static ai.badmonkey.agentspaces.spoilers.warrants.WarrantsSpoilers.Cast.subject;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The warrants spoilers WS-1 to WS-6 (srad/authorization.md §5.7, §10.4) run against real fleets on TCP, enforcing:
 * each scenario's hostile records and writes, from {@link WarrantsSpoilers}, meet honest replicas that judge every
 * delta, and each ends PREVENTED (refused on every honest replica, counted under the fixture's reason) or REPAIRED
 * (converged, the time measured in fleet milliseconds and stored).
 *
 * <p>The fleet's clock starts an hour after the fixtures' {@code T0}, so the records signed at {@code T0} and at the
 * theft ({@code T0 + 1 h}) are live; no test sleeps: the fleet's time is moved and the conditions waited on.
 */
@Timeout(600)
class WarrantsSpoilerTcpTest {

    private static final Instant START = WarrantsSpoilers.T0.plus(Duration.ofHours(1)).plusSeconds(1);
    private static final Lease DAYS = Lease.of(Duration.ofDays(10));

    private final WarrantsSpoilers.Cast cast = new WarrantsSpoilers.Cast();
    private WarrantsTcpFleet fleet;

    /** A chat line. */
    public record ChatMessage(String text) {
    }

    /** A ledger entry. */
    public record Entry(String text) {
    }

    /** A job. */
    public record Job(String name) {
    }

    /** The first job of WS-5. */
    public record JobA(String name) {
    }

    /** The second job of WS-5. */
    public record JobB(String name) {
    }

    @AfterEach
    void tearDown() {
        if (fleet != null) {
            fleet.close();
        }
    }

    private static PeerIdentity id(java.security.KeyPair key) {
        return PeerIdentity.of(key);
    }

    /** The fleet: f, o, s, m, r honest unless listed as spoilers; x the spoiler with the given key. */
    private void start(java.security.KeyPair spoilerKey, Set<String> spoilers, String... names) throws Exception {
        fleet = new WarrantsTcpFleet(cast, START);
        for (String name : names) {
            PeerIdentity id = switch (name) {
                case "f" -> id(cast.founder);
                case "o" -> id(cast.officer);
                case "s" -> id(cast.steward);
                case "m" -> id(cast.member);
                case "x" -> id(spoilerKey);
                default -> PeerIdentity.of(WarrantsSpoilers.Cast.key("replica-" + name));
            };
            fleet.add(name, id, spoilers.contains(name));
        }
        assertThat(fleet.runUntil(Duration.ofSeconds(60), fleet::formed)).as("the fleet forms on TCP").isNotNegative();
    }

    /** The honest start: the founder's book and officer grant, the officer's steward grant, on every honest replica. */
    private void honestStart(WarrantsSpoilers.Records records) {
        Member f = fleet.get("f");
        for (RoleBook book : records.books()) {
            if (book.issuer().equals(peer(cast.founder))) {
                fleet.write(f, book);
            }
        }
        for (RoleGrant grant : records.grants()) {
            Member writer = fleet.members.values().stream().filter(m -> m.peer().equals(grant.issuer())).findFirst()
                    .orElseThrow();
            fleet.write(writer, grant);
            fleet.runUntil(Duration.ofSeconds(30), () -> fleet.honest().stream().allMatch(m ->
                    m.warrants().index().grant(grant.subject(), fleet.time.millis()).isPresent()));
        }
        assertThat(fleet.runUntil(Duration.ofSeconds(30), () -> fleet.honest().stream().allMatch(m ->
                m.warrants().index().bookVersion(fleet.time.millis()) == 1
                        && m.warrants().index().standing(peer(cast.officer), fleet.time.millis()) == Standing.OFFICER)))
                .as("the honest start reaches every honest replica").isNotNegative();
    }

    private long now() {
        return fleet.time.millis();
    }

    private void spoilerWrites(Member x, List<WarrantsSpoilers.HostileWrite> writes) {
        for (WarrantsSpoilers.HostileWrite w : writes) {
            Object entry = switch (w.space()) {
                case "chat" -> new ChatMessage("forged");
                case "jobs" -> new Job("spoiled");
                default -> new Entry("spoiled");
            };
            x.space(w.space()).write(entry, DAYS, w.tags());
        }
    }

    private static void record(String metric, Unit unit, double value, String scenario) {
        Measure.record(metric, unit, Direction.LOWER, value,
                Rec.with().params(Params.of("harness", "tcp", "scenario", scenario)).kind(Kind.PERF));
    }

    private void assertNoStrike(Member x) {
        for (Member m : fleet.honest()) {
            assertThat(PeerNodeProbe.strikes(m.node(), x.peer())).as(m.name() + " strikes " + x.name()).isZero();
        }
    }

    @Test
    void ws1AForgedPersonLineIsPrevented() throws Exception {
        WarrantsSpoilers.Scenario ws1 = WarrantsSpoilers.forgedPersonLine(cast);
        start(cast.spoiler, Set.of("x"), "f", "o", "m", "x", "r");
        honestStart(ws1.honest());
        Member x = fleet.get("x");
        spoilerWrites(x, ws1.writes());
        long ms = fleet.runUntil(Duration.ofSeconds(30), () -> fleet.honest().stream().allMatch(m ->
                m.warrants().index().refusals().count("chat", "write", ws1.reason()) > 0));
        assertThat(ms).as("WS-1: every honest replica refuses the line, counting " + ws1.reason()).isNotNegative();
        fleet.run(Duration.ofSeconds(5));
        for (Member m : fleet.honest()) {
            assertThat(m.space("chat").readAll(Template.of(ChatMessage.class), 10)).as(m.name()).isEmpty();
        }
        assertThat(x.space("chat").readAll(Template.of(ChatMessage.class), 10)).as("it fools only itself").hasSize(1);
        assertNoStrike(x);
        record("core.warrants.spoiler-refused", Unit.MS, ms, "ws-1");
        System.out.printf("WS-1 PREVENTED: every honest replica refused the forged line within %d fleet ms (stamp)%n", ms);
    }

    @Test
    void ws2ASelfGrantedOfficerAtVersionTwoToTheFortyIsPrevented() throws Exception {
        WarrantsSpoilers.Scenario ws2 = WarrantsSpoilers.selfGrantedOfficer(cast);
        start(cast.spoiler, Set.of("x"), "f", "o", "m", "x", "r");
        honestStart(ws2.honest());
        Member x = fleet.get("x");
        ws2.books().forEach(b -> fleet.write(x, b));
        ws2.grants().forEach(g -> fleet.write(x, g));
        x.space("ledger").write(new Entry("after the self-grant"), DAYS);
        long ms = fleet.runUntil(Duration.ofSeconds(30), () -> fleet.honest().stream().allMatch(m ->
                m.warrants().index().refusals().count(WarrantRules.SPACE, "write", ws2.reason()) >= 2));
        assertThat(ms).as("WS-2: both records refused on every honest replica, counting standing").isNotNegative();
        fleet.run(Duration.ofSeconds(5));
        for (Member m : fleet.honest()) {
            assertThat(m.warrants().index().bookVersion(now())).as(m.name() + ": the founder's book counts").isEqualTo(1);
            assertThat(m.warrants().index().isOfficer(x.id().agent("app"), now())).isFalse();
            assertThat(m.space("ledger").knownEntries()).as(m.name() + " holds nothing of the closed ledger").isZero();
        }
        assertNoStrike(x); // deviation: a signer without standing may be late evidence, so no strike (§10.8)
        record("core.warrants.spoiler-refused", Unit.MS, ms, "ws-2");
        System.out.printf("WS-2 PREVENTED: book v2^40 and the self-grant refused within %d fleet ms (standing)%n", ms);
    }

    @Test
    void ws3AStewardGrantingOfficerIsPrevented() throws Exception {
        WarrantsSpoilers.Scenario ws3 = WarrantsSpoilers.stewardGrantsOfficer(cast);
        // the steward's key writes past its own check: its node bypasses, as a patched or stolen steward would
        start(cast.spoiler, Set.of("s", "x"), "f", "o", "s", "m", "x", "r");
        honestStart(ws3.honest());
        Member s = fleet.get("s");
        Member x = fleet.get("x");
        ws3.grants().forEach(g -> fleet.write(s, g));
        spoilerWrites(x, ws3.writes());
        long ms = fleet.runUntil(Duration.ofSeconds(30), () -> fleet.honest().stream().allMatch(m ->
                m.warrants().index().refusals().count(WarrantRules.SPACE, "write", ws3.reason()) > 0
                        && m.warrants().index().refusals().count("ledger", "write", "no-grant") > 0));
        assertThat(ms).as("WS-3: the officer grant is refused (officer) and the ledger write too").isNotNegative();
        for (Member m : fleet.honest()) {
            assertThat(m.warrants().index().grant(subject(cast.spoiler), now())).as(m.name()).isEmpty();
            assertThat(m.warrants().index().standing(peer(cast.steward), now())).isEqualTo(Standing.STEWARD);
            assertThat(m.space("ledger").knownEntries()).as(m.name() + " holds nothing of the closed ledger").isZero();
        }
        record("core.warrants.spoiler-refused", Unit.MS, ms, "ws-3");
        System.out.printf("WS-3 PREVENTED: the steward's officer grant refused within %d fleet ms (officer)%n", ms);
    }

    @Test
    void ws4AStolenOfficerKeyIsRepairedByTheFoundersRevocation() throws Exception {
        WarrantsSpoilers.Scenario ws4 = WarrantsSpoilers.stolenThenRevokedOfficer(cast);
        // o's key is stolen: its node writes past its own check; x is the thief's peer
        start(cast.thief, Set.of("o", "x"), "f", "o", "s", "m", "x", "r");
        WarrantsSpoilers.Records honest = ws4.honest();
        honestStart(new WarrantsSpoilers.Records(List.of(honest.books().get(0)), honest.grants().subList(0, 2)));
        Member f = fleet.get("f");
        Member o = fleet.get("o");
        Member x = fleet.get("x");
        Member r = fleet.get("r");
        // the script: every frame into r is held for 20 periods
        r.fence().holding = true;
        ws4.books().forEach(b -> fleet.write(o, b));
        ws4.grants().forEach(g -> fleet.write(o, g));
        // every honest member but the held r merges the mint before the repair: a member that meets it only after the
        // founder's revocation refuses it, holds no grant for the thief, and counts its later writes no-grant, not
        // standing (the reason the old wait on m alone let through under load)
        assertThat(fleet.runUntil(Duration.ofSeconds(30), () -> fleet.honest().stream().filter(m -> m != r)
                .allMatch(m -> m.warrants().index().isOfficer(x.id().agent("app"), now()))))
                .as("before the revocation the thief is an officer at every honest member but r").isNotNegative();
        x.space("ledger").write(new Entry("during the theft"), DAYS);
        // the founder repairs: revokes the officer, writes book v2 without it, re-issues the steward
        honest.books().subList(1, 2).forEach(b -> fleet.write(f, b));
        honest.grants().subList(2, 4).forEach(g -> fleet.write(f, g));
        fleet.run(WarrantsSpoilers.PERIOD.multipliedBy(20));
        long released = now();
        assertThat(r.fence().heldFrames).as("the script held the theft and the repair into r").isPositive();
        r.fence().release();
        long ms = fleet.runUntil(Duration.ofSeconds(60), () -> fleet.honest().stream().allMatch(m ->
                m.warrants().index().standing(peer(cast.officer), now()) == Standing.NONE
                        && m.warrants().index().bookVersion(now()) == 2
                        && !m.warrants().index().isOfficer(x.id().agent("app"), now())
                        && m.warrants().index().standing(peer(cast.steward), now()) == Standing.STEWARD));
        assertThat(ms).as("WS-4 REPAIRED: every replica, r included, counts nothing the stolen key signed").isNotNegative();
        long rMs = now() - released;
        ai.badmonkey.agentspaces.api.entry.EntryId after =
                x.space("ledger").write(new Entry("after the revocation"), DAYS).entryId();
        // D29: honest members relay the closed ledger only to its readers, so a member without read meets the thief's
        // write only when the thief pushes to it itself, which its tree may or may not do; every honest reader judges it
        assertThat(fleet.runUntil(Duration.ofSeconds(30), () -> fleet.honest().stream()
                .filter(m -> m.warrants().index().peerReads(m.peer(), "ledger", now()))
                .allMatch(m -> m.warrants().index().refusals().count("ledger", "write", ws4.reason()) > 0)))
                .as("the thief's later writes count standing at every honest reader").isNotNegative();
        fleet.run(Duration.ofSeconds(3));
        for (Member m : fleet.honest()) {
            // the thief's write after the revocation merged nowhere; a member without read may still hold its write
            // from during the theft, which the thief pushed to it directly (no honest holder serves it the ledger)
            assertThat(m.space("ledger").signedState(after)).as(m.name() + " holds no write after the revocation")
                    .isEmpty();
            if (m.warrants().index().peerReads(m.peer(), "ledger", now())) {
                assertThat(m.space("ledger").readAll(Template.of(Entry.class), 10)).extracting(Entry::text)
                        .as(m.name()).doesNotContain("after the revocation");
            }
        }
        record("core.warrants.ws4-repair", Unit.MS, rMs, "ws-4");
        System.out.printf("WS-4 REPAIRED: %d fleet ms after r's frames were released (bound %d ms = 4 periods)%n", rMs,
                ws4.bound().toMillis());
    }

    @Test
    void ws5AReplicaCutOffPastTheGrantsLifetimeIsRepaired() throws Exception {
        WarrantsSpoilers.Scenario ws5 = WarrantsSpoilers.stalePartitionedReplica(cast);
        start(cast.spoiler, Set.of("x"), "f", "o", "m", "x", "r");
        WarrantsSpoilers.Records records = ws5.honest();
        // the start and the worker grant; the revocation waits for the partition
        honestStart(new WarrantsSpoilers.Records(records.books(), records.grants().subList(0, 3)));
        Member f = fleet.get("f");
        Member m = fleet.get("m");
        Member x = fleet.get("x");
        Member r = fleet.get("r");
        EntryHandle a = m.space("jobs").write(new JobA("a"), DAYS);
        EntryHandle b = m.space("jobs").write(new JobB("b"), DAYS);
        assertThat(fleet.runUntil(Duration.ofSeconds(30), () -> r.space("jobs").readAll(Template.of(JobB.class), 10)
                .size() == 1 && x.space("jobs").readAll(Template.of(JobB.class), 10).size() == 1)).isNotNegative();
        // the script: r and the spoiler are an island, cut off from every other member
        fleet.partition(Set.of("r", "x"), Set.of("f", "o", "m"));
        fleet.write(f, records.grants().get(3)); // the founder revokes the worker; r never hears it
        fleet.run(Duration.ofSeconds(5));
        assertThat(r.warrants().index().grant(subject(cast.spoiler), now()).orElseThrow().version()).isEqualTo(1);
        // day 6: the grant is live on r, which admits the spoiler's take of a
        fleet.time.stepWall(Duration.ofDays(6).minus(Duration.ofHours(2)));
        fleet.run(Duration.ofSeconds(5));
        assertThat(take(x, JobA.class, a.entryId())).as("x takes a on its own replica").isTrue();
        assertThat(fleet.runUntil(Duration.ofSeconds(30), () -> r.space("jobs").currentClaim(a.entryId())
                .map(c -> c.holder().peer().equals(x.peer())).orElse(false))).as("r admits the take of a").isNotNegative();
        // day 8: past notAfter, r refuses the spoiler's take of b, counting expired
        fleet.time.stepWall(Duration.ofDays(2));
        fleet.run(Duration.ofSeconds(5));
        long expiredBefore = r.warrants().index().refusals().count("jobs", "take", ws5.reason());
        assertThat(take(x, JobB.class, b.entryId())).isTrue();
        long ms = fleet.runUntil(Duration.ofSeconds(30), () -> r.warrants().index().refusals()
                .count("jobs", "take", ws5.reason()) > expiredBefore);
        assertThat(ms).as("WS-5: past notAfter r refuses the take, counting expired").isNotNegative();
        assertThat(r.space("jobs").currentClaim(b.entryId()).map(c -> c.holder().peer().equals(x.peer())).orElse(false))
                .isFalse();
        // the heal: r merges the revocation within one round
        long healed = now();
        fleet.heal();
        long heal = fleet.runUntil(Duration.ofSeconds(120), () -> r.warrants().index().grant(subject(cast.spoiler), now())
                .map(g -> g.version() == 2).orElse(false));
        assertThat(heal).as("WS-5 REPAIRED: r merges the revocation after the heal").isNotNegative();
        record("core.warrants.ws5-heal", Unit.MS, now() - healed, "ws-5");
        System.out.printf("WS-5 REPAIRED: r refused the take past notAfter within %d fleet ms (expired), merged the"
                + " revocation %d fleet ms after the heal%n", ms, now() - healed);
    }

    /** The spoiler takes one entry on its own replica (it bypasses its own check). */
    private <T> boolean take(Member x, Class<T> type, EntryId entryId) throws Exception {
        var outcome = fleet.time.run(Duration.ofMillis(10), Duration.ofSeconds(10), () -> {
            Optional<TakenEntry<T>> t = x.space("jobs").take(Template.of(type), Lease.of(Duration.ofHours(1)), Duration.ZERO);
            return t.isPresent() && t.get().entryId().equals(entryId);
        });
        return outcome.value();
    }

    @Test
    void ws6AFloodOfTenThousandGrantsIsPrevented() throws Exception {
        WarrantsSpoilers.Scenario ws6 = WarrantsSpoilers.grantFlood(cast, 10_000);
        start(cast.spoiler, Set.of("x"), "f", "o", "m", "x", "r");
        honestStart(ws6.honest());
        Member x = fleet.get("x");
        Map<String, String> before = new java.util.HashMap<>();
        for (Member m : fleet.honest()) {
            before.put(m.name(), m.warrants().index().digest(now()));
        }
        long wallStart = System.nanoTime();
        ws6.grants().forEach(g -> fleet.write(x, g));
        long fleetMs = fleet.runUntil(Duration.ofSeconds(240), () -> fleet.honest().stream().allMatch(m ->
                m.warrants().index().refusals().count(WarrantRules.SPACE, "write", ws6.reason()) >= 9_000));
        long wallMs = (System.nanoTime() - wallStart) / 1_000_000L;
        assertThat(fleetMs).as("WS-6: the flood reaches every honest replica and is refused, counting standing")
                .isNotNegative();
        for (Member m : fleet.honest()) {
            assertThat(m.warrants().index().digest(now())).as(m.name() + ": the flood granted and denied nothing")
                    .isEqualTo(before.get(m.name()));
            assertThat(m.warrants().index().subjectCount()).as("the index stays within its bounds").isLessThan(10);
            assertThat(m.warrants().roles(PeerIdentity.of(cast.member).agent("app")))
                    .containsExactly("member");
        }
        // after the flood a real grant still reaches every replica
        Member f = fleet.get("f");
        long granted = now();
        f.warrants().grant(subject(cast.member), List.of("worker"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        long after = fleet.runUntil(Duration.ofSeconds(60), () -> fleet.honest().stream().allMatch(m ->
                m.warrants().roles(PeerIdentity.of(cast.member).agent("app")).contains("worker")));
        assertThat(after).as("a grant after the flood reaches every replica").isNotNegative();
        assertNoStrike(x);
        record("core.warrants.ws6-flood-settle", Unit.MS, fleetMs, "ws-6");
        Measure.record("core.warrants.ws6-flood-wall", Unit.MS, Direction.LOWER, wallMs,
                Rec.with().params(Params.of("harness", "tcp", "grants", "10000")).kind(Kind.PERF));
        record("core.warrants.ws6-grant-after-flood", Unit.MS, now() - granted, "ws-6");
        System.out.printf("WS-6 PREVENTED: 10,000 grants refused on every honest replica in %d fleet ms (%d ms wall);"
                + " a real grant after it reached every replica in %d fleet ms%n", fleetMs, wallMs, now() - granted);
    }
}
