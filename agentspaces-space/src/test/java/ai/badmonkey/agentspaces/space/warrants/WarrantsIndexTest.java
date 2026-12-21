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
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules.Standing;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.NOW;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.T0;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.WEEK;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.agent;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.subject;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The index of srad/authorization.md §3.9, §3.10 and D13 to D23: standing rooted at the founder, the officer rules, the
 * steward rules, lapse with a lost standing, chains of at most four, peers-only signers, the time rule, the newest
 * order (AZ-Q-REL-04) and the bounds (AZ-J-10).
 */
class WarrantsIndexTest {

    private final WarrantsFixtures f = new WarrantsFixtures();

    /** The founder plus the first book, the officer granted by the founder, the steward granted by the officer. */
    private WarrantsIndex standard() {
        WarrantsIndex index = f.index();
        index.offer(f.firstBook(), NOW);
        index.offer(f.grant(f.founder, subject(f.officer), List.of("officer"), 1, T0, WEEK), NOW);
        index.offer(f.grant(f.officer, subject(f.steward), List.of("steward"), 1, T0, WEEK), NOW);
        return index;
    }

    @Test
    void theFounderAlwaysHasStandingAndHoldsOfficerUnlisted() {
        WarrantsIndex index = f.index();
        assertThat(index.standing(f.founder.peerId(), NOW)).isEqualTo(Standing.FOUNDER);
        assertThat(index.isOfficer(agent(f.founder), NOW)).as("D17: the founder is an officer with no book at all").isTrue();
        assertThat(index.officers(NOW)).containsExactly(subject(f.founder));
        assertThat(index.standing(f.member.peerId(), NOW)).isEqualTo(Standing.NONE);
    }

    @Test
    void anOfficerNeedsBothTheListingAndAGrantFromTheFounderOrAnOfficer() {
        WarrantsIndex listedOnly = f.index();
        listedOnly.offer(f.firstBook(), NOW);
        assertThat(listedOnly.standing(f.officer.peerId(), NOW)).as("listed but not granted").isEqualTo(Standing.NONE);

        WarrantsIndex grantedOnly = f.index();
        grantedOnly.offer(f.book(f.founder, 1, T0, "guarded", List.of(), Map.of(), Map.of()), NOW);
        grantedOnly.offer(f.grant(f.founder, subject(f.officer), List.of("officer"), 1, T0, WEEK), NOW);
        assertThat(grantedOnly.standing(f.officer.peerId(), NOW)).as("granted but not listed (D14)").isEqualTo(Standing.NONE);
        assertThat(grantedOnly.isOfficer(agent(f.officer), NOW)).isFalse();

        WarrantsIndex both = standard();
        assertThat(both.standing(f.officer.peerId(), NOW)).isEqualTo(Standing.OFFICER);
        assertThat(both.isOfficer(agent(f.officer), NOW)).isTrue();
        assertThat(both.officers(NOW)).containsExactly(subject(f.founder), subject(f.officer));
        assertThat(both.standing(f.steward.peerId(), NOW)).as("an officer grants steward").isEqualTo(Standing.STEWARD);
        assertThat(both.signers(NOW).get(f.steward.peerId()).depth()).isEqualTo(2);
    }

    @Test
    void aStewardGrantsStewardsButNeverOfficerAndNeverItself() {
        WarrantsIndex index = standard();
        // D13 (b): a steward grants a steward
        index.offer(f.grant(f.steward, subject(f.member), List.of("steward"), 1, T0, WEEK), NOW);
        assertThat(index.standing(f.member.peerId(), NOW)).isEqualTo(Standing.STEWARD);
        // AZ-M-06: a steward's officer grant never counts
        index.offer(f.grant(f.steward, subject(f.spoiler), List.of("officer"), 1, T0, WEEK), NOW);
        assertThat(index.grant(subject(f.spoiler), NOW)).isEmpty();
        assertThat(index.judgeRecord(f.grant(f.steward, subject(f.spoiler), List.of("officer"), 2, T0, WEEK),
                agent(f.steward), NOW).reason()).isEqualTo("officer");
        // AZ-M-12: a steward never grants itself
        assertThat(index.judgeRecord(f.grant(f.steward, subject(f.steward), List.of("worker"), 2, T0, WEEK),
                agent(f.steward), NOW).reason()).isEqualTo("self");
    }

    @Test
    void aStewardsBookKeepsTheOfficersAndHoldsNoSensitivePermission() {
        WarrantsIndex index = standard();
        // D23: dropping the officers is refused
        RoleBook dropsOfficers = f.book(f.steward, 2, T0.plusSeconds(1), "guarded", List.of(),
                Map.of("worker", WarrantsFixtures.roles().get("worker")), WarrantsFixtures.spaces());
        assertThat(index.judgeRecord(dropsOfficers, agent(f.steward), NOW).reason()).isEqualTo("officers");
        index.offer(dropsOfficers, NOW);
        assertThat(index.bookVersion(NOW)).as("the founder's book still counts").isEqualTo(1);
        assertThat(index.isOfficer(agent(f.officer), NOW)).isTrue();
        // D16, D22: a book with a stamp (sensitive) is refused from a steward
        RoleBook sensitive = f.book(f.steward, 2, T0.plusSeconds(2), "guarded", List.of(subject(f.officer)),
                WarrantsFixtures.roles(), WarrantsFixtures.spaces());
        assertThat(index.judgeRecord(sensitive, agent(f.steward), NOW).reason()).isEqualTo("sensitive");
        // a steward's plain book that keeps the officers counts
        RoleBook plain = f.book(f.steward, 2, T0.plusSeconds(3), "guarded", List.of(subject(f.officer)),
                Map.of("worker", WarrantsFixtures.roles().get("worker")), WarrantsFixtures.spaces());
        assertThat(index.judgeRecord(plain, agent(f.steward), NOW).counts()).isTrue();
        index.offer(plain, NOW);
        assertThat(index.bookVersion(NOW)).isEqualTo(2);
    }

    @Test
    void aRevokedOfficersBooksAndGrantsLapseWithItsStanding() {
        WarrantsIndex index = standard();
        Instant theft = T0.plus(Duration.ofHours(1));
        // the stolen key mints an officer for the thief and a book of version 2^40 listing both
        index.offer(f.book(f.officer, 1L << 40, theft, "open", List.of(subject(f.officer), subject(f.thief)),
                Map.of(), Map.of("ledger", new RoleBook.SpaceRule("open", null))), NOW);
        index.offer(f.grant(f.officer, subject(f.thief), List.of("officer"), 1, theft, WEEK), NOW);
        index.offer(f.grant(f.officer, subject(f.steward), List.of(), 2, theft, WEEK), NOW);
        long during = theft.plusSeconds(1).toEpochMilli();
        assertThat(index.bookVersion(during)).isEqualTo(1L << 40);
        assertThat(index.isOfficer(agent(f.thief), during)).as("before the revocation the thief is an officer").isTrue();
        assertThat(index.standing(f.steward.peerId(), during)).isEqualTo(Standing.NONE);

        // the founder revokes the officer: everything it signed lapses (D15), the founder's book counts again
        index.offer(f.grant(f.founder, subject(f.officer), List.of(), 2, theft.plusSeconds(300), WEEK), during);
        long after = theft.plusSeconds(301).toEpochMilli();
        assertThat(index.standing(f.officer.peerId(), after)).isEqualTo(Standing.NONE);
        assertThat(index.isOfficer(agent(f.thief), after)).isFalse();
        assertThat(index.bookVersion(after)).as("the 2^40 book lapsed; the founder's v1 counts").isEqualTo(1);
        assertThat(index.standing(f.steward.peerId(), after))
                .as("the steward's grant came from the revoked officer, so the steward fell too").isEqualTo(Standing.NONE);
        assertThat(index.judge(agent(f.thief), Permission.WRITE, "ledger", "x.Entry#v1", true, Map.of(), after).reason())
                .isEqualTo("standing");
        // a surviving signer re-issues what should stay
        index.offer(f.grant(f.founder, subject(f.steward), List.of("steward"), 3, theft.plusSeconds(302), WEEK), after);
        assertThat(index.standing(f.steward.peerId(), theft.plusSeconds(303).toEpochMilli())).isEqualTo(Standing.STEWARD);
    }

    @Test
    void chainsAreAtMostFourGrantsLongAndACycleWithoutTheFounderGivesNothing() {
        WarrantsIndex index = f.index();
        index.offer(f.book(f.founder, 1, T0, "guarded", List.of(), Map.of(), Map.of()), NOW);
        List<PeerIdentity> chain = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            chain.add(WarrantsFixtures.id("chain-" + i));
        }
        PeerIdentity signer = f.founder;
        for (PeerIdentity next : chain) {
            index.offer(f.grant(signer, subject(next), List.of("steward"), 1, T0, WEEK), NOW);
            signer = next;
        }
        for (int i = 0; i < 6; i++) {
            Standing expected = i < WarrantRules.MAX_CHAIN ? Standing.STEWARD : Standing.NONE;
            assertThat(index.standing(chain.get(i).peerId(), NOW)).as("link " + (i + 1)).isEqualTo(expected);
        }
        PeerIdentity a = WarrantsFixtures.id("cycle-a");
        PeerIdentity b = WarrantsFixtures.id("cycle-b");
        index.offer(f.grant(a, subject(b), List.of("steward"), 1, T0, WEEK), NOW);
        index.offer(f.grant(b, subject(a), List.of("steward"), 1, T0, WEEK), NOW);
        assertThat(index.standing(a.peerId(), NOW)).isEqualTo(Standing.NONE);
        assertThat(index.standing(b.peerId(), NOW)).isEqualTo(Standing.NONE);
    }

    @Test
    void onlyPeersSign() {
        // D21: an agent officer holds the data rights but its peer has no standing, so nothing it signs counts
        WarrantsIndex index = f.index();
        String agentOfficer = WarrantRules.agentSubject(agent(f.officer));
        index.offer(f.book(f.founder, 1, T0, "guarded", List.of(agentOfficer), WarrantsFixtures.roles(),
                WarrantsFixtures.spaces()), NOW);
        index.offer(f.grant(f.founder, agentOfficer, List.of("officer"), 1, T0, WEEK), NOW);
        assertThat(index.isOfficer(agent(f.officer), NOW)).isTrue();
        assertThat(index.judge(agent(f.officer), Permission.WRITE, "ledger", "x.Entry#v1", true, Map.of(), NOW)
                .permitted()).isTrue();
        assertThat(index.standing(f.officer.peerId(), NOW)).isEqualTo(Standing.NONE);
        index.offer(f.grant(f.officer, subject(f.member), List.of("worker"), 1, T0, WEEK), NOW);
        assertThat(index.grant(subject(f.member), NOW)).isEmpty();
        assertThat(index.isOfficer(f.officer.agent("other"), NOW)).as("another agent of the peer is no officer").isFalse();
    }

    @Test
    void aGrantPastNotAfterGrantsNothingAndTheViewMovesOnTheClock() {
        WarrantsIndex index = standard();
        index.offer(f.grant(f.founder, subject(f.worker), List.of("worker"), 1, T0, WEEK), NOW);
        long justBefore = T0.plus(WEEK).toEpochMilli() - 1;
        long atExpiry = T0.plus(WEEK).toEpochMilli();
        assertThat(index.roles(agent(f.worker), justBefore)).contains("worker");
        assertThat(index.roles(agent(f.worker), atExpiry)).doesNotContain("worker");
        assertThat(index.judge(agent(f.worker), Permission.TAKE, "jobs", "x.Job#v1", false, Map.of(), atExpiry).reason())
                .isEqualTo("expired");
        // MAX_DRIFT before notBefore counts (a signer whose clock runs ahead); earlier does not
        index.offer(f.grant(f.founder, subject(f.member), List.of("worker"), 1, T0.plus(Duration.ofHours(1)), WEEK), NOW);
        long drift = T0.plus(Duration.ofHours(1)).minus(WarrantRules.MAX_DRIFT).toEpochMilli();
        assertThat(index.roles(agent(f.member), drift - 1)).doesNotContain("worker");
        assertThat(index.roles(agent(f.member), drift)).contains("worker");
    }

    @Test
    void aNewerGrantRevokesWhatItOmitsFromTheHintOrTheSpace() {
        WarrantsIndex index = standard();
        RoleGrant v1 = f.grant(f.founder, subject(f.worker), List.of("worker", "reporter"), 1, T0, WEEK);
        RoleGrant v2 = f.grant(f.founder, subject(f.worker), List.of("reporter"), 2, T0.plusSeconds(5), WEEK);
        index.offerHint(List.of(v2), NOW);
        index.offer(v1, NOW);
        assertThat(index.roles(agent(f.worker), NOW)).containsExactlyInAnyOrder("reporter", "member");
        RoleGrant revoke = f.grant(f.founder, subject(f.worker), List.of(), 3, T0.plusSeconds(6), WEEK);
        index.offer(revoke, NOW);
        assertThat(index.roles(agent(f.worker), NOW)).containsExactly("member");
    }

    @Test
    void twoSignersRacingOneVersionConvergeWhateverTheOrder() {
        // AZ-Q-REL-04: 100 arrival orders of two racing books and two racing grants give one view
        List<Object> records = new ArrayList<>();
        records.add(f.firstBook());
        records.add(f.grant(f.founder, subject(f.officer), List.of("officer"), 1, T0, WEEK));
        records.add(f.book(f.founder, 2, T0.plusSeconds(10), "guarded", List.of(subject(f.officer)), Map.of(), Map.of()));
        records.add(f.book(f.officer, 2, T0.plusSeconds(10), "closed", List.of(subject(f.officer)), Map.of(), Map.of()));
        records.add(f.grant(f.founder, subject(f.worker), List.of("worker"), 2, T0.plusSeconds(10), WEEK));
        records.add(f.grant(f.officer, subject(f.worker), List.of("reporter"), 2, T0.plusSeconds(10), WEEK));
        Set<String> digests = new HashSet<>();
        Random random = new Random(404);
        for (int run = 0; run < 100; run++) {
            List<Object> order = new ArrayList<>(records);
            Collections.shuffle(order, random);
            WarrantsIndex index = f.index();
            for (Object r : order) {
                if (r instanceof RoleBook b) {
                    index.offer(b, NOW);
                } else {
                    index.offer((RoleGrant) r, NOW);
                }
            }
            digests.add(index.digest(NOW));
        }
        assertThat(digests).as("one view over 100 orders").hasSize(1);
    }

    @Test
    void forgeriesAreRefusedAndStrike() {
        WarrantsIndex index = standard();
        RoleGrant good = f.grant(f.founder, subject(f.worker), List.of("worker"), 1, T0, WEEK);
        // a record carried by a peer other than its signer
        assertThat(index.judgeRecord(good, agent(f.spoiler), NOW)).satisfies(v -> {
            assertThat(v.counts()).isFalse();
            assertThat(v.strikes()).isTrue();
        });
        // a record of another group
        WarrantsFixtures other = new WarrantsFixtures(GroupId.of("zSomeOtherWarrantedGroup1111111111111111"));
        RoleGrant foreign = other.grant(f.founder, subject(f.worker), List.of("worker"), 1, T0, WEEK);
        assertThat(index.offer(foreign, NOW)).isEqualTo(WarrantsIndex.Offer.INVALID);
        assertThat(index.judgeRecord(foreign, agent(f.founder), NOW).strikes()).isTrue();
        // a tampered signature
        RoleGrant tampered = good.withSig(new byte[64]);
        assertThat(index.offer(tampered, NOW)).isEqualTo(WarrantsIndex.Offer.INVALID);
        // a self-signed officer grant from a signer with no standing: late evidence, no strike (WS-2)
        RoleGrant selfOfficer = f.grant(f.spoiler, subject(f.spoiler), List.of("officer"), 1, T0, WEEK);
        assertThat(index.judgeRecord(selfOfficer, agent(f.spoiler), NOW)).satisfies(v -> {
            assertThat(v.reason()).isEqualTo("standing");
            assertThat(v.strikes()).isFalse();
        });
    }

    @Test
    void theIndexKeepsItsBounds() {
        WarrantsIndex index = standard();
        int subjects = index.subjectCount();
        int added = 0;
        for (int i = 0; added + subjects < WarrantsIndex.MAX_SUBJECTS + 10; i++) {
            byte[] hash = new byte[32];
            hash[0] = (byte) i;
            hash[1] = (byte) (i >> 8);
            index.offer(f.grant(f.spoiler, WarrantRules.delegationSubject(hash), List.of("worker"), 1, T0, WEEK), NOW);
            added++;
        }
        assertThat(index.subjectCount()).isEqualTo(WarrantsIndex.MAX_SUBJECTS);
        // a full index still takes a grant from a signer with standing: it forgets a subject no signer with standing named
        assertThat(index.offer(f.grant(f.founder, subject(f.worker), List.of("worker"), 1, T0, WEEK), NOW))
                .isEqualTo(WarrantsIndex.Offer.ADDED);
        assertThat(index.subjectCount()).isEqualTo(WarrantsIndex.MAX_SUBJECTS);
        assertThat(index.roles(agent(f.worker), NOW)).contains("worker");
        // a flood from a signer without standing grants and denies nothing
        assertThat(index.standing(f.officer.peerId(), NOW)).isEqualTo(Standing.OFFICER);
        assertThat(index.grants(NOW)).hasSize(3);
        // per subject and signer only the newest four are kept
        for (int v = 1; v <= 10; v++) {
            index.offer(f.grant(f.founder, subject(f.officer), List.of("officer"), v, T0.plusMillis(v), WEEK), NOW);
        }
        assertThat(index.grant(subject(f.officer), NOW).orElseThrow().version()).isEqualTo(10);
    }

    /**
     * Two officers revoking each other fail closed. Since D46 an officer cannot replace a grant the founder signed, so
     * the loop needs officers that a third officer granted: then each revocation outranks the grant it replaces.
     */
    @Test
    void twoOfficersRevokingEachOtherFailClosed() {
        WarrantsIndex index = f.index();
        PeerIdentity a = WarrantsFixtures.id("officer-a");
        PeerIdentity b = WarrantsFixtures.id("officer-b");
        index.offer(f.book(f.founder, 1, T0, "guarded", List.of(subject(f.officer), subject(a), subject(b)), Map.of(), Map.of()), NOW);
        index.offer(f.grant(f.founder, subject(f.officer), List.of("officer"), 1, T0, WEEK), NOW);
        index.offer(f.grant(f.officer, subject(a), List.of("officer"), 1, T0, WEEK), NOW);
        index.offer(f.grant(f.officer, subject(b), List.of("officer"), 1, T0, WEEK), NOW);
        index.offer(f.grant(a, subject(b), List.of(), 2, T0.plusSeconds(1), WEEK), NOW);
        index.offer(f.grant(b, subject(a), List.of(), 2, T0.plusSeconds(1), WEEK), NOW);
        assertThat(index.contested(NOW)).isTrue();
        assertThat(index.standing(a.peerId(), NOW)).isEqualTo(Standing.NONE);
        assertThat(index.standing(b.peerId(), NOW)).isEqualTo(Standing.NONE);
        assertThat(index.isOfficer(agent(f.founder), NOW)).isTrue();

        // D46: officers the founder granted cannot revoke each other at all, so they never contest
        WarrantsIndex founded = f.index();
        founded.offer(f.book(f.founder, 1, T0, "guarded", List.of(subject(a), subject(b)), Map.of(), Map.of()), NOW);
        founded.offer(f.grant(f.founder, subject(a), List.of("officer"), 1, T0, WEEK), NOW);
        founded.offer(f.grant(f.founder, subject(b), List.of("officer"), 1, T0, WEEK), NOW);
        founded.offer(f.grant(a, subject(b), List.of(), 2, T0.plusSeconds(1), WEEK), NOW);
        founded.offer(f.grant(b, subject(a), List.of(), 2, T0.plusSeconds(1), WEEK), NOW);
        assertThat(founded.contested(NOW)).isFalse();
        assertThat(founded.standing(a.peerId(), NOW)).isEqualTo(Standing.OFFICER);
        assertThat(founded.standing(b.peerId(), NOW)).isEqualTo(Standing.OFFICER);
    }

    /**
     * D36 (2026-12-10): a permission names a namespaced schema name, by its full name or a tail after {@code .},
     * {@code $} or {@code /}; the judge never throws on a kind, and a refusal names the kind by its last tail.
     */
    @Test
    void namespacedKindsMatchByTheirTailAndTheJudgeNeverThrowsOnAKind() {
        String finding = "https://example.org/console#Finding";
        String chat = "https://example.org/agentspaces/a2ui/v1/ChatMessage";
        Map<String, RoleBook.CustomRole> roles = new java.util.LinkedHashMap<>(WarrantsFixtures.roles());
        roles.put("analyst", new RoleBook.CustomRole("Writes findings", List.of(Permission.parse("write findings/console#Finding own"))));
        roles.put("talker", new RoleBook.CustomRole("Writes chat lines", List.of(Permission.parse("write lines/ChatMessage own"),
                Permission.parse("take lines/" + chat + " any"))));
        roles.put("old", new RoleBook.CustomRole("The name before D36", List.of(Permission.parse("write lines/ChatMessage#v1 own"))));
        Map<String, RoleBook.SpaceRule> spaces = new java.util.LinkedHashMap<>(WarrantsFixtures.spaces());
        spaces.put("findings", new RoleBook.SpaceRule("closed", null));
        spaces.put("lines", new RoleBook.SpaceRule("closed", null));
        WarrantsIndex index = f.index();
        index.offer(f.book(f.founder, 1, T0, "guarded", List.of(), roles, spaces), NOW);
        index.offer(f.grant(f.founder, subject(f.worker), List.of("analyst", "talker"), 1, T0, WEEK), NOW);
        index.offer(f.grant(f.founder, subject(f.member), List.of("old"), 1, T0, WEEK), NOW);

        assertThat(index.judge(agent(f.worker), Permission.WRITE, "findings", finding, true, Map.of(), NOW).permitted()).isTrue();
        assertThat(index.judge(agent(f.worker), Permission.WRITE, "lines", chat, true, Map.of(), NOW).permitted()).isTrue();
        assertThat(index.judge(agent(f.worker), Permission.TAKE, "lines", chat, false, Map.of(), NOW).permitted())
                .as("the full name covers itself").isTrue();
        assertThat(index.judge(agent(f.worker), Permission.WRITE, "lines", "x.ChatMessage", true, Map.of(), NOW).permitted())
                .as("a Java name still matches by its last segment").isTrue();

        // the member's ChatMessage#v1 names no tail of the IRI: refused, counted by reason, never thrown
        WarrantsIndex.Decision old = index.judge(agent(f.member), Permission.WRITE, "lines", chat, true, Map.of(), NOW);
        assertThat(old.permitted()).isFalse();
        assertThat(old.reason()).isEqualTo("kind");
        assertThat(old.explain()).startsWith("write lines/ChatMessage own needs role officer or talker");
        // a member without any permission on findings: refused by posture, the kind named by its tail after the last /
        WarrantsIndex.Decision none = index.judge(agent(f.member), Permission.WRITE, "findings", finding, true, Map.of(), NOW);
        assertThat(none.permitted()).isFalse();
        assertThat(none.explain()).startsWith("write findings/console#Finding own needs role analyst or officer");
        // inexpressible names and spaces explain without throwing
        assertThat(index.judge(agent(f.member), Permission.WRITE, "findings", "https://example.org/app/", true, Map.of(), NOW)
                .explain()).startsWith("write findings/https://example.org/app/ own needs");
        assertThat(index.judge(agent(f.member), Permission.WRITE, "findings", "a.b,c", true, Map.of(), NOW).explain())
                .startsWith("write findings own needs");
        assertThat(index.judge(agent(f.member), Permission.WRITE, "findings", "x." + "K".repeat(300), true, Map.of(), NOW)
                .explain()).startsWith("write findings own needs");
        WarrantsIndex.Decision badSpace = index.judge(agent(f.member), Permission.TAKE, "no/such space", finding, false,
                Map.of(), NOW);
        assertThat(badSpace.permitted()).as("guarded by default: another's entry is no candidate").isFalse();
        assertThat(badSpace.explain()).startsWith("take no/such space/console#Finding any needs");
        assertThat(WarrantsIndex.neededText(Permission.WRITE, "no/such space", finding, Permission.OWN, List.of()))
                .isEqualTo("write no/such space/console#Finding own");
    }

    @Test
    void listenersHearTheViewMove() {
        WarrantsIndex index = f.index();
        int[] heard = {0};
        index.onChange(() -> heard[0]++);
        index.offer(f.firstBook(), NOW);
        assertThat(heard[0]).isEqualTo(1);
        index.offer(f.firstBook(), NOW);
        assertThat(heard[0]).as("a known record moves nothing").isEqualTo(1);
        index.offer(f.grant(f.founder, subject(f.officer), List.of("officer"), 1, T0, WEEK), NOW);
        assertThat(heard[0]).isEqualTo(2);
    }

    /**
     * D46, outrank to replace (authorization audit 2026-12-10, AZ6-01). Before D46 a steward's newer grant for an
     * officer's subject, naming {@code member}, became the subject's newest: the officer lost {@code officer}, its standing,
     * and by D15 every book and grant it signed. Now a newer grant replaces the counted one only when its signer stands at
     * least as high as the counted grant's signer and may grant every role either names. PREVENTED: the steward's grants
     * over the officer, over a grant the founder signed and over a grant naming {@code officer} never count, and the record
     * judge refuses them as {@code outranked} without a strike. Allowed: a steward over another steward's grant, an
     * officer over a steward's, and the founder over anything.
     */
    @Test
    void aStewardCannotDemoteAnOfficerOrReplaceAHigherSignersGrant() {
        WarrantsIndex index = standard();
        index.offer(f.book(f.officer, 2, T0.plusSeconds(5), "guarded", List.of(subject(f.officer)), WarrantsFixtures.roles(),
                WarrantsFixtures.spaces()), NOW);
        index.offer(f.grant(f.officer, subject(f.worker), List.of("worker"), 1, T0.plusSeconds(5), WEEK), NOW);
        index.offer(f.grant(f.founder, subject(f.member), List.of("worker"), 1, T0.plusSeconds(5), WEEK), NOW);
        assertThat(index.bookVersion(NOW)).isEqualTo(2);

        // the steward's newer grants: over the officer, over a grant the officer signed, over the founder's
        RoleGrant demote = f.grant(f.steward, subject(f.officer), List.of("member"), 2, T0.plusSeconds(10), WEEK);
        RoleGrant overWorker = f.grant(f.steward, subject(f.worker), List.of(), 2, T0.plusSeconds(10), WEEK);
        RoleGrant overFounders = f.grant(f.steward, subject(f.member), List.of(), 2, T0.plusSeconds(10), WEEK);
        for (RoleGrant g : List.of(demote, overWorker, overFounders)) {
            WarrantsIndex.RecordVerdict v = index.judgeRecord(g, agent(f.steward), NOW);
            assertThat(v.counts()).as(g.subject() + " refused at the record judge").isFalse();
            assertThat(v.reason()).isEqualTo("outranked");
            assertThat(v.strikes()).as("it verifies: no strike").isFalse();
            index.offer(g, NOW); // as a hint would carry it: the index drops it all the same
        }
        assertThat(index.officers(NOW)).as("PREVENTED: the officer keeps officer").contains(subject(f.officer));
        assertThat(index.standing(f.officer.peerId(), NOW)).isEqualTo(Standing.OFFICER);
        assertThat(index.bookVersion(NOW)).as("and its book keeps counting").isEqualTo(2);
        assertThat(index.grant(subject(f.worker), NOW).orElseThrow().roles()).as("the officer's grant counts").containsExactly("worker");
        assertThat(index.grant(subject(f.member), NOW).orElseThrow().issuer()).as("the founder's grant counts").isEqualTo(f.founder.peerId());

        // a steward over another steward's grant: equal standing, every role one a steward grants
        index.offer(f.grant(f.steward, subject(f.thief), List.of("steward"), 1, T0.plusSeconds(11), WEEK), NOW);
        PeerIdentity third = WarrantsFixtures.id("third-steward");
        index.offer(f.grant(f.thief, subject(third), List.of("worker"), 1, T0.plusSeconds(12), WEEK), NOW);
        index.offer(f.grant(f.steward, subject(third), List.of(), 2, T0.plusSeconds(13), WEEK), NOW);
        assertThat(index.grant(subject(third), NOW).orElseThrow().roles()).as("a steward revokes another steward's grant").isEmpty();
        // an officer over a steward's grant, and the founder over the officer's
        index.offer(f.grant(f.officer, subject(third), List.of("reporter"), 3, T0.plusSeconds(14), WEEK), NOW);
        assertThat(index.grant(subject(third), NOW).orElseThrow().roles()).containsExactly("reporter");
        index.offer(f.grant(f.founder, subject(f.worker), List.of(), 3, T0.plusSeconds(15), WEEK), NOW);
        assertThat(index.grant(subject(f.worker), NOW).orElseThrow().roles()).as("the founder revokes the officer's grant").isEmpty();

        // the rule itself
        assertThat(WarrantRules.replaceRefusal(Standing.FOUNDER, List.of("officer"), Standing.STEWARD, List.of("member"))).isPresent();
        assertThat(WarrantRules.replaceRefusal(Standing.STEWARD, List.of("officer"), Standing.STEWARD, List.of())).as("a role it may not grant")
                .isPresent();
        assertThat(WarrantRules.replaceRefusal(Standing.OFFICER, List.of("officer"), Standing.OFFICER, List.of())).isEmpty();
    }

    /**
     * srad/person-subject.md §5 (core half), decisions 1 to 3: a {@code person:} grant is looked up by
     * {@link WarrantsIndex#personRoles}: live, expired, ended (D65) and revoked; outranked by D46 like any grant; counted
     * against the subject cap. It names only the book's custom roles that carry no permission, and it never gives any
     * agent or peer a right: no write, take or read, no standing, no officer.
     */
    @Test
    void aPersonGrantIsLookedUpOnlyAndNeverGivesAnAgentARight() {
        WarrantsIndex index = standard();
        Map<String, RoleBook.CustomRole> roles = new java.util.LinkedHashMap<>(WarrantsFixtures.roles());
        roles.put("analyst", new RoleBook.CustomRole("Acknowledges alerts in the watch app", List.of()));
        roles.put("auditor", new RoleBook.CustomRole("Reads the watch app's history", List.of()));
        index.offer(f.book(f.founder, 2, T0.plusSeconds(1), "guarded", List.of(subject(f.officer)), roles,
                WarrantsFixtures.spaces()), NOW);
        String ana = WarrantRules.personSubject("https://login.example.org", "ana");
        String bo = WarrantRules.personSubject("https://login.example.org", "bo");
        int subjects = index.subjectCount();
        assertThat(index.personRoles(ana, NOW)).as("no grant").isEmpty();

        // live: the custom roles without permissions; a role that carries permissions is never a person's
        index.offer(f.grant(f.founder, ana, List.of("analyst", "auditor", "worker"), 1, T0, WEEK), NOW);
        assertThat(index.subjectCount()).as("people count against the subject cap").isEqualTo(subjects + 1);
        assertThat(index.personRoles(ana, NOW)).containsExactly("analyst", "auditor");
        assertThat(index.personRoles(ana, T0.plus(WEEK).toEpochMilli() - 1)).containsExactly("analyst", "auditor");
        assertThat(index.personRoles(ana, T0.plus(WEEK).toEpochMilli())).as("expired at notAfter").isEmpty();
        assertThatThrownBy(() -> index.personRoles(subject(f.member), NOW)).hasMessageContaining("person:");

        // never a right for anyone: no agent, peer or delegation is judged under a person subject
        for (var who : List.of(f.member, f.worker, f.steward)) {
            assertThat(index.subjectsOf(agent(who), NOW)).noneMatch(WarrantRules::isPersonSubject);
            assertThat(index.roles(agent(who), NOW)).doesNotContain("analyst", "auditor", "worker");
            assertThat(index.peerReads(who.peerId(), "ledger", NOW)).isFalse();
            assertThat(index.peerWrites(who.peerId(), "ledger", NOW)).isFalse();
            assertThat(index.judge(agent(who), Permission.WRITE, "ledger", null, true, Map.of(), NOW).permitted()).isFalse();
            assertThat(index.judge(agent(who), Permission.READ, "ledger", null, false, Map.of(), NOW).permitted()).isFalse();
            assertThat(index.judge(agent(who), Permission.TAKE, "jobs", null, false, Map.of(), NOW).permitted())
                    .as("a person's worker grant gives no agent take on jobs").isFalse();
        }
        assertThat(index.officers(NOW)).noneMatch(WarrantRules::isPersonSubject);
        assertThat(index.signers(NOW).keySet()).hasSize(3); // the founder, the officer, the steward: a person never signs

        // D46: a steward cannot revoke the founder's person grant; the founder can
        index.offer(f.grant(f.steward, ana, List.of(), 2, T0.plusSeconds(2), WEEK), NOW);
        assertThat(index.personRoles(ana, NOW)).as("outranked").containsExactly("analyst", "auditor");
        index.offer(f.grant(f.founder, ana, List.of(), 3, T0.plusSeconds(3), WEEK), NOW);
        assertThat(index.personRoles(ana, NOW)).as("revoked").isEmpty();

        // D65: an ended grant counts for no lookup from its end on
        RoleGrant live = f.grant(f.officer, bo, List.of("analyst"), 1, T0, WEEK);
        index.offer(live, NOW);
        assertThat(index.personRoles(bo, NOW)).containsExactly("analyst");
        Instant end = Instant.ofEpochMilli(NOW).plusSeconds(1);
        RoleGrant unsigned = new RoleGrant(1, f.group, bo, List.of("analyst"), 2, 2,
                new ai.badmonkey.agentspaces.common.hlc.HlcTimestamp(end.toEpochMilli(), 0, f.officer.peerId().value()),
                end.minus(WarrantRules.MAX_GRANT_LIFETIME), end, f.officer.peerId(), f.officer.rawPublicKey(), null);
        index.offer(unsigned.withSig(f.officer.sign(unsigned.signingBytes())), NOW);
        assertThat(index.personRoles(bo, NOW)).as("before its end").containsExactly("analyst");
        assertThat(index.personRoles(bo, end.toEpochMilli())).as("ended (D65)").isEmpty();
    }
}
