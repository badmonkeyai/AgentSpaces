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

import ai.badmonkey.agentspaces.api.ad.SpaceAdvertisement;
import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.space.replicated.SpaceAdmission.EntryFacts;
import ai.badmonkey.agentspaces.space.replicated.SpaceAdmission.Scope;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;

import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.NOW;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.T0;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.WEEK;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.agent;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.subject;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The per-entry judgement of srad/authorization.md §3.2 to §3.4 and AZ-E-01 to E-08, E-14: the posture table, own and
 * any, kinds, reserved kinds, attested tags, observer, officer, the refusal reasons, counters and log, and the
 * authorizer's answers (AZ-E-05, E-06).
 */
class WarrantsAdmissionTest {

    private static final String JOB = "com.example.Job#v1";
    private static final String CHAT = "com.example.ChatMessage#v1";
    private static final String ORDER = "com.example.Order#v1";

    private final WarrantsFixtures f = new WarrantsFixtures();
    private final WarrantsIndex index = f.index();

    WarrantsAdmissionTest() {
        index.offer(f.firstBook(), NOW);
        index.offer(f.grant(f.founder, subject(f.officer), List.of("officer"), 1, T0, WEEK), NOW);
        index.offer(f.grant(f.founder, subject(f.worker), List.of("worker", "door"), 1, T0, WEEK), NOW);
        index.offer(f.grant(f.founder, subject(f.steward), List.of("observer"), 1, T0, WEEK), NOW);
    }

    private boolean admits(AgentId agent, String space, Scope scope, String kind, AgentId owner, Map<String, String> tags) {
        return new WarrantsAdmission(index, space).admitsEntry(agent, scope, new EntryFacts(kind, owner, tags, null), NOW);
    }

    @Test
    void theRuleIsTheReusedAuthorizerRuleJudgedPerEntry() {
        WarrantsAdmission jobs = new WarrantsAdmission(index, "jobs");
        assertThat(jobs.rule()).as("D3: no new admission value").isEqualTo(SpaceAdvertisement.Admission.AUTHORIZER);
        assertThat(jobs.judgesEntries()).isTrue();
        assertThat(jobs.strikesOnRefusal()).isFalse();
    }

    @Test
    void thePostureTableForAMemberWithNoGrant() {
        AgentId m = agent(f.member);
        AgentId other = agent(f.worker);
        // guarded (jobs): write own, take own, never take another's
        assertThat(admits(m, "jobs", Scope.WRITE, JOB, m, Map.of())).isTrue();
        assertThat(admits(m, "jobs", Scope.TAKE, JOB, m, Map.of())).isTrue();
        assertThat(admits(m, "jobs", Scope.TAKE, JOB, other, Map.of())).isFalse();
        // open (lobby): take any
        assertThat(admits(m, "lobby", Scope.TAKE, JOB, other, Map.of())).isTrue();
        // closed (ledger): nothing
        assertThat(admits(m, "ledger", Scope.WRITE, JOB, m, Map.of())).isFalse();
        assertThat(index.judge(m, "read", "ledger", null, false, Map.of(), NOW).permitted()).isFalse();
        // a space the book does not name takes the default, guarded (AZ-M-04)
        assertThat(admits(m, "elsewhere", Scope.WRITE, JOB, m, Map.of())).isTrue();
        assertThat(admits(m, "elsewhere", Scope.TAKE, JOB, other, Map.of())).isFalse();
        // a claim before its record: an unknown writer counts as another's
        assertThat(admits(m, "jobs", Scope.TAKE, JOB, null, Map.of())).isFalse();
    }

    @Test
    void rolesAddPermissionsByKindAndWhose() {
        AgentId w = agent(f.worker);
        AgentId m = agent(f.member);
        assertThat(admits(w, "jobs", Scope.TAKE, JOB, m, Map.of())).as("take jobs any").isTrue();
        assertThat(admits(agent(f.member), "ledger", Scope.WRITE, ORDER, m, Map.of())).isFalse();
        index.offer(f.grant(f.founder, subject(f.member), List.of("orders"), 1, T0, WEEK), NOW);
        assertThat(admits(m, "ledger", Scope.WRITE, ORDER, m, Map.of())).as("write ledger/Order#v1 own").isTrue();
        assertThat(admits(m, "ledger", Scope.WRITE, JOB, m, Map.of())).as("another kind").isFalse();
        assertThat(index.judge(m, "write", "ledger", JOB, true, Map.of(), NOW).reason()).isEqualTo("kind");
        // reserved kinds need a permission naming them, in every posture
        assertThat(admits(m, "lobby", Scope.WRITE, WarrantRules.GRANT_TYPE, m, Map.of())).isFalse();
        assertThat(admits(m, "lobby", Scope.WRITE, WarrantsIndex.CREDENTIAL_TYPE, m, Map.of())).isFalse();
    }

    @Test
    void anAttestedTagCountsOnlyFromAWriterThatStampsIt() {
        AgentId m = agent(f.member);
        AgentId door = agent(f.worker);
        Map<String, String> personLine = Map.of("subject", "person:ana", "thread", "main");
        assertThat(admits(m, "chat", Scope.WRITE, CHAT, m, Map.of("thread", "main"))).isTrue();
        assertThat(admits(m, "chat", Scope.WRITE, CHAT, m, personLine)).as("WS-1: a forged person line").isFalse();
        assertThat(index.refusals().count("chat", "write", "stamp")).isEqualTo(1);
        assertThat(admits(door, "chat", Scope.WRITE, CHAT, door, personLine)).as("the door stamps subject").isTrue();
        assertThat(admits(door, "chat", Scope.WRITE, ORDER, door, personLine)).as("but only on its kind").isFalse();
    }

    @Test
    void anObserverReadsAndWritesNothingThatCounts() {
        AgentId o = agent(f.steward); // granted observer alone in this fixture
        assertThat(index.roles(o, NOW)).containsExactly("observer");
        assertThat(index.judge(o, "read", "jobs", null, false, Map.of(), NOW).permitted()).isTrue();
        assertThat(index.judge(o, "read", "ledger", null, false, Map.of(), NOW).permitted()).isFalse();
        assertThat(admits(o, "jobs", Scope.WRITE, JOB, o, Map.of())).isFalse();
        assertThat(admits(o, "lobby", Scope.TAKE, JOB, o, Map.of())).isFalse();
    }

    @Test
    void anOfficerHoldsEveryRightAndIsCounted() {
        AgentId o = agent(f.officer);
        Map<String, String> personLine = Map.of("subject", "person:ana");
        assertThat(admits(o, "ledger", Scope.WRITE, JOB, o, personLine)).isTrue();
        assertThat(admits(o, "jobs", Scope.TAKE, JOB, agent(f.member), Map.of())).isTrue();
        assertThat(admits(o, WarrantRules.SPACE, Scope.TAKE, JOB, agent(f.member), Map.of())).isTrue();
        assertThat(index.refusals().officerWrites()).containsKey(subject(f.officer));
        assertThat(index.refusals().officerWrites().get(subject(f.officer)).count()).isEqualTo(1);
        assertThat(admits(agent(f.founder), "ledger", Scope.WRITE, JOB, agent(f.founder), Map.of())).isTrue();
    }

    @Test
    void theWarrantsSpaceTakesSignedRecordsFromSignersWithStanding() {
        WarrantsAdmission warrants = new WarrantsAdmission(index, WarrantRules.SPACE);
        RoleGrant byFounder = f.grant(f.founder, subject(f.member), List.of("reporter"), 2, T0, WEEK);
        EntryFacts facts = new EntryFacts(WarrantRules.GRANT_TYPE, agent(f.founder), Map.of(), () -> byFounder);
        assertThat(warrants.admitsEntry(agent(f.founder), Scope.WRITE, facts, NOW)).isTrue();
        assertThat(index.roles(agent(f.member), NOW)).as("an admitted record is offered to the index").contains("reporter");
        RoleGrant selfOfficer = f.grant(f.spoiler, subject(f.spoiler), List.of("officer"), 1, T0, WEEK);
        EntryFacts spoiled = new EntryFacts(WarrantRules.GRANT_TYPE, agent(f.spoiler), Map.of(), () -> selfOfficer);
        assertThat(warrants.admitsEntry(agent(f.spoiler), Scope.WRITE, spoiled, NOW)).isFalse();
        assertThat(warrants.strikesOnRefusal(agent(f.spoiler), spoiled, NOW)).as("late evidence: no strike").isFalse();
        assertThat(index.refusals().count(WarrantRules.SPACE, "write", "standing")).isEqualTo(1);
        EntryFacts carried = new EntryFacts(WarrantRules.GRANT_TYPE, agent(f.spoiler), Map.of(), () -> byFounder);
        assertThat(warrants.admitsEntry(agent(f.spoiler), Scope.WRITE, carried, NOW)).isFalse();
        assertThat(warrants.strikesOnRefusal(agent(f.spoiler), carried, NOW)).as("carried by another peer: forged").isTrue();
        EntryFacts other = new EntryFacts(JOB, agent(f.member), Map.of(), () -> "x");
        assertThat(warrants.admitsEntry(agent(f.member), Scope.WRITE, other, NOW)).as("other kinds need officer").isFalse();
        assertThat(warrants.admitsEntry(agent(f.officer), Scope.WRITE, other, NOW)).isTrue();
    }

    @Test
    void refusalsAreCountedByReasonAndLoggedOnceAMinute() {
        AgentId m = agent(f.member);
        WarrantsAdmission ledger = new WarrantsAdmission(index, "ledger");
        for (int i = 0; i < 5; i++) {
            ledger.admitsEntry(m, Scope.WRITE, new EntryFacts(JOB, m, Map.of(), null), NOW + i);
        }
        assertThat(index.refusals().count("ledger", "write", "no-grant")).isEqualTo(5);
        assertThat(index.refusals().logged()).isEqualTo(1);
        assertThat(index.refusals().suppressed()).isEqualTo(4);
        ledger.admitsEntry(m, Scope.WRITE, new EntryFacts(JOB, m, Map.of(), null), NOW + Refusals.LOG_INTERVAL_MILLIS);
        assertThat(index.refusals().logged()).isEqualTo(2);
        String explain = ledger.explain(m, Scope.WRITE, new EntryFacts(JOB, m, Map.of(), null), NOW).orElseThrow();
        assertThat(explain).contains("write ledger/Job#v1 own needs role").contains("officer").contains("posture closed");
        String take = new WarrantsAdmission(index, "jobs").explain(m, Scope.TAKE, new EntryFacts(JOB, agent(f.worker),
                Map.of(), null), NOW).orElseThrow();
        assertThat(take).as("scenario 1's message").contains("take jobs/Job#v1 any needs role officer or worker");
        assertThat(index.judge(m, "take", "jobs", JOB, false, Map.of(), NOW).reason()).isEqualTo("no-grant");
    }

    @Test
    void theAuthorizerAnswersFromTheBook() {
        Authorizer membership = (peer, operation, scope) -> operation != Authorizer.Operation.KEY_ROTATE;
        InstantSource clock = InstantSource.fixed(Instant.ofEpochMilli(NOW));
        WarrantsAuthorizer authorizer = new WarrantsAuthorizer(index, membership, clock);
        assertThat(authorizer.permits(f.member.peerId(), Authorizer.Operation.SPACE_READ, "jobs")).isTrue();
        assertThat(authorizer.permits(f.member.peerId(), Authorizer.Operation.SPACE_READ, "ledger")).isFalse();
        assertThat(authorizer.permits(f.member.peerId(), Authorizer.Operation.SPACE_WRITE, "ledger")).isFalse();
        assertThat(authorizer.permits(f.member.peerId(), Authorizer.Operation.SPACE_TAKE, "jobs"))
                .as("take own in guarded").isTrue();
        assertThat(authorizer.permits(f.member.peerId(), Authorizer.Operation.KEY_HOLDER, "ledger"))
                .as("KEY_HOLDER for a sealed space is read on it").isFalse();
        // CONNECTOR_SERVE is named by the book: only a holder of op CONNECTOR_SERVE ledger
        assertThat(authorizer.permits(f.member.peerId(), Authorizer.Operation.CONNECTOR_SERVE, "ledger")).isFalse();
        index.offer(f.grant(f.founder, subject(f.member), List.of("serve"), 1, T0, WEEK), NOW);
        assertThat(authorizer.permits(f.member.peerId(), Authorizer.Operation.CONNECTOR_SERVE, "ledger")).isTrue();
        assertThat(authorizer.permits(f.member.peerId(), Authorizer.Operation.CONNECTOR_SERVE, "other")).isFalse();
        // an operation the book does not name falls back to the group's own authorizer
        assertThat(authorizer.permits(f.member.peerId(), Authorizer.Operation.VOTE, "votes")).isTrue();
        assertThat(authorizer.permits(f.member.peerId(), Authorizer.Operation.KEY_ROTATE, "")).isFalse();
        assertThat(authorizer.permits(f.officer.peerId(), Authorizer.Operation.KEY_ROTATE, "")).as("officer").isTrue();
    }

    @Test
    void aDelegationSubjectCoversThePeersThatProveIt() {
        byte[] hash = new byte[32];
        hash[0] = 7;
        String delegation = WarrantRules.delegationSubject(hash);
        index.offer(f.grant(f.founder, delegation, List.of("worker"), 1, T0, WEEK), NOW);
        AgentId replica = agent(f.member);
        assertThat(index.roles(replica, NOW)).doesNotContain("worker");
        index.proveDelegations(f.member.peerId(), Map.of(delegation, T0.plus(WEEK)), NOW);
        assertThat(index.roles(replica, NOW)).contains("worker");
        assertThat(index.roles(f.member.agent("another"), NOW)).as("every agent of the proving peer").contains("worker");
    }

    /**
     * Phase 1 follow-up to §10.8 deviation 5: the delegation's expiry is applied on the space clock as a grant's
     * {@code notAfter} is (AZ-J-06): valid before it, nothing from it on, with no drift allowance after it, even while
     * the grant naming the delegation is still live.
     */
    @Test
    void aDelegationProvesNothingFromItsExpiryOnEvenUnderALiveGrant() {
        byte[] hash = new byte[32];
        hash[0] = 9;
        String delegation = WarrantRules.delegationSubject(hash);
        index.offer(f.grant(f.founder, delegation, List.of("worker"), 1, T0, WEEK), NOW);
        Instant expiry = T0.plus(Duration.ofDays(2)); // the delegation lapses five days before its grant
        index.proveDelegations(f.member.peerId(), Map.of(delegation, expiry), NOW);
        AgentId replica = agent(f.member);
        AgentId owner = agent(f.worker);
        java.util.concurrent.atomic.AtomicInteger moved = new java.util.concurrent.atomic.AtomicInteger();
        index.onChange(moved::incrementAndGet);

        // valid
        long valid = expiry.minus(Duration.ofDays(1)).toEpochMilli();
        assertThat(index.roles(replica, valid)).contains("worker");
        assertThat(index.delegationsOf(f.member.peerId(), valid)).containsExactly(delegation);
        assertThat(new WarrantsAdmission(index, "jobs").admitsEntry(replica, Scope.TAKE,
                new EntryFacts(JOB, owner, Map.of(), null), valid)).as("take jobs any under the delegation").isTrue();
        // the boundary: the last live instant, then the expiry itself
        long last = expiry.toEpochMilli() - 1;
        assertThat(index.roles(replica, last)).contains("worker");
        assertThat(index.roles(replica, expiry.toEpochMilli())).as("at notAfter it proves nothing").doesNotContain("worker");
        assertThat(index.roles(replica, expiry.plus(WarrantRules.MAX_DRIFT).toEpochMilli() - 1))
                .as("no drift allowance after expiry").doesNotContain("worker");
        assertThat(moved.get()).as("the expiry moves the view, so refused deltas are offered again").isPositive();
        // expired: the grant is still live, the delegation is not
        long expired = expiry.plus(Duration.ofDays(1)).toEpochMilli();
        assertThat(index.grant(delegation, expired).orElseThrow().liveAt(Instant.ofEpochMilli(expired))).isTrue();
        assertThat(index.delegationsOf(f.member.peerId(), expired)).isEmpty();
        assertThat(index.subjectsOf(replica, expired)).doesNotContain(delegation);
        WarrantsIndex.Decision d = index.judge(replica, "take", "jobs", JOB, false, Map.of(), expired);
        assertThat(d.permitted()).isFalse();
        assertThat(d.reason()).isEqualTo("expired");
        assertThat(d.explain()).contains("the delegation that proves the granted subject has expired");
        // a renewed delegation (a newer credential) proves it again
        index.proveDelegations(f.member.peerId(), Map.of(delegation, T0.plus(WEEK)), expired);
        assertThat(index.roles(replica, expired)).contains("worker");
    }

    /**
     * D25 (AZ-J-09 as written): a delegation signed by a key the counted book trusts proves its subject; one signed by
     * an untrusted key proves nothing; a newer book without the key ends its delegations at once; the expiry still
     * applies.
     */
    @Test
    void aDelegationCountsWhileTheBookTrustsItsSignerAndUntilItsExpiry() {
        PeerIdentity k2 = WarrantsFixtures.id("deployment-signer-k2");
        String k2Hex = java.util.HexFormat.of().formatHex(k2.rawPublicKey());
        byte[] hash = new byte[32];
        hash[0] = 11;
        String delegation = WarrantRules.delegationSubject(hash);
        byte[] other = new byte[32];
        other[0] = 12;
        String untrusted = WarrantRules.delegationSubject(other);
        index.offer(f.grant(f.founder, delegation, List.of("worker"), 1, T0, WEEK), NOW);
        index.offer(f.grant(f.founder, untrusted, List.of("worker"), 1, T0, WEEK), NOW);
        Instant expiry = T0.plus(Duration.ofDays(3));
        AgentId trustedReplica = agent(f.member);
        AgentId untrustedReplica = agent(f.spoiler);
        index.proveDelegations(f.member.peerId(), List.of(new WarrantsIndex.ProvedDelegation(delegation, expiry, k2Hex)), NOW);
        index.proveDelegations(f.spoiler.peerId(), List.of(new WarrantsIndex.ProvedDelegation(untrusted, expiry,
                java.util.HexFormat.of().formatHex(f.spoiler.rawPublicKey()))), NOW);

        // the first book trusts no key: neither delegation proves
        assertThat(index.roles(trustedReplica, NOW)).doesNotContain("worker");
        WarrantsIndex.Decision refused = index.judge(trustedReplica, "take", "jobs", JOB, false, Map.of(), NOW);
        assertThat(refused.reason()).isEqualTo("standing");
        assertThat(refused.explain()).contains("a key the book does not trust");

        // the founder's book v2 trusts K2: K2's delegation proves; the spoiler's own key does not (PREVENTED)
        index.offer(f.book(f.founder, 2, T0.plusSeconds(1), "guarded", List.of(WarrantsFixtures.subject(f.officer)),
                WarrantsFixtures.roles(), WarrantsFixtures.spaces(), List.of(k2Hex)), NOW);
        assertThat(index.roles(trustedReplica, NOW)).contains("worker");
        assertThat(new WarrantsAdmission(index, "jobs").admitsEntry(trustedReplica, Scope.TAKE,
                new EntryFacts(JOB, agent(f.worker), Map.of(), null), NOW)).isTrue();
        assertThat(index.roles(untrustedReplica, NOW)).doesNotContain("worker");
        assertThat(new WarrantsAdmission(index, "jobs").admitsEntry(untrustedReplica, Scope.TAKE,
                new EntryFacts(JOB, agent(f.worker), Map.of(), null), NOW)).as("an untrusted signer proves nothing").isFalse();

        // the expiry still applies to a trusted signer's delegation
        assertThat(index.roles(trustedReplica, expiry.toEpochMilli() - 1)).contains("worker");
        assertThat(index.roles(trustedReplica, expiry.toEpochMilli())).doesNotContain("worker");

        // a newer book without the key ends its delegations at once
        java.util.concurrent.atomic.AtomicInteger moved = new java.util.concurrent.atomic.AtomicInteger();
        index.onChange(moved::incrementAndGet);
        index.offer(f.book(f.founder, 3, T0.plusSeconds(2), "guarded", List.of(WarrantsFixtures.subject(f.officer)),
                WarrantsFixtures.roles(), WarrantsFixtures.spaces()), NOW);
        assertThat(index.roles(trustedReplica, NOW)).doesNotContain("worker");
        assertThat(index.judge(trustedReplica, "take", "jobs", JOB, false, Map.of(), NOW).reason()).isEqualTo("standing");
        assertThat(moved.get()).as("dropping the key moves the view").isPositive();

        // a steward cannot drop or add the key (D25, as D23 keeps the officers)
        index.offer(f.grant(f.founder, WarrantsFixtures.subject(f.steward), List.of("steward"), 2, T0, WEEK), NOW);
        index.offer(f.book(f.steward, 4, T0.plusSeconds(3), "guarded", List.of(WarrantsFixtures.subject(f.officer)),
                Map.of(), WarrantsFixtures.spaces(), List.of(k2Hex)), NOW);
        assertThat(index.bookVersion(NOW)).as("the steward's book that adds a key does not count").isEqualTo(3);
        index.offer(f.book(f.steward, 5, T0.plusSeconds(4), "guarded", List.of(WarrantsFixtures.subject(f.officer)),
                Map.of(), WarrantsFixtures.spaces()), NOW);
        assertThat(index.bookVersion(NOW)).as("one that keeps the keys (none) counts").isEqualTo(5);
        assertThat(index.roles(trustedReplica, NOW)).doesNotContain("worker");
    }

    /**
     * D27, closed until the book arrives: a replica with no counted book treats every space as {@code closed}. A
     * member's entry is refused ({@code no-book}, no strike) and the founder's entries, the book among them, are
     * admitted. The book moves the evidence; on reconsideration the member's earlier entry is admitted where the book
     * allows it (guarded {@code jobs}) and stays refused where it does not (closed {@code ledger}).
     */
    @Test
    void closedUntilTheBookArrivesThenTheEarlierEntryIsJudgedAgain() {
        WarrantsIndex fresh = f.index();
        AgentId m = agent(f.member);
        AgentId founder = agent(f.founder);
        WarrantsAdmission jobs = new WarrantsAdmission(fresh, "jobs");
        WarrantsAdmission ledger = new WarrantsAdmission(fresh, "ledger");
        WarrantsAdmission warrants = new WarrantsAdmission(fresh, WarrantRules.SPACE);
        java.util.concurrent.atomic.AtomicInteger moved = new java.util.concurrent.atomic.AtomicInteger();
        jobs.onEvidenceChange(moved::incrementAndGet);
        EntryFacts memberJob = new EntryFacts(JOB, m, Map.of(), null);
        EntryFacts memberOrder = new EntryFacts(ORDER, m, Map.of(), null);

        assertThat(jobs.posture(NOW)).as("every space is closed before the book").isEqualTo(
                ai.badmonkey.agentspaces.api.warrants.Posture.CLOSED);
        assertThat(jobs.admitsEntry(m, Scope.WRITE, memberJob, NOW)).as("a member's own write, no book").isFalse();
        assertThat(ledger.admitsEntry(m, Scope.WRITE, memberOrder, NOW)).isFalse();
        assertThat(jobs.admits(m, Scope.WRITE, NOW)).as("the coarse check refuses too").isFalse();
        assertThat(jobs.strikesOnRefusal(m, memberJob, NOW)).as("refused, not struck").isFalse();
        assertThat(fresh.refusals().count("jobs", "write", "no-book")).isEqualTo(1);
        assertThat(jobs.explain(m, Scope.WRITE, memberJob, NOW).orElseThrow())
                .contains("posture closed").contains("book none").contains("D27");
        assertThat(fresh.judge(m, "read", "jobs", null, false, Map.of(), NOW).permitted()).as("nor read").isFalse();
        assertThat(jobs.admitsEntry(founder, Scope.WRITE, new EntryFacts(JOB, founder, Map.of(), null), NOW))
                .as("the founder, the standing root, writes").isTrue();
        RoleGrant memberSelf = f.grant(f.member, subject(f.member), List.of("worker"), 1, T0, WEEK);
        assertThat(warrants.admitsEntry(m, Scope.WRITE, new EntryFacts(WarrantRules.GRANT_TYPE, m, Map.of(),
                () -> memberSelf), NOW)).as("a member's own grant has no standing").isFalse();

        var book = f.firstBook();
        assertThat(warrants.admitsEntry(founder, Scope.WRITE, new EntryFacts(WarrantRules.BOOK_TYPE, founder, Map.of(),
                () -> book), NOW)).as("the founder's book is admitted").isTrue();
        assertThat(fresh.bookVersion(NOW)).isEqualTo(1);
        assertThat(moved.get()).as("the book moves the evidence: refusals are reconsidered").isPositive();

        // reconsideration: the same entries judged again under the book
        assertThat(jobs.admitsEntry(m, Scope.WRITE, memberJob, NOW + 1)).as("guarded jobs: own write admitted").isTrue();
        assertThat(ledger.admitsEntry(m, Scope.WRITE, memberOrder, NOW + 1)).as("closed ledger: still refused").isFalse();
        assertThat(fresh.judge(m, "write", "ledger", ORDER, true, Map.of(), NOW + 1).reason()).isEqualTo("no-grant");
        assertThat(jobs.posture(NOW + 1)).isEqualTo(ai.badmonkey.agentspaces.api.warrants.Posture.GUARDED);
    }
}
