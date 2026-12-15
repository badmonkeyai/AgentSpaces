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

import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.space.replicated.SpaceAdmission.EntryFacts;
import ai.badmonkey.agentspaces.space.replicated.SpaceAdmission.Scope;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.NOW;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.T0;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.WEEK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * D64 (srad/authorization.md §6.8, §10.28): the table of delegations peers proved is bounded per group. A departed
 * peer's proof goes at its delegation's expiry, when no live grant names any of its subjects (after
 * {@link WarrantsIndex#UNGRANTED_GRACE}), or past the cap, least recently proven first; a revoked delegation is never
 * kept; a present peer's proof is never dropped but by revocation, so no admission outcome changes for a live writer,
 * or for a departed writer whose grant is live and whose proof is within the cap. On the index, on a fixed clock.
 */
class ProvedDelegationBoundsTest {

    private static final String JOB = "com.example.Job#v1";

    private final WarrantsFixtures f = new WarrantsFixtures();
    /** The peers in the group's view now. */
    private final Set<PeerId> present = new HashSet<>();
    /** The delegation subjects the group revoked. */
    private final Set<String> revoked = new HashSet<>();
    private final WarrantsIndex index = new WarrantsIndex(f.group, f.founder.peerId(), peer -> false,
            present::contains, proof -> revoked.contains(proof.subject()));
    private final String delegation = WarrantRules.delegationSubject(hash(42));

    ProvedDelegationBoundsTest() {
        index.offer(f.firstBook(), NOW);
        index.offer(f.grant(f.founder, delegation, List.of("worker"), 1, T0, WEEK), NOW);
    }

    private static byte[] hash(int n) {
        byte[] hash = new byte[32];
        hash[0] = (byte) n;
        return hash;
    }

    private static PeerId key(String name) {
        return WarrantsFixtures.id(name).peerId();
    }

    private void prove(PeerId peer, String subject, Instant notAfter, long now) {
        index.proveDelegations(peer, Map.of(subject, notAfter), now);
    }

    /** Whether the peer's agent may take another's job in {@code jobs}, which only the delegation's role allows. */
    private boolean admitsTake(PeerId peer, long now) {
        AgentId agent = new AgentId(peer, "app");
        AgentId owner = WarrantsFixtures.agent(f.worker);
        return new WarrantsAdmission(index, "jobs").admitsEntry(agent, Scope.TAKE, new EntryFacts(JOB, owner, Map.of(),
                null), now);
    }

    @Test
    void theDefaultCapIs4096PerGroup() {
        assertThat(WarrantsIndex.DEFAULT_MAX_PROVED_PEERS).isEqualTo(4096);
        assertThat(index.maxProvedPeers()).isEqualTo(4096);
        assertThat(f.index().maxProvedPeers()).isEqualTo(4096);
    }

    /**
     * A crash-looping deployment: each restart is a new peer key under the same delegation, and the one before it
     * departs. The table keeps at most the cap, evicting the least recently proven departed key first, and counts it; a
     * stable live member proven before the loop is never evicted; the departed keys within the cap still prove.
     */
    @Test
    void aCrashLoopOfPeerKeysUnderOneDelegationKeepsAtMostTheCapEvictingTheEldest() {
        int cap = 8;
        int restarts = 20;
        index.maxProvedPeers(cap);
        PeerId stable = key("stable-member");
        present.add(stable);
        prove(stable, delegation, T0.plus(WEEK), NOW);

        List<PeerId> keys = new ArrayList<>();
        long now = NOW;
        for (int i = 0; i < restarts; i++) {
            PeerId restart = key("crash-loop-" + i);
            if (!keys.isEmpty()) {
                present.remove(keys.getLast()); // the previous process died
            }
            keys.add(restart);
            present.add(restart);
            now += 1_000;
            prove(restart, delegation, T0.plus(WEEK), now);
            assertThat(index.provedPeerCount()).as("restart %d", i).isLessThanOrEqualTo(cap);
        }

        // the stable member and the live restart are kept; of the departed keys, the newest cap-2 are kept
        assertThat(index.provedPeerCount()).isEqualTo(cap);
        assertThat(index.provedEvictedByCap()).isEqualTo(restarts - (cap - 1));
        assertThat(index.delegationsOf(stable, now)).as("a live member is never evicted").containsExactly(delegation);
        assertThat(admitsTake(stable, now)).isTrue();
        assertThat(admitsTake(keys.getLast(), now)).as("the live restart").isTrue();
        for (int i = 0; i < restarts; i++) {
            boolean kept = i >= restarts - (cap - 1);
            assertThat(index.delegationsOf(keys.get(i), now)).as("restart %d", i)
                    .isEqualTo(kept ? Set.of(delegation) : Set.of());
            assertThat(admitsTake(keys.get(i), now)).as("restart %d: a departed writer within the cap is admitted", i)
                    .isEqualTo(kept);
        }
    }

    /**
     * A departed writer whose grant is replaced by one that names no role (a revocation of the subject) is dropped once
     * {@link WarrantsIndex#UNGRANTED_GRACE} has passed with no live grant; a grant issued again later does not bring its
     * proof back. A live writer in the same position keeps its proof.
     */
    @Test
    void aDepartedWriterWhoseGrantNoLongerNamesTheSubjectIsDropped() {
        PeerId gone = key("departed-writer");
        PeerId live = key("live-writer");
        present.add(live);
        prove(gone, delegation, T0.plus(WEEK), NOW);
        prove(live, delegation, T0.plus(WEEK), NOW);
        assertThat(admitsTake(gone, NOW)).as("a departed writer whose grant is live is admitted").isTrue();

        long replaced = NOW + Duration.ofMinutes(5).toMillis();
        index.offer(f.grant(f.founder, delegation, List.of(), 2, Instant.ofEpochMilli(replaced), WEEK), replaced);
        index.sweepDelegations(replaced);
        long withinGrace = replaced + WarrantsIndex.UNGRANTED_GRACE.toMillis() - 1;
        index.sweepDelegations(withinGrace);
        assertThat(index.provedPeerCount()).as("within the grace both are kept").isEqualTo(2);

        long afterGrace = replaced + WarrantsIndex.UNGRANTED_GRACE.toMillis();
        index.sweepDelegations(afterGrace);
        assertThat(index.provedPeerCount()).isEqualTo(1);
        assertThat(index.provedDroppedUngranted()).isEqualTo(1);

        long regranted = afterGrace + 1_000;
        index.offer(f.grant(f.founder, delegation, List.of("worker"), 3, Instant.ofEpochMilli(regranted), WEEK),
                regranted);
        assertThat(index.delegationsOf(gone, regranted)).as("the departed writer's proof is gone").isEmpty();
        assertThat(admitsTake(gone, regranted)).isFalse();
        assertThat(index.delegationsOf(live, regranted)).as("the live writer's proof stays").containsExactly(delegation);
        assertThat(admitsTake(live, regranted)).isTrue();
    }

    /** A departed peer's proof goes at its delegation's expiry, which already ended what it proves. */
    @Test
    void anExpiredDelegationIsDropped() {
        PeerId gone = key("expired-departed");
        Instant expiry = T0.plus(Duration.ofDays(2));
        prove(gone, delegation, expiry, NOW);
        assertThat(index.provedPeerCount()).isEqualTo(1);

        long expired = expiry.toEpochMilli();
        index.sweepDelegations(expired);
        assertThat(index.provedPeerCount()).isZero();
        assertThat(index.provedDroppedExpired()).isEqualTo(1);
        assertThat(admitsTake(gone, expired)).isFalse();
    }

    /**
     * A live writer keeps its proof through every clean-up whatever its grants: a grant that arrives long after its
     * proof admits its entries as before, and an expired delegation still explains its refusal as expired.
     */
    @Test
    void aLiveWriterWithinTheCapIsStillProvedAndItsEntriesAdmittedAsBefore() {
        String later = WarrantRules.delegationSubject(hash(43));
        PeerId live = key("live-ungranted");
        present.add(live);
        prove(live, later, T0.plus(WEEK), NOW);
        long hoursLater = NOW + Duration.ofHours(5).toMillis();
        index.sweepDelegations(NOW);
        index.sweepDelegations(hoursLater);
        assertThat(index.provedPeerCount()).isEqualTo(1);
        assertThat(admitsTake(live, hoursLater)).as("no grant yet").isFalse();

        index.offer(f.grant(f.founder, later, List.of("worker"), 1, Instant.ofEpochMilli(hoursLater), WEEK), hoursLater);
        assertThat(admitsTake(live, hoursLater)).as("the late grant admits the live writer").isTrue();

        // a live writer whose delegation expired keeps the reason
        PeerId expiring = key("live-expiring");
        present.add(expiring);
        Instant expiry = Instant.ofEpochMilli(hoursLater).plus(Duration.ofHours(1));
        prove(expiring, delegation, expiry, hoursLater);
        long expired = expiry.toEpochMilli() + 1;
        index.sweepDelegations(expired);
        WarrantsIndex.Decision d = index.judge(new AgentId(expiring, "app"), "take", "jobs", JOB, false, Map.of(),
                expired);
        assertThat(d.permitted()).isFalse();
        assertThat(d.reason()).isEqualTo("expired");
        assertThat(index.provedDroppedExpired()).isZero();
        assertThat(index.provedDroppedUngranted()).isZero();
        assertThat(index.provedEvictedByCap()).isZero();
    }

    /** Revocation wins: a revoked delegation is never kept, for a live peer or a departed one, and is not taken on. */
    @Test
    void aRevokedDelegationIsNeverKept() {
        PeerId live = key("revoked-live");
        PeerId gone = key("revoked-departed");
        present.add(live);
        prove(live, delegation, T0.plus(WEEK), NOW);
        prove(gone, delegation, T0.plus(WEEK), NOW);
        assertThat(admitsTake(live, NOW)).isTrue();

        revoked.add(delegation);
        index.sweepDelegations(NOW + 1);
        assertThat(index.provedPeerCount()).isZero();
        assertThat(admitsTake(live, NOW + 1)).isFalse();
        assertThat(admitsTake(gone, NOW + 1)).isFalse();

        // proved again under the revoked delegation (a hint that raced the revocation): not kept
        prove(live, delegation, T0.plus(WEEK), NOW + 2);
        assertThat(index.delegationsOf(live, NOW + 2)).isEmpty();
        assertThat(index.provedPeerCount()).isZero();
    }
}
