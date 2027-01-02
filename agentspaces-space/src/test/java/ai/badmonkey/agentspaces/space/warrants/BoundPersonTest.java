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
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.NOW;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.T0;
import static ai.badmonkey.agentspaces.space.warrants.WarrantsFixtures.WEEK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link WarrantsIndex#boundPerson} (SPEC §5.1, v0.1.45): a peer's person-bound delegations bind it to their person
 * while each proves now (live, founder or {@code delegationKeys} signer), the group revoked neither the delegation nor
 * the credential, and all name one person. The binding grants nothing: the peer's subjects are its
 * {@code delegation:} subjects alone, and a {@code person:} grant gives the peer no role.
 */
class BoundPersonTest {

    private final WarrantsFixtures f = new WarrantsFixtures();
    private final Set<String> revoked = new HashSet<>();
    private final WarrantsIndex index = new WarrantsIndex(f.group, f.founder.peerId(), peer -> false, peer -> true,
            proof -> revoked.contains(proof.subject()) || revoked.contains(proof.credentialHex()));
    private final PeerId browser = WarrantsFixtures.id("browser").peerId();
    private final PeerIdentity door = WarrantsFixtures.id("door-key");
    private final String doorKey = HexFormat.of().formatHex(door.rawPublicKey());
    private final String alice = WarrantRules.personSubject("https://idp.example.org", "user-42");
    private final String bob = WarrantRules.personSubject("https://idp.example.org", "user-43");
    private final Instant notAfter = T0.plus(WEEK);

    BoundPersonTest() {
        index.offer(f.firstBook(), NOW);
    }

    private static String delegation(int n) {
        byte[] hash = new byte[32];
        hash[0] = (byte) n;
        return WarrantRules.delegationSubject(hash);
    }

    private static String credential(int n) {
        byte[] hash = new byte[32];
        hash[1] = (byte) n;
        return HexFormat.of().formatHex(hash);
    }

    private WarrantsIndex.ProvedDelegation proof(int n, String signerKey, String person) {
        return new WarrantsIndex.ProvedDelegation(delegation(n), notAfter, signerKey, credential(n), person);
    }

    @Test
    void aFounderSignedPersonDelegationBindsThePeer() {
        index.proveDelegations(browser, List.of(proof(1, null, alice)), NOW);
        assertThat(index.boundPerson(browser, NOW)).contains(alice);
    }

    @Test
    void theBindingIsNotASubjectAndGrantsNothing() {
        index.offer(f.grant(f.founder, delegation(1), List.of("worker"), 1, T0, WEEK), NOW);
        index.offer(f.grant(f.founder, alice, List.of("reporter"), 1, T0, WEEK), NOW);
        PeerId unbound = WarrantsFixtures.id("unbound").peerId();
        index.proveDelegations(browser, List.of(proof(1, null, alice)), NOW);
        index.proveDelegations(unbound, List.of(proof(1, null, null)), NOW);
        assertThat(index.delegationsOf(browser, NOW)).containsExactly(delegation(1));
        assertThat(index.roles(new AgentId(browser, "app"), NOW))
                .as("the same roles as an unbound peer under the same delegation: the person's grant adds nothing")
                .isEqualTo(index.roles(new AgentId(unbound, "app"), NOW))
                .contains("worker").doesNotContain("reporter");
    }

    @Test
    void aDelegationWithNoPersonOrAWrongFormatBindsNoOne() {
        index.proveDelegations(browser, List.of(proof(1, null, null)), NOW);
        assertThat(index.boundPerson(browser, NOW)).isEmpty();
        index.proveDelegations(browser, List.of(proof(1, null, "visitor")), NOW);
        assertThat(index.boundPerson(browser, NOW)).isEmpty();
        index.proveDelegations(browser, List.of(proof(1, null, alice.toUpperCase(java.util.Locale.ROOT))), NOW);
        assertThat(index.boundPerson(browser, NOW)).isEmpty();
        assertThat(index.boundPerson(WarrantsFixtures.id("stranger").peerId(), NOW)).isEmpty();
    }

    @Test
    void anExpiredDelegationBindsNoOne() {
        index.proveDelegations(browser, List.of(proof(1, null, alice)), NOW);
        assertThat(index.boundPerson(browser, notAfter.toEpochMilli() - 1)).contains(alice);
        assertThat(index.boundPerson(browser, notAfter.toEpochMilli())).isEmpty();
    }

    @Test
    void aRevokedDelegationBindsNoOne() {
        index.proveDelegations(browser, List.of(proof(1, null, alice)), NOW);
        revoked.add(delegation(1));
        assertThat(index.boundPerson(browser, NOW)).isEmpty();
    }

    @Test
    void aRevokedCredentialBindsNoOne() {
        index.proveDelegations(browser, List.of(proof(1, null, alice)), NOW);
        revoked.add(credential(1));
        assertThat(index.boundPerson(browser, NOW)).isEmpty();
    }

    @Test
    void twoCredentialsNamingDifferentPeopleBindNoOne() {
        index.proveDelegations(browser, List.of(proof(1, null, alice), proof(2, null, bob)), NOW);
        assertThat(index.boundPerson(browser, NOW)).isEmpty();
        index.proveDelegations(browser, List.of(proof(1, null, alice), proof(2, null, alice), proof(3, null, null)), NOW);
        assertThat(index.boundPerson(browser, NOW)).contains(alice);
    }

    @Test
    void anUntrustedSignerBindsNoOneUntilTheBookTrustsItsKey() {
        index.proveDelegations(browser, List.of(proof(1, doorKey, alice)), NOW);
        assertThat(index.boundPerson(browser, NOW)).isEmpty();
        index.offer(f.book(f.founder, 2, T0.plusSeconds(1), "guarded", List.of(WarrantsFixtures.subject(f.officer)),
                WarrantsFixtures.roles(), WarrantsFixtures.spaces(), List.of(doorKey)), NOW);
        assertThat(index.boundPerson(browser, NOW)).contains(alice);
        index.offer(f.book(f.founder, 3, T0.plusSeconds(2), "guarded", List.of(WarrantsFixtures.subject(f.officer)),
                WarrantsFixtures.roles(), WarrantsFixtures.spaces(), null), NOW);
        assertThat(index.boundPerson(browser, NOW)).as("a book that drops the key ends the binding").isEmpty();
    }
}
