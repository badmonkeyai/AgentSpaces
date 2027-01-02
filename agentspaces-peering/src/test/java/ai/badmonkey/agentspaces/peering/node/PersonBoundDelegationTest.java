/*
 * Copyright 2026 Bad Monkey, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package ai.badmonkey.agentspaces.peering.node;

import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.common.crypto.Digests;
import ai.badmonkey.agentspaces.common.crypto.Ed25519;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Person-bound delegations (SPEC §5.1, v0.1.45): the label form, and {@link JoinCredentials#boundPerson} over real
 * credentials: a trusted signer, {@code notAfter} live with no drift, neither hash revoked, one person across them all.
 * The shared cases are pinned in {@code agentspaces-bootstrap-social/golden/social-golden.json}.
 */
class PersonBoundDelegationTest {

    private static final HexFormat HEX = HexFormat.of();
    private static final Instant ISSUED = Instant.parse("2026-10-14T00:00:00Z");
    private static final Instant NOT_AFTER = ISSUED.plus(Duration.ofHours(12));
    private static final Instant NOW = ISSUED.plus(Duration.ofHours(1));

    private final PeerIdentity founder = PeerIdentity.generate();
    private final PeerIdentity door = PeerIdentity.generate();
    private final PeerIdentity browser = PeerIdentity.generate();
    private final KeyPair invite = Ed25519.generate();
    private final GroupAdvertisement group = GroupFounding.found(founder, "pop-app",
            GroupAdvertisement.MembershipPolicy.INVITE, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults(), ISSUED, Duration.ofDays(365)).advertisement();
    private final String alice = person("https://idp.example.org", "user-42");
    private final String bob = person("https://idp.example.org", "user-43");
    private final Set<String> trusted = new HashSet<>();
    private final Set<String> revoked = new HashSet<>();

    private static String person(String issuer, String sub) {
        return "person:" + HEX.formatHex(Digests.sha256((issuer + "|" + sub).getBytes(StandardCharsets.UTF_8)));
    }

    private String credential(PeerIdentity signer, String label) {
        String delegation = JoinCredentials.delegate(signer, group.group(), Ed25519.rawPublicKey(invite.getPublic()),
                NOT_AFTER, label);
        return JoinCredentials.issueDelegated(delegation, invite.getPrivate(), browser.peerId());
    }

    private Optional<String> bound(Instant now, String... credentials) {
        return JoinCredentials.boundPerson(List.of(credentials), browser.peerId(), group, now, trusted::contains,
                h -> revoked.contains(HEX.formatHex(h)));
    }

    @Test
    void onlyTheExactLabelFormBindsAPerson() {
        String hex = alice.substring("person:".length());
        assertThat(JoinCredentials.personOf(alice)).contains(alice);
        assertThat(JoinCredentials.personOf("person:" + hex.toUpperCase(Locale.ROOT))).isEmpty();
        assertThat(JoinCredentials.personOf("person:" + hex.substring(1))).isEmpty();
        assertThat(JoinCredentials.personOf(alice + "a")).isEmpty();
        assertThat(JoinCredentials.personOf(alice + ":web")).isEmpty();
        assertThat(JoinCredentials.personOf(" " + alice)).isEmpty();
        assertThat(JoinCredentials.personOf("visitor")).isEmpty();
        assertThat(JoinCredentials.personOf("delegation:" + hex)).isEmpty();
        assertThat(JoinCredentials.personOf(null)).isEmpty();
    }

    @Test
    void aFounderSignedPersonLabelBindsItsCredential() {
        String c = credential(founder, alice);
        assertThat(bound(NOW, c)).contains(alice);
        JoinCredentials.ProvenDelegation proof = JoinCredentials.provenDelegation(c, browser.peerId(), group);
        assertThat(proof.person()).isEqualTo(alice);
        assertThat(proof.founder()).isTrue();
    }

    @Test
    void theCredentialBindsOnlyThePeerItWasSignedFor() {
        String c = credential(founder, alice);
        assertThat(JoinCredentials.boundPerson(List.of(c), PeerIdentity.generate().peerId(), group, NOW, k -> true,
                h -> false)).isEmpty();
    }

    @Test
    void aDelegationWithNoPersonLabelBindsNoOne() {
        assertThat(bound(NOW, credential(founder, "visitor"))).isEmpty();
        assertThat(bound(NOW, credential(founder, ""))).isEmpty();
        assertThat(bound(NOW, JoinCredentials.issue(founder, group.group(), browser.peerId()))).isEmpty();
        assertThat(JoinCredentials.provenDelegation(credential(founder, "visitor"), browser.peerId(), group).person())
                .isNull();
    }

    @Test
    void aWrongFormatLabelBindsNoOne() {
        String hex = alice.substring("person:".length());
        assertThat(bound(NOW, credential(founder, "person:" + hex.toUpperCase(Locale.ROOT)))).isEmpty();
        assertThat(bound(NOW, credential(founder, "person:" + hex.substring(1)))).isEmpty();
        assertThat(bound(NOW, credential(founder, alice + ":web"))).isEmpty();
    }

    @Test
    void anExpiredDelegationBindsNoOneWithNoDriftAllowance() {
        String c = credential(founder, alice);
        assertThat(bound(NOT_AFTER.minusMillis(1), c)).contains(alice);
        assertThat(bound(NOT_AFTER, c)).isEmpty();
        assertThat(bound(NOT_AFTER.plus(Duration.ofMinutes(5)), c)).isEmpty();
    }

    @Test
    void aRevokedDelegationBindsNoOne() {
        String c = credential(founder, alice);
        revoked.add(HEX.formatHex(JoinCredentials.delegationHash(c)));
        assertThat(bound(NOW, c)).isEmpty();
    }

    @Test
    void aRevokedCredentialBindsNoOne() {
        String c = credential(founder, alice);
        revoked.add(HEX.formatHex(JoinCredentials.hash(c)));
        assertThat(bound(NOW, c)).isEmpty();
    }

    @Test
    void twoCredentialsNamingDifferentPeopleBindNoOne() {
        assertThat(bound(NOW, credential(founder, alice), credential(founder, bob))).isEmpty();
    }

    @Test
    void twoCredentialsNamingOnePersonBindIt() {
        trusted.add(HEX.formatHex(door.rawPublicKey()));
        assertThat(bound(NOW, credential(founder, alice), credential(door, alice))).contains(alice);
        assertThat(bound(NOW, credential(founder, "visitor"), credential(founder, alice))).contains(alice);
    }

    @Test
    void anUntrustedSignerBindsNoOneAndADelegationKeysSignerBinds() {
        String c = credential(door, alice);
        assertThat(bound(NOW, c)).isEmpty();
        trusted.add(HEX.formatHex(door.rawPublicKey()));
        assertThat(bound(NOW, c)).contains(alice);
    }

    @Test
    void anUntrustedOrExpiredPersonDoesNotCountAgainstTheBoundOne() {
        // only credentials that pass every other check take part in the one-person rule
        assertThat(bound(NOW, credential(founder, alice), credential(door, bob))).contains(alice);
    }
}
