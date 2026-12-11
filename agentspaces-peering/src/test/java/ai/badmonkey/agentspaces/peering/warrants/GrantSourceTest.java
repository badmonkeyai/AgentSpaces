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

package ai.badmonkey.agentspaces.peering.warrants;

import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.hlc.HlcTimestamp;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.node.JoinCredentials;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The grant sources of srad/authorization.md AZ-J-02 (configured from the property, a file or the environment, and
 * none) and the delegated subject's proof of AZ-J-09.
 */
class GrantSourceTest {

    private final PeerIdentity founder = PeerIdentity.generate();
    private final GroupId group = GroupId.of("zGrantSourceGroup");
    private final GroupId other = GroupId.of("zSomeOtherGroup");

    private RoleGrant grant(GroupId in, String subject) {
        Instant now = Instant.parse("2026-12-09T00:00:00Z");
        RoleGrant unsigned = new RoleGrant(1, in, subject, List.of("worker"), 1, 1,
                new HlcTimestamp(now.toEpochMilli(), 0, founder.peerId().value()), now, now.plus(Duration.ofDays(7)),
                founder.peerId(), founder.rawPublicKey(), null);
        return unsigned.withSig(founder.sign(unsigned.signingBytes()));
    }

    @Test
    void theConfiguredSourceReadsTheHintTextAFileOrTheEnvironment(@TempDir Path dir) throws Exception {
        RoleGrant mine = grant(group, WarrantRules.peerSubject(PeerIdentity.generate().peerId()));
        RoleGrant elsewhere = grant(other, mine.subject());
        String hint = WarrantRules.hint(List.of(mine, elsewhere));
        assertThat(GrantSource.configured(hint).grants(group)).containsExactly(mine);
        assertThat(GrantSource.configured(hint).grants(other)).containsExactly(elsewhere);

        Path file = dir.resolve("grant.txt");
        GrantSource fromFile = GrantSource.configured("file:" + file);
        assertThat(fromFile.grants(group)).as("not rendered yet: no grant").isEmpty();
        Files.writeString(file, hint + "\n");
        assertThat(fromFile.grants(group)).as("re-read on each ask").containsExactly(mine);

        GrantSource fromEnv = GrantSource.configured("env:AUTHZ_GRANT", Map.of("AUTHZ_GRANT", hint)::get);
        assertThat(fromEnv.grants(group)).containsExactly(mine);
        assertThat(GrantSource.configured("env:UNSET", name -> null).grants(group)).isEmpty();
        assertThat(GrantSource.configured("  ").grants(group)).isEmpty();
        assertThat(GrantSource.none().grants(group)).isEmpty();
        assertThat(GrantSource.of(List.of(mine, elsewhere)).grants(group)).containsExactly(mine);
    }

    @Test
    void aMalformedOrForgedGrantIsRefusedNamingWhereItCameFrom() {
        assertThatThrownBy(() -> GrantSource.configured("not-a-hint"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("agentspaces.groups[].authz.grant is not a roles hint");
        RoleGrant forged = grant(group, WarrantRules.peerSubject(founder.peerId())).withSig(new byte[64]);
        assertThatThrownBy(() -> GrantSource.configured(WarrantRules.hint(List.of(forged))))
                .hasMessageContaining("does not verify");
    }

    @Test
    void aDelegatedCredentialProvesItsDelegationUntilItsExpiryExactly() {
        GroupAdvertisement ad = new GroupAdvertisement("aspace://" + group.value(), founder.peerId(), group,
                Instant.EPOCH, Duration.ofDays(1), "g", GroupAdvertisement.MembershipPolicy.INVITE,
                ConflictStrategyType.LEASE_RACE, GroupAdvertisement.GossipParameters.defaults());
        java.security.KeyPair invite = ai.badmonkey.agentspaces.common.crypto.Ed25519.generate();
        PeerIdentity candidate = PeerIdentity.generate();
        Instant notAfter = Instant.parse("2026-12-16T00:00:00Z");
        String delegation = JoinCredentials.delegate(founder, group, ai.badmonkey.agentspaces.common.crypto.Ed25519.rawPublicKey(invite.getPublic()),
                notAfter, "a week");
        String credential = JoinCredentials.issueDelegated(delegation, invite.getPrivate(), candidate.peerId());
        JoinCredentials.ProvenDelegation proof = JoinCredentials.provenDelegation(credential, candidate.peerId(), ad);
        assertThat(proof.hash()).isEqualTo(JoinCredentials.delegationHash(delegation));
        assertThat(proof.notAfter()).isEqualTo(notAfter);
        // valid, at the boundary, and expired: judged as a grant's notAfter is, with no drift after it (AZ-J-06)
        assertThat(proof.liveAt(notAfter.minus(Duration.ofDays(3)))).as("valid").isTrue();
        assertThat(proof.liveAt(notAfter.minusMillis(1))).as("the last live instant").isTrue();
        assertThat(proof.liveAt(notAfter)).as("at notAfter it proves nothing").isFalse();
        assertThat(proof.liveAt(notAfter.plus(WarrantRules.MAX_DRIFT).minusMillis(1)))
                .as("no drift allowance after expiry, unlike first admission").isFalse();
        assertThat(proof.founder()).isTrue();
        // D25: a delegation another key signed is proved with its signer, and the judge decides whether that key counts
        PeerIdentity k2 = PeerIdentity.generate();
        String byK2 = JoinCredentials.delegate(k2, group, ai.badmonkey.agentspaces.common.crypto.Ed25519.rawPublicKey(invite.getPublic()),
                notAfter, "a deployment");
        JoinCredentials.ProvenDelegation k2Proof = JoinCredentials.provenDelegation(
                JoinCredentials.issueDelegated(byK2, invite.getPrivate(), candidate.peerId()), candidate.peerId(), ad);
        assertThat(k2Proof.founder()).isFalse();
        assertThat(k2Proof.signerKey()).isEqualTo(k2.rawPublicKey());
        assertThat(JoinCredentials.admits(JoinCredentials.issueDelegated(byK2, invite.getPrivate(), candidate.peerId()),
                candidate.peerId(), ad, notAfter.minusSeconds(60))).as("first admission still takes the founder's alone").isFalse();
        String elsewhere = JoinCredentials.delegate(k2, ai.badmonkey.agentspaces.common.id.GroupId.of("zElsewhereGroup"),
                ai.badmonkey.agentspaces.common.crypto.Ed25519.rawPublicKey(invite.getPublic()), notAfter, "x");
        assertThat(JoinCredentials.provenDelegation(JoinCredentials.issueDelegated(elsewhere, invite.getPrivate(),
                candidate.peerId()), candidate.peerId(), ad)).as("another group's delegation").isNull();
        assertThat(JoinCredentials.provenDelegation(credential, PeerIdentity.generate().peerId(), ad))
                .as("another peer presenting it").isNull();
        assertThat(JoinCredentials.provenDelegation(JoinCredentials.issue(founder, group, candidate.peerId()),
                candidate.peerId(), ad)).as("a founder-issued credential names no delegation").isNull();
    }
}
