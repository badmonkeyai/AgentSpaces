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

import ai.badmonkey.agentspaces.api.ad.CredentialRevocation;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.crypto.Ed25519;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.JoinCredentials;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.warrants.GrantSource;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.TestClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.security.KeyPair;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * D64 (srad/authorization.md §10.28), on a {@link SimNetwork}: a revocation drops the delegations it ends at once, with
 * no hint, grant change or tick, and the group's warrants take their revocation listener off when they close or the
 * group is left.
 */
class RevocationDropsProofTest {

    private static final String JOB = "com.example.Job#v1";

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final PeerIdentity founderId = WarrantsFixtures.id("revocation-founder");
    private final GroupId groupId = GroupId.of("zRevocationDropsProof");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zRevocationDropsProof",
            founderId.peerId(), groupId, Instant.EPOCH, Duration.ofDays(30), "warranted",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());

    private record Node(PeerIdentity id, PeerNode node, GroupRuntime runtime) {
    }

    @AfterEach
    void tearDown() {
        nodes.forEach(PeerNode::close);
    }

    /** A member that advertises {@code wire.authz=1} and presents a join credential, or none. */
    private Node join(String name, long seed, PeerIdentity id, String credential, String... seeds) throws IOException {
        PeerNode node = PeerNode.builder(id).clock(clock).randomSeed(seed).build();
        node.listen(network.register(name), name);
        nodes.add(node);
        GroupWarrants.prepare(node, groupId, List.of(GrantSource.none()));
        if (credential != null) {
            node.groupHint(groupId, JoinCredentials.HINT_KEY, credential);
        }
        List<PeerAdvertisement.Endpoint> endpoints = new ArrayList<>();
        for (String s : seeds) {
            endpoints.add(new PeerAdvertisement.Endpoint("mem", s, 0));
        }
        GroupRuntime runtime = node.joinGroup(groupAd,
                new GroupMembership.Config(Duration.ofMinutes(5), Duration.ofMinutes(1), 2), endpoints);
        return new Node(id, node, runtime);
    }

    /** The founder's warrants, with its {@code warrants} space attached and its book written. */
    private GroupWarrants founderWarrants(Node f) {
        GroupWarrants warrants = GroupWarrants.create(f.node(), f.runtime(), f.id(), clock, List.of());
        ReplicatedSpace space = ReplicatedSpace.builder(f.runtime(), WarrantRules.SPACE, f.id(), "app").clock(clock)
                .settleWindow(Duration.ZERO).schemaRegistry(GroupWarrants.schemaRegistry())
                .admission(warrants.admission(WarrantRules.SPACE)).build();
        warrants.attach(space);
        warrants.writeBook("guarded", List.of(), WarrantsFixtures.roles(), WarrantsFixtures.spaces());
        return warrants;
    }

    private void tick() {
        nodes.forEach(PeerNode::tick);
        clock.advance(Duration.ofSeconds(1));
    }

    private int tickUntil(int max, BooleanSupplier done) {
        for (int i = 0; i < max; i++) {
            if (done.getAsBoolean()) {
                return i;
            }
            tick();
        }
        return done.getAsBoolean() ? max : -1;
    }

    private long now() {
        return clock.instant().toEpochMilli();
    }

    /** Whether the founder's warrants let the peer's agent take another's job, which only the delegation's role allows. */
    private static boolean takes(GroupWarrants warrants, PeerId peer) {
        return warrants.permits(new AgentId(peer, "app"), "take", "jobs", JOB, false);
    }

    /**
     * Two delegates prove one delegation and leave; the founder keeps their proofs (the grant is live, within the cap).
     * Revoking one delegate's own credential drops its proof at once and refuses its entries; revoking the delegation
     * then drops the other's. Neither revocation is followed by a hint, a grant change or a tick before the check.
     */
    @Test
    void aRevocationDropsADepartedWritersProofAtOnceWithNoHintGrantOrTick() throws Exception {
        Node f = join("f", 1, founderId, null);
        GroupWarrants warrants = founderWarrants(f);
        KeyPair invite = Ed25519.generate();
        String delegation = JoinCredentials.delegate(founderId, groupId, Ed25519.rawPublicKey(invite.getPublic()),
                clock.instant().plus(Duration.ofDays(2)), "revocation test");
        String subject = WarrantRules.delegationSubject(JoinCredentials.delegationHash(delegation));
        warrants.grant(subject, List.of("worker"), WarrantRules.DEFAULT_GRANT_LIFETIME);
        PeerIdentity xId = WarrantsFixtures.id("revocation-delegate-x");
        PeerIdentity yId = WarrantsFixtures.id("revocation-delegate-y");
        String xCredential = JoinCredentials.issueDelegated(delegation, invite.getPrivate(), xId.peerId());
        String yCredential = JoinCredentials.issueDelegated(delegation, invite.getPrivate(), yId.peerId());
        Node x = join("x", 2, xId, xCredential, "f");
        Node y = join("y", 3, yId, yCredential, "f");
        assertThat(tickUntil(60, () -> takes(warrants, xId.peerId()) && takes(warrants, yId.peerId())))
                .as("the founder proves both delegates' delegation").isNotNegative();

        x.node().close();
        y.node().close();
        assertThat(tickUntil(900, () -> f.runtime().membership().member(xId.peerId()).isEmpty()
                && f.runtime().membership().member(yId.peerId()).isEmpty()))
                .as("both delegates leave the founder's view").isNotNegative();
        assertThat(warrants.index().provedPeerCount()).as("their proofs are held: the grant is live").isEqualTo(2);
        assertThat(takes(warrants, xId.peerId())).isTrue();
        assertThat(takes(warrants, yId.peerId())).isTrue();

        // y's own credential is revoked: no hint, grant or tick follows
        assertThat(f.runtime().revokeJoinCredential(yCredential, CredentialRevocation.RETIRED)).isPresent();
        assertThat(warrants.index().delegationsOf(yId.peerId(), now())).as("y's proof is gone at once").isEmpty();
        assertThat(takes(warrants, yId.peerId())).as("y's entries are refused").isFalse();
        assertThat(takes(warrants, xId.peerId())).as("x's credential is not revoked").isTrue();
        assertThat(warrants.index().provedPeerCount()).isEqualTo(1);

        // the delegation itself is revoked
        assertThat(f.runtime().revokeDelegation(delegation, CredentialRevocation.RETIRED)).isPresent();
        assertThat(warrants.index().delegationsOf(xId.peerId(), now())).as("x's proof is gone at once").isEmpty();
        assertThat(takes(warrants, xId.peerId())).as("x's entries are refused").isFalse();
        assertThat(warrants.index().provedPeerCount()).isZero();
    }

    /**
     * The group's warrants register one revocation listener and take it off when they close, and when the group is
     * left, so neither the registry nor the node keeps them.
     */
    @Test
    void theRevocationListenerIsRemovedWhenTheWarrantsCloseOrTheGroupIsLeft() throws Exception {
        Node f = join("f", 1, founderId, null);
        int before = f.runtime().credentialRevocations().listenerCount();
        int hintsBefore = f.node().credentialHintListeners();

        GroupWarrants closed = GroupWarrants.create(f.node(), f.runtime(), f.id(), clock, List.of());
        assertThat(f.runtime().credentialRevocations().listenerCount()).as("registered").isEqualTo(before + 1);
        closed.close();
        assertThat(f.runtime().credentialRevocations().listenerCount()).as("removed at close").isEqualTo(before);
        assertThat(f.node().credentialHintListeners()).isEqualTo(hintsBefore);
        closed.close(); // closing twice is safe
        assertThat(f.runtime().credentialRevocations().listenerCount()).isEqualTo(before);

        GroupWarrants left = GroupWarrants.create(f.node(), f.runtime(), f.id(), clock, List.of());
        assertThat(f.runtime().credentialRevocations().listenerCount()).isEqualTo(before + 1);
        f.runtime().close(); // the group is left
        assertThat(f.runtime().credentialRevocations().listenerCount()).as("removed when the group is left")
                .isEqualTo(before);
        assertThat(f.node().credentialHintListeners()).isEqualTo(hintsBefore);
        left.close(); // and closing after leaving is safe
    }
}
