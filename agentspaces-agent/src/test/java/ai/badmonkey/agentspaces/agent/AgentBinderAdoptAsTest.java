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
package ai.badmonkey.agentspaces.agent;

import ai.badmonkey.agentspaces.api.ad.AgentCard;
import ai.badmonkey.agentspaces.api.ad.ChatThread;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.spi.AgentIdentity;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.discovery.AdCache;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.AgentCertificates;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.TestClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * srad/card-deployer.md CDP-I-01: a card a runtime builds itself (a prompted agent's, a gateway's) is adopted under the
 * agent's own identity, the binder's {@link AgentBinder#agentIdentity(String)}: with subordinate agent keys the card
 * carries a key of its own and the peer's certificate for it, renewed at every refresh; with peer keys, the default,
 * nothing differs from {@link AgentBinder#adopt(AgentCard)}. And the refresh keeps a card's threads.
 */
class AgentBinderAdoptAsTest {

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zAdoptAs");
    private PeerIdentity identity;
    private PeerNode node;
    private DiscoveryService discovery;
    private AgentBinder subordinate;
    private AgentBinder peerKeys;

    @BeforeEach
    void setUp() throws IOException {
        identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).clock(clock).randomSeed(1).build();
        node.listen(network.register("a"), "a");
        GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zAdoptAs", PeerIdentity.generate().peerId(), groupId, Instant.EPOCH,
                Duration.ofDays(1), "adopt-as", GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
                GroupAdvertisement.GossipParameters.defaults());
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        discovery = new DiscoveryService(runtime, new AdCache(codec, clock), codec, identity.peerId());
        // as the starter builds them: agent-keys=subordinate, renewing certificates of an hour; and the default
        subordinate = new AgentBinder(identity, groupId, discovery, clock, "adopt-as",
                name -> identity.renewingSubordinate(name, Duration.ofHours(1), clock));
        peerKeys = new AgentBinder(identity, groupId, discovery, clock);
    }

    @AfterEach
    void tearDown() {
        subordinate.close();
        peerKeys.close();
        node.close();
    }

    /** A card as a runtime builds it: no key, its own name, conversations. */
    private AgentCard card(String name) {
        return new AgentCard("aspace://" + groupId.value() + "/agent/" + identity.peerId().value() + "/" + name, identity.peerId(), groupId,
                clock.instant(), Duration.ofMinutes(15), identity.agent(name), "prompted " + name, List.of("answer"), List.of("Ask"),
                List.of("Answer"), Map.of(), Map.of("Ask", "intake"))
                .withThreads(List.of(new ChatThread("conversations", "thread", "exact")));
    }

    private AgentCard published(String name) {
        return discovery.find(AgentCard.class, c -> c.agent().localName().equals(name)).stream().findFirst().orElseThrow();
    }

    @Test
    void withSubordinateKeysAnAdoptedCardCarriesItsOwnCertifiedKey() {
        AgentIdentity helper = subordinate.agentIdentity("helper");
        assertThat(helper.isSubordinate()).isTrue();
        assertThat(helper.id()).isEqualTo(identity.agent("helper"));
        assertThat(subordinate.agentIdentity("helper")).as("one identity per name").isSameAs(helper);

        subordinate.adopt(card("helper"), helper);

        AgentCard card = published("helper");
        assertThat(card.agentPublicKey()).as("the agent's own key, not the peer's").isEqualTo(helper.publicKey())
                .isNotEqualTo(identity.rawPublicKey());
        assertThat(card.agentCertificate()).isNotNull();
        assertThat(new AgentCertificates().verifyCovering(card.agentCertificate(), identity.rawPublicKey(), helper.id(), card.issued()))
                .as("the peer certified the key for this agent at the card's issue time").isTrue();
        assertThat(card.threads()).as("the card's own fields kept").containsExactly(new ChatThread("conversations", "thread", "exact"));
    }

    @Test
    void twoCardsOfOnePeerSignWithTwoKeys() {
        subordinate.adopt(card("helper-1"), subordinate.agentIdentity("helper-1"));
        subordinate.adopt(card("helper-2"), subordinate.agentIdentity("helper-2"));
        assertThat(published("helper-1").agentPublicKey()).isNotEqualTo(published("helper-2").agentPublicKey());
        assertThat(published("helper-1").agent()).isNotEqualTo(published("helper-2").agent());
    }

    @Test
    void aRefreshRenewsTheCertificateAndKeepsTheKeyAndTheThreads() {
        AgentIdentity helper = subordinate.agentIdentity("helper");
        subordinate.adopt(card("helper"), helper);
        Instant first = published("helper").agentCertificate().issued();

        clock.advance(Duration.ofMinutes(40));   // past half the certificate's hour: due for renewal
        subordinate.refreshCards();

        AgentCard card = published("helper");
        assertThat(card.agentCertificate().issued()).as("renewed").isAfter(first);
        assertThat(card.agentPublicKey()).as("the same key").isEqualTo(helper.publicKey());
        assertThat(new AgentCertificates().verifyCovering(card.agentCertificate(), identity.rawPublicKey(), helper.id(), card.issued())).isTrue();
        assertThat(card.threads()).as("the threads survive a refresh").containsExactly(new ChatThread("conversations", "thread", "exact"));
    }

    @Test
    void withPeerKeysAdoptingUnderTheIdentityIsAdoptingAsBefore() {
        AgentIdentity helper = peerKeys.agentIdentity("helper");
        assertThat(helper.isSubordinate()).as("the default, peer keys").isFalse();
        AgentCard built = card("helper");

        peerKeys.adopt(built, helper);

        AgentCard card = published("helper");
        assertThat(card.agentPublicKey()).isNull();
        assertThat(card.agentCertificate()).isNull();
        assertThat(card).as("the card as built, as adopt(card) publishes it").isEqualTo(built);
    }

    @Test
    void aRefreshOfAPlainAdoptedCardKeepsItsThreads() {
        peerKeys.adopt(card("helper"));
        clock.advance(Duration.ofMinutes(1));
        peerKeys.refreshCards();
        assertThat(published("helper").threads()).as("a refresh once dropped them (found 2026-12-03)")
                .containsExactly(new ChatThread("conversations", "thread", "exact"));
    }

    @Test
    void anIdentityThatIsNotTheCardsAgentIsRefused() {
        assertThatThrownBy(() -> subordinate.adopt(card("helper"), subordinate.agentIdentity("other")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("cannot adopt the card of");
        assertThat(discovery.find(AgentCard.class, c -> true)).as("nothing published").isEmpty();
    }

    @Test
    void aReplacedCardKeepsItsKeyAndAForgottenAgentGetsAFreshOne() {
        AgentIdentity first = subordinate.agentIdentity("helper");
        subordinate.adopt(card("helper"), first);
        AgentId agent = first.id();

        // a configuration change replaces the card: unbind, adopt again, under the same identity and key
        subordinate.unbind(agent);
        AgentIdentity again = subordinate.agentIdentity("helper");
        assertThat(again).as("the same identity across a replaced card").isSameAs(first);
        subordinate.adopt(card("helper"), again);
        assertThat(published("helper").agentPublicKey()).isEqualTo(first.publicKey());

        // undeployed or retired: forgotten, so a later agent of the name never signs with the old key
        subordinate.unbind(agent);
        assertThat(subordinate.forgetIdentity(agent)).as("the forgotten identity, for its key's revocation").containsSame(first);
        AgentIdentity next = subordinate.agentIdentity("helper");
        assertThat(next).isNotSameAs(first);
        assertThat(next.publicKey()).isNotEqualTo(first.publicKey());
        assertThat(subordinate.forgetIdentity(identity.agent("nobody"))).as("nothing to forget").isEmpty();
    }
}
