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
package ai.badmonkey.agentspaces.connect;

import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.discovery.AdCache;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.blocks.BlockExchange;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.TestClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Task a9a00783 (PWS gotcha 0b6ce79a): a clean close withdraws the connector's AssetCards from every peer's ad cache
 * within the withdrawal lease, instead of leaving them until their own TTL (PT15M) runs out, and a restart
 * advertises them again.
 */
class ConnectorCloseWithdrawsTest {

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final List<ConnectorRuntime> runtimes = new ArrayList<>();
    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zWithdraw");
    private final GroupAdvertisement groupAd = new GroupAdvertisement(
            "aspace://zWithdraw", PeerIdentity.generate().peerId(), groupId,
            Instant.EPOCH, Duration.ofDays(1), "withdraw",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());

    private record Wired(PeerIdentity identity, DiscoveryService discovery, ReplicatedSpace data) {
    }

    @AfterEach
    void tearDown() {
        runtimes.forEach(ConnectorRuntime::close);
        nodes.forEach(PeerNode::close);
    }

    private Wired newPeer(String address, long seed, String... seedAddresses) throws IOException {
        PeerIdentity identity = PeerIdentity.generate();
        PeerNode node = PeerNode.builder(identity).clock(clock).randomSeed(seed).build();
        node.listen(network.register(address), address);
        List<PeerAdvertisement.Endpoint> seeds = new ArrayList<>();
        for (String s : seedAddresses) {
            seeds.add(new PeerAdvertisement.Endpoint("mem", s, 0));
        }
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), seeds);
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, clock), codec, identity.peerId());
        ReplicatedSpace data = DataSpaces.builder(runtime, DataSpaces.DEFAULT_NAME, identity, address,
                        new BlockExchange(runtime, codec))
                .clock(clock).settleWindow(Duration.ZERO).build();
        nodes.add(node);
        return new Wired(identity, discovery, data);
    }

    private void tickAll(int rounds) {
        for (int i = 0; i < rounds; i++) {
            nodes.forEach(PeerNode::tick);
        }
    }

    private ConnectorRuntime start(Wired peer) {
        return start(peer, null);
    }

    private ConnectorRuntime start(Wired peer, java.util.function.Predicate<ai.badmonkey.agentspaces.common.id.PeerId> replicas) {
        ConnectorRuntime runtime = new ConnectorRuntime(peer.data(), peer.discovery(), peer.identity(),
                "pg-connector", new TableAssetProvider("orders", "postgres://ops/public.orders",
                        "Customer order history", "com.example.OrderRow#v1", Duration.ofMinutes(5),
                        List.of(Map.of("id", "1", "region", "eu"))),
                groupId, clock, Duration.ofMinutes(1));
        if (replicas != null) {
            runtime.replicas(replicas);
        }
        runtimes.add(runtime);
        runtime.start();
        return runtime;
    }

    /** Two tables, so one can be refused while the other shows the replica watch ran. */
    private static AssetProvider ordersAndCustomers() {
        TableAssetProvider orders = new TableAssetProvider("orders", "postgres://ops/public.orders",
                "Customer order history", "com.example.OrderRow#v1", Duration.ofMinutes(5),
                List.of(Map.of("id", "1", "region", "eu")));
        TableAssetProvider customers = new TableAssetProvider("customers", "postgres://ops/public.customers",
                "Customers", "com.example.CustomerRow#v1", Duration.ofMinutes(5),
                List.of(Map.of("id", "7", "name", "Ada")));
        return new AssetProvider() {
            @Override
            public List<AssetCard> describeAssets(GroupId group, ai.badmonkey.agentspaces.common.id.PeerId issuer,
                    Instant now) {
                List<AssetCard> all = new ArrayList<>(orders.describeAssets(group, issuer, now));
                all.addAll(customers.describeAssets(group, issuer, now));
                return all;
            }

            @Override
            public QueryResult query(String asset, Map<String, String> parameters) {
                return ("orders".equals(asset) ? orders : customers).query(asset, parameters);
            }
        };
    }

    private ConnectorRuntime start(Wired peer, AssetProvider provider, Authorizer gate,
            java.util.function.Predicate<ai.badmonkey.agentspaces.common.id.PeerId> replicas) {
        ConnectorRuntime runtime = new ConnectorRuntime(peer.data(), peer.discovery(), peer.identity(),
                "pg-connector", provider, groupId, clock, Duration.ofMinutes(1));
        runtime.authorizer(gate);
        runtime.replicas(replicas);
        runtimes.add(runtime);
        runtime.start();
        return runtime;
    }

    private static AssetCard card(List<AssetCard> cards, String asset) {
        return cards.stream().filter(c -> c.asset().equals(asset)).findFirst().orElse(null);
    }

    /** Ticks until the condition holds: the replica watch runs on its own thread. */
    private void tickUntil(java.util.function.BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("condition within 20 s").isLessThan(deadline);
            tickAll(1);
            Thread.yield();
        }
    }

    private List<AssetCard> cards(Wired peer) {
        return peer.discovery().find(AssetCard.class, card -> true);
    }

    @Test
    @Timeout(60)
    void closeWithdrawsTheCardsFromEveryCacheAndARestartRepublishesThem() throws Exception {
        Wired connectorPeer = newPeer("conn", 1);
        Wired agent = newPeer("agent", 2, "conn");
        tickAll(4);

        ConnectorRuntime first = start(connectorPeer);
        tickAll(4);
        AssetCard published = cards(agent).get(0);
        assertThat(cards(agent)).singleElement().extracting(AssetCard::ttl).isEqualTo(Duration.ofMinutes(15));

        clock.advance(Duration.ofSeconds(5));
        first.close();
        tickAll(4);

        // The withdrawal round: a newer version of the same card, with the same fields, on the short lease.
        AssetCard withdrawal = cards(agent).get(0);
        assertThat(first.cardsWithdrawn()).isEqualTo(1);
        assertThat(withdrawal.id()).isEqualTo(published.id());
        assertThat(withdrawal.issued()).isAfter(published.issued());
        assertThat(withdrawal.ttl()).isEqualTo(ConnectorRuntime.WITHDRAWAL_TTL);
        assertThat(withdrawal.asset()).isEqualTo(published.asset());
        assertThat(withdrawal.access()).isEqualTo(published.access());

        // A refresh after close (a host's scheduler still firing) publishes nothing.
        first.refreshCards();
        tickAll(4);
        assertThat(cards(agent)).singleElement().extracting(AssetCard::ttl).isEqualTo(ConnectorRuntime.WITHDRAWAL_TTL);

        // Past the withdrawal lease, far inside the original card's 15 minutes: no cache holds the card.
        clock.advance(ConnectorRuntime.WITHDRAWAL_TTL.plusSeconds(1));
        assertThat(cards(agent)).as("the agent's cache after the withdrawal round").isEmpty();
        assertThat(cards(connectorPeer)).as("the connector's own cache").isEmpty();

        // A restart (a fresh runtime over the same source) advertises the asset again on its full lease.
        start(connectorPeer);
        tickAll(4);
        assertThat(cards(agent)).singleElement().satisfies(card -> {
            assertThat(card.asset()).isEqualTo("orders");
            assertThat(card.ttl()).isEqualTo(Duration.ofMinutes(15));
        });
    }

    @Test
    @Timeout(60)
    void aRestartInsideTheWithdrawalLeaseSupersedesTheWithdrawal() throws Exception {
        Wired connectorPeer = newPeer("conn", 1);
        Wired agent = newPeer("agent", 2, "conn");
        tickAll(4);

        start(connectorPeer).close();
        tickAll(4);
        assertThat(cards(agent)).singleElement().extracting(AssetCard::ttl).isEqualTo(ConnectorRuntime.WITHDRAWAL_TTL);

        clock.advance(Duration.ofSeconds(1));
        start(connectorPeer);
        tickAll(4);
        clock.advance(ConnectorRuntime.WITHDRAWAL_TTL.plusSeconds(1));
        assertThat(cards(agent)).singleElement().extracting(AssetCard::ttl).isEqualTo(Duration.ofMinutes(15));
    }

    @Test
    @Timeout(60)
    void aLapsedCardIsNotShownAgainByTheWithdrawal() throws Exception {
        Wired connectorPeer = newPeer("conn", 1);
        Wired agent = newPeer("agent", 2, "conn");
        tickAll(4);

        ConnectorRuntime runtime = start(connectorPeer);
        tickAll(4);
        clock.advance(Duration.ofMinutes(16)); // never refreshed: the card lapsed everywhere
        assertThat(cards(agent)).isEmpty();

        runtime.close();
        tickAll(4);
        assertThat(runtime.cardsWithdrawn()).isZero();
        assertThat(cards(agent)).isEmpty();
    }

    /** CC-L-08: replicas share the card id, so one replica's withdrawal must not leave the survivor unadvertised. */
    @Test
    @Timeout(60)
    void aSurvivingReplicaRepublishesWhenAnotherReplicaWithdrawsTheSharedCard() throws Exception {
        Wired replicaA = newPeer("connA", 1);
        Wired replicaB = newPeer("connB", 3, "connA");
        Wired agent = newPeer("agent", 2, "connA");
        tickAll(6);
        java.util.Set<ai.badmonkey.agentspaces.common.id.PeerId> both = java.util.Set.of(
                replicaA.identity().peerId(), replicaB.identity().peerId());

        ConnectorRuntime a = start(replicaA, both::contains);
        tickAll(4);
        clock.advance(Duration.ofSeconds(1));
        ConnectorRuntime b = start(replicaB, both::contains);
        tickAll(6);
        assertThat(cards(agent)).singleElement().extracting(AssetCard::issuer).isEqualTo(replicaB.identity().peerId());
        assertThat(a.replicaRestores()).as("a replica's ordinary card sets nothing off").isZero();

        clock.advance(Duration.ofSeconds(1));
        b.close();
        tickUntil(() -> a.replicaRestores() == 1);
        tickAll(6);
        clock.advance(ConnectorRuntime.WITHDRAWAL_TTL.plusSeconds(1));
        assertThat(cards(agent)).singleElement().satisfies(card -> {
            assertThat(card.issuer()).isEqualTo(replicaA.identity().peerId());
            assertThat(card.ttl()).isEqualTo(Duration.ofMinutes(15));
        });
        assertThat(a.replicaRestores()).isEqualTo(1);
    }

    /**
     * Review 255e0b99 (P2): a survivor restores only the cards its last refresh published. B's CONNECTOR_SERVE for
     * orders is revoked; when replica A withdraws the shared cards, B restores customers and leaves orders withdrawn.
     */
    @Test
    @Timeout(60)
    void aSurvivingReplicaDoesNotRestoreAnAssetItWasRefused() throws Exception {
        Wired replicaA = newPeer("connA", 1);
        Wired replicaB = newPeer("connB", 3, "connA");
        Wired agent = newPeer("agent", 2, "connA");
        tickAll(6);
        java.util.Set<ai.badmonkey.agentspaces.common.id.PeerId> both = java.util.Set.of(
                replicaA.identity().peerId(), replicaB.identity().peerId());
        java.util.Set<String> refusedToB = java.util.concurrent.ConcurrentHashMap.newKeySet();
        Authorizer gate = (peer, operation, scope) -> !(peer.equals(replicaB.identity().peerId())
                && operation == Authorizer.Operation.CONNECTOR_SERVE && refusedToB.contains(scope));

        ConnectorRuntime a = start(replicaA, ordersAndCustomers(), gate, both::contains);
        tickAll(4);
        clock.advance(Duration.ofSeconds(1));
        ConnectorRuntime b = start(replicaB, ordersAndCustomers(), gate, both::contains);
        tickAll(6);
        assertThat(cards(agent)).hasSize(2).allSatisfy(card ->
                assertThat(card.issuer()).isEqualTo(replicaB.identity().peerId()));

        refusedToB.add("orders");
        clock.advance(Duration.ofSeconds(1));
        b.refreshCards(); // not advertising orders; its last card would live on until its TTL
        tickAll(6);

        clock.advance(Duration.ofSeconds(1));
        a.close();
        tickUntil(() -> b.replicaRestores() == 1 && card(cards(replicaB), "orders") != null
                && card(cards(replicaB), "orders").ttl().equals(ConnectorRuntime.WITHDRAWAL_TTL));
        tickAll(6);
        assertThat(b.replicaRestores()).as("customers restored, orders not").isEqualTo(1);

        clock.advance(ConnectorRuntime.WITHDRAWAL_TTL.plusSeconds(1));
        assertThat(cards(agent)).singleElement().satisfies(card -> {
            assertThat(card.asset()).isEqualTo("customers");
            assertThat(card.issuer()).isEqualTo(replicaB.identity().peerId());
            assertThat(card.ttl()).isEqualTo(Duration.ofMinutes(15));
        });
    }

    /**
     * Review ca809187 (P2): a replica's withdrawal that lands while a refresh is under way, after that refresh refused
     * orders, does not bring orders back. The withdrawal fires from inside the refresh (the authorizer's check of
     * customers), and the watch runs a full pass before the refresh ends.
     */
    @Test
    @Timeout(60)
    void aWithdrawalDuringTheRefreshThatRefusedAnAssetDoesNotRestoreIt() throws Exception {
        Wired replicaA = newPeer("connA", 1);
        Wired replicaB = newPeer("connB", 3, "connA");
        Wired agent = newPeer("agent", 2, "connA");
        tickAll(6);
        java.util.Set<ai.badmonkey.agentspaces.common.id.PeerId> both = java.util.Set.of(
                replicaA.identity().peerId(), replicaB.identity().peerId());
        java.util.Set<String> refusedToB = java.util.concurrent.ConcurrentHashMap.newKeySet();
        java.util.concurrent.atomic.AtomicReference<Runnable> midRefresh = new java.util.concurrent.atomic.AtomicReference<>();
        Authorizer gate = (peer, operation, scope) -> {
            boolean isB = peer.equals(replicaB.identity().peerId());
            if (isB && "customers".equals(scope)) {
                Runnable once = midRefresh.getAndSet(null);
                if (once != null) {
                    once.run();
                }
            }
            return !(isB && operation == Authorizer.Operation.CONNECTOR_SERVE && refusedToB.contains(scope));
        };

        ConnectorRuntime a = start(replicaA, ordersAndCustomers(), gate, both::contains);
        tickAll(4);
        clock.advance(Duration.ofSeconds(1));
        ConnectorRuntime b = start(replicaB, ordersAndCustomers(), gate, both::contains);
        tickAll(6);
        assertThat(cards(agent)).hasSize(2).allSatisfy(card ->
                assertThat(card.issuer()).isEqualTo(replicaB.identity().peerId()));

        refusedToB.add("orders");
        clock.advance(Duration.ofSeconds(1));
        Instant[] closedAt = new Instant[1];
        midRefresh.set(() -> {
            // orders is already refused in this refresh; customers is not yet republished.
            closedAt[0] = clock.instant();
            a.close();
            tickUntil(() -> {
                AssetCard orders = card(cards(replicaB), "orders");
                return orders != null && !orders.issued().isBefore(closedAt[0]);
            });
            b.restoreReplicaWithdrawalsNow(); // a full pass of the watch, inside the refresh
        });
        b.refreshCards();
        assertThat(midRefresh.get()).as("the withdrawal fired inside the refresh").isNull();
        tickAll(6);

        assertThat(card(cards(replicaB), "orders")).as("orders keeps the replica's withdrawal").satisfies(card -> {
            assertThat(card.issuer()).isEqualTo(replicaA.identity().peerId());
            assertThat(card.ttl()).isEqualTo(ConnectorRuntime.WITHDRAWAL_TTL);
        });
        clock.advance(ConnectorRuntime.WITHDRAWAL_TTL.plusSeconds(1));
        assertThat(cards(agent)).singleElement().satisfies(card -> {
            assertThat(card.asset()).isEqualTo("customers");
            assertThat(card.issuer()).isEqualTo(replicaB.identity().peerId());
            assertThat(card.ttl()).isEqualTo(Duration.ofMinutes(15));
        });
    }

    /** Review 255e0b99 (P3): a second close does not list the withdrawn card again for the withdrawal lease. */
    @Test
    @Timeout(60)
    void aSecondCloseDoesNotListTheCardAgain() throws Exception {
        Wired connectorPeer = newPeer("conn", 1);
        Wired agent = newPeer("agent", 2, "conn");
        tickAll(4);

        ConnectorRuntime runtime = start(connectorPeer);
        tickAll(4);
        runtime.close();
        tickAll(4);
        clock.advance(ConnectorRuntime.WITHDRAWAL_TTL.plusSeconds(1));
        assertThat(cards(agent)).isEmpty();

        runtime.close();
        tickAll(4);
        assertThat(runtime.cardsWithdrawn()).isEqualTo(1);
        assertThat(cards(agent)).isEmpty();
        assertThat(cards(connectorPeer)).isEmpty();
    }
}
