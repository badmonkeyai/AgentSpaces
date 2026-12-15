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
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.Item;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;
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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * srad/a2ui-remix.md §10.22: a change to an asset that lands between the connector's read of the source and the
 * registration of its result withdrew nothing, so the stale result answered every identical query for its whole
 * freshness lease (seen in bma-app-feed's SurveyCrudIntegrationTest as 11 rows for 90 s after "seeded 12"). The
 * provider here holds its read on a latch while the test changes the source and withdraws, as a records provider
 * does on every change; the next identical query must see the change. The text path, the typed path and the typed
 * path with a named schema alike.
 */
class ConnectorAnswerRaceTest {

    private static final GroupId GROUP = GroupId.of("zAnswerRace");
    private static final String ASSET = "counts";
    private static final Map<String, Object> SCHEMA = SchemaCards.parse("""
            {"$id":"https://example.com/schemas/Count","type":"object","required":["id"],
             "properties":{"id":{"type":"string"}}}""");
    private static final SchemaRef REF = new SchemaRef("https://example.com/schemas/Count", "1", SchemaCards.digest(SCHEMA));
    private static final Duration WAIT = Duration.ofSeconds(10);

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zAnswerRace",
            PeerIdentity.generate().peerId(), GROUP, Instant.EPOCH, Duration.ofDays(1), "answer-race",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private PeerNode node;
    private ConnectorRuntime connector;

    /** How the asker asks. */
    enum Path { TEXT, ITEMS, SCHEMA }

    /** An asset of row ids whose next read can be held on a latch after it has read the source. */
    static final class GatedCounts implements AssetProvider {
        final ConcurrentSkipListSet<String> ids = new ConcurrentSkipListSet<>();
        final AtomicInteger reads = new AtomicInteger();
        final CountDownLatch held = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        /** Counted down by any read after the held one. */
        final CountDownLatch readAgain = new CountDownLatch(1);
        private volatile boolean armed;
        private volatile int heldRead = Integer.MAX_VALUE;

        void arm() {
            armed = true;
        }

        @Override
        public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
            Map<String, String> access = new LinkedHashMap<>();
            access.put("mode", "read-only");
            access.put("query", "aspace:cap/data-query");
            DataCard.declare(access, new SchemaRef(REF.iri(), REF.version(), ""));
            return List.of(new AssetCard("aspace://" + group.value() + "/asset/" + ASSET, issuer, group, now,
                    Duration.ofMinutes(5), ASSET, "test://counts", "Counts", "table:counts", "PT5M", Map.of(), access));
        }

        /** Reads the source, then, when armed, holds the answer until released. */
        private List<String> read() {
            int n = reads.incrementAndGet();
            List<String> snapshot = List.copyOf(ids);
            if (armed) {
                armed = false;
                heldRead = n;
                held.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            } else if (n > heldRead) {
                readAgain.countDown();
            }
            return snapshot;
        }

        @Override
        public QueryResult query(String asset, Map<String, String> parameters) {
            return QueryResult.of(read().stream().map(id -> Map.of("id", id)).toList());
        }

        @Override
        public ItemsResult queryItems(String asset, Map<String, String> parameters) {
            return ItemsResult.of(REF, read().stream().map(id -> Item.of(id, Map.<String, Object>of("id", id))).toList(),
                    null, null);
        }
    }

    @AfterEach
    void tearDown() {
        if (connector != null) {
            connector.close();
        }
        if (node != null) {
            node.close();
        }
    }

    private Optional<DataQueryClient.Fetched> ask(DataQueryClient client, AssetCard card, Path path) {
        return switch (path) {
            case TEXT -> client.fetch(ASSET, Map.of(), WAIT);
            case ITEMS -> client.items(ASSET, Map.of(), WAIT);
            case SCHEMA -> client.items(card, Map.of(), new SchemaRef(REF.iri(), REF.version(), ""), WAIT);
        };
    }

    @ParameterizedTest
    @EnumSource(Path.class)
    @Timeout(60)
    void aChangeBetweenTheReadAndTheRegistrationReachesTheNextIdenticalQuery(Path path) throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).clock(clock).randomSeed(1).build();
        node.listen(network.register("conn"), "conn");
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, clock), codec, identity.peerId());
        ReplicatedSpace data = DataSpaces.builder(runtime, DataSpaces.DEFAULT_NAME, identity, "conn",
                new BlockExchange(runtime, codec)).clock(clock).settleWindow(Duration.ZERO).build();
        GatedCounts provider = new GatedCounts();
        provider.ids.add("1");
        connector = new ConnectorRuntime(data, discovery, identity, "counts-connector", provider, GROUP, clock,
                Duration.ofMinutes(5));
        connector.start();
        AssetCard card = provider.describeAssets(GROUP, identity.peerId(), clock.instant()).get(0);
        DataQueryClient client = new DataQueryClient(data, "reader");

        // the connector reads the source (one row) and is held before it writes and registers its result
        provider.arm();
        CompletableFuture<Optional<DataQueryClient.Fetched>> inFlight =
                CompletableFuture.supplyAsync(() -> ask(client, card, path), command -> Thread.ofVirtual().start(command));
        assertThat(provider.held.await(10, TimeUnit.SECONDS)).as("the connector read the source").isTrue();

        // a change lands in the gap, and is withdrawn as a records provider does on every change
        provider.ids.add("2");
        connector.withdrawResults(ASSET);
        provider.release.countDown();
        assertThat(inFlight.get(10, TimeUnit.SECONDS)).as("the asker in flight is answered").isPresent();

        // the connector, seeing the change counted since its read, withdraws its result and reads again
        boolean readAgain = provider.readAgain.await(5, TimeUnit.SECONDS);
        DataQueryClient.Fetched next = ask(client, card, path).orElseThrow();
        assertThat(next.items()).as("the next identical query sees the change (%s)", path).hasSize(2);
        assertThat(readAgain).as("the connector read the source again").isTrue();
    }
}
