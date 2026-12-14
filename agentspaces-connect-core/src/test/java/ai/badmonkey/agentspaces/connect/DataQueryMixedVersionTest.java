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
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.spi.SchemaRegistry;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataQuery;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataResult;
import ai.badmonkey.agentspaces.discovery.AdCache;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.blocks.BlockExchange;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.space.local.SimpleSchemaRegistry;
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
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Mixed fleets degrade to text (srad/a2ui-remix.md RMX-Q-REL-07): a peer of the previous release
 * runs the records as they were, through a schema registry that names its own record classes by the
 * wire names of {@link DataQueryEntries}, so its bytes are a 0.7.0 peer's bytes. A typed asker served
 * by an old provider, and an old asker served by a typed provider, both get text rows, with no error.
 */
public class DataQueryMixedVersionTest {

    /** The records as release 0.7.0 holds them. */
    public record V1DataQuery(String queryHash, String asset, Map<String, String> parameters, String requester) {
    }

    public record V1DataResult(String queryHash, String asset, List<Map<String, String>> rows, String error, String servedBy) {
    }

    /** Names the 0.7.0 record classes by the wire names the current records carry. */
    static final class V1Registry implements SchemaRegistry {
        private final SimpleSchemaRegistry plain = new SimpleSchemaRegistry();
        private static final String QUERY = DataQuery.class.getName() + "#v1";
        private static final String RESULT = DataResult.class.getName() + "#v1";

        @Override
        public String register(Class<?> entryType) {
            return entryType == V1DataQuery.class ? QUERY : entryType == V1DataResult.class ? RESULT
                    : plain.register(entryType);
        }

        @Override
        public String schemaNameOf(Class<?> entryType) {
            return register(entryType);
        }

        @Override
        public Optional<Class<?>> classFor(String schemaName) {
            return QUERY.equals(schemaName) ? Optional.of(V1DataQuery.class)
                    : RESULT.equals(schemaName) ? Optional.of(V1DataResult.class) : plain.classFor(schemaName);
        }
    }

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zMixed");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zMixed",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "mixed",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private ConnectorRuntime connector;
    private volatile boolean v1Running;
    private Thread v1Loop;

    private record Wired(PeerIdentity identity, GroupRuntime runtime, DiscoveryService discovery, ReplicatedSpace data) {
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        v1Running = false;
        if (v1Loop != null) {
            v1Loop.interrupt();
            v1Loop.join(5_000);
        }
        if (connector != null) {
            connector.close();
        }
        nodes.forEach(PeerNode::close);
    }

    private Wired newPeer(String address, long seed, SchemaRegistry registry, String... seedAddresses) throws IOException {
        PeerIdentity identity = PeerIdentity.generate();
        PeerNode node = PeerNode.builder(identity).clock(clock).randomSeed(seed).build();
        node.listen(network.register(address), address);
        List<PeerAdvertisement.Endpoint> seeds = new ArrayList<>();
        for (String s : seedAddresses) {
            seeds.add(new PeerAdvertisement.Endpoint("mem", s, 0));
        }
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), seeds);
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, clock), codec, identity.peerId());
        ReplicatedSpace.Builder builder = DataSpaces.builder(runtime, DataSpaces.DEFAULT_NAME, identity, address,
                new BlockExchange(runtime, codec)).clock(clock).settleWindow(Duration.ZERO);
        if (registry != null) {
            builder.schemaRegistry(registry);
        }
        nodes.add(node);
        return new Wired(identity, runtime, discovery, builder.build());
    }

    private void tickAll(int rounds) {
        for (int i = 0; i < rounds; i++) {
            nodes.forEach(PeerNode::tick);
        }
    }

    /**
     * A 0.7.0 connector: takes its asset's queries, recomputes the hash as 0.7.0 does (asset and
     * parameters only), drops a query whose hash differs, and answers the rest with text rows.
     */
    private AtomicInteger startV1Provider(Wired peer, AtomicInteger dropped) {
        AtomicInteger answered = new AtomicInteger();
        v1Running = true;
        v1Loop = Thread.ofVirtual().start(() -> {
            Template<V1DataQuery> queries = Template.of(V1DataQuery.class).where("asset", eq("orders"));
            while (v1Running) {
                try {
                    Optional<TakenEntry<V1DataQuery>> taken = peer.data().take(queries, Lease.of(Duration.ofMinutes(1)),
                            Duration.ofMillis(200));
                    if (taken.isEmpty()) {
                        continue;
                    }
                    V1DataQuery query = taken.get().entry();
                    String hash = DataQueryEntries.canonicalHash(query.asset(), query.parameters());
                    if (!hash.equals(query.queryHash())) {
                        dropped.incrementAndGet();
                        peer.data().complete(taken.get());
                        continue;
                    }
                    List<Map<String, String>> rows = new TypedOrders(false).query("orders", query.parameters()).rows();
                    peer.data().complete(taken.get(), new V1DataResult(hash, query.asset(), rows, null, "v1-connector"),
                            Lease.of(Duration.ofMinutes(5)));
                    answered.incrementAndGet();
                } catch (RuntimeException e) {
                    // the take lapsed or the space closed; go round
                }
            }
        });
        return answered;
    }

    @Test
    @Timeout(60)
    void aTypedAskerServedByAPreviousReleaseProviderGetsTextRows() throws Exception {
        Wired old = newPeer("v1-conn", 1, new V1Registry());
        Wired agent = newPeer("v2-agent", 2, null, "v1-conn");
        tickAll(4);
        AtomicInteger dropped = new AtomicInteger();
        AtomicInteger answered = startV1Provider(old, dropped);
        // the old provider's card, as 0.7.0 issued it: no results key
        AssetCard card = new TypedOrders(false).describeAssets(groupId, old.identity().peerId(), clock.instant()).get(0);
        assertThat(DataQueryClient.answersItems(card)).isFalse();

        DataQueryClient client = new DataQueryClient(agent.data(), "analyst");
        Optional<DataQueryClient.Fetched> fetched = client.items(card, Map.of("where.region", "eu"), Duration.ofSeconds(10));
        assertThat(fetched).as("answered, with no error").isPresent();
        DataResult result = fetched.get().result();
        assertThat(result.error()).isNull();
        assertThat(result.typed()).isFalse();
        assertThat(result.rows()).extracting(r -> r.get("id")).containsExactly("1", "3");
        assertThat(fetched.get().items()).extracting(i -> i.value().get("amount")).containsExactly("120.00", "45.50");
        assertThat(fetched.get().as(TypedOrders.Order.class)).extracting(TypedOrders.Order::qty).containsExactly(2L, 5L);
        assertThat(answered).hasValue(1);

        // Why the card decides: a query that names accepts carries a hash the old provider does not
        // compute, so it drops it as forged, and the asker waits in vain.
        assertThat(client.items("orders", Map.of("where.region", "us"), Duration.ofSeconds(2))).isEmpty();
        assertThat(dropped).hasValue(1);
    }

    @Test
    @Timeout(60)
    void aPreviousReleaseAskerServedByATypedProviderGetsTextRows() throws Exception {
        Wired conn = newPeer("v2-conn", 3, null);
        Wired old = newPeer("v1-agent", 4, new V1Registry(), "v2-conn");
        Wired typedAgent = newPeer("v2-agent", 5, null, "v2-conn");
        tickAll(4);
        TypedOrders provider = new TypedOrders(true);
        connector = new ConnectorRuntime(conn.data(), conn.discovery(), conn.identity(), "pg-connector", provider,
                groupId, clock, Duration.ofMinutes(1));
        connector.start();
        tickAll(2);

        // a 0.7.0 agent writes its query as 0.7.0 does, and reads the result as 0.7.0 does
        String hash = DataQueryEntries.canonicalHash("orders", Map.of("where.region", "eu"));
        Template<V1DataResult> results = Template.of(V1DataResult.class).where("queryHash", eq(hash));
        old.data().write(new V1DataQuery(hash, "orders", Map.of("where.region", "eu"), "old-agent"),
                Lease.of(Duration.ofMinutes(1)));
        V1DataResult answer = null;
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (answer == null && System.nanoTime() < deadline) {
            answer = old.data().readAll(results, 4).stream().findFirst().orElse(null);
            if (answer == null) {
                Thread.sleep(20);
            }
        }
        assertThat(answer).as("the old asker was answered").isNotNull();
        assertThat(answer.error()).isNull();
        assertThat(answer.rows()).extracting(r -> r.get("id")).containsExactly("1", "3");
        assertThat(answer.rows().get(0)).containsEntry("amount", "120.00").containsEntry("qty", "2")
                .containsEntry("placed", "2026-12-01").containsEntry("paid", "true");
        assertThat(provider.textAnswers).hasValue(1);
        assertThat(provider.typedAnswers).hasValue(0);

        // a typed asker of the same query gets items under its own hash, which the text answer never serves
        AssetCard card = provider.describeAssets(groupId, conn.identity().peerId(), clock.instant()).get(0);
        DataQueryClient client = new DataQueryClient(typedAgent.data(), "analyst");
        Optional<DataQueryClient.Fetched> typed = client.items(card, Map.of("where.region", "eu"), Duration.ofSeconds(10));
        assertThat(typed).isPresent();
        assertThat(typed.get().fromCache()).isFalse();
        assertThat(typed.get().result().typed()).isTrue();
        assertThat(typed.get().result().rows()).as("rows only for an asker that accepts nothing else").isEmpty();
        assertThat(typed.get().result().schema()).isEqualTo(TypedOrders.REF);
        assertThat(typed.get().items()).extracting(DataQueryEntries.Item::key).containsExactly("1", "3");
        assertThat(typed.get().items().get(0).value().get("qty")).isEqualTo(2L);
        assertThat(typed.get().result().page().total()).isEqualTo(2L);
        assertThat(connector.typedAnswers()).isEqualTo(1);
        assertThat(connector.executed()).isEqualTo(2);
        // and the plain fetch of the same query is the text answer the old asker got, from the space
        Optional<DataQueryClient.Fetched> text = client.fetch("orders", Map.of("where.region", "eu"), Duration.ofSeconds(10));
        assertThat(text).isPresent();
        assertThat(text.get().fromCache()).isTrue();
        assertThat(text.get().result().typed()).isFalse();
    }
}
