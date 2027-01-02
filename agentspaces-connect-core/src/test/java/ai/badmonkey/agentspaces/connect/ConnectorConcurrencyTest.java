/*
 * Copyright 2027 Bad Monkey, Inc.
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
package ai.badmonkey.agentspaces.connect;

import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocation;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocationResult;
import ai.badmonkey.agentspaces.discovery.AdCache;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.space.local.LocalSpace;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies concurrent invocation dispatch and per-key write serialization (task f6a559fc).
 */
@Timeout(60)
class ConnectorConcurrencyTest {

    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zConnectConcurrency");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zConnectConcurrency",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "connect-concurrency",
            GroupAdvertisement.MembershipPolicy.INVITE, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private PeerNode node;
    private ConnectorRuntime connector;

    @AfterEach
    void tearDown() {
        if (connector != null) {
            connector.close();
        }
        if (node != null) {
            node.close();
        }
    }

    @Test
    void slowReadsRunConcurrentlyAndSameKeyWritesSerialize() throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).build();
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, InstantSource.system()), codec, identity.peerId());
        LocalSpace data = LocalSpace.builder("data", identity.agent("connector")).build();

        AtomicInteger activeReads = new AtomicInteger();
        AtomicInteger maxReads = new AtomicInteger();
        AtomicInteger activeWrites = new AtomicInteger();
        AtomicInteger maxWrites = new AtomicInteger();
        CountDownLatch allReadsEntered = new CountDownLatch(4);

        AssetProvider provider = new AssetProvider() {
            @Override
            public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
                return List.of(new AssetCard("aspace://" + group.value() + "/asset/items", issuer, group, now,
                        Duration.ofMinutes(15), "records.items", "workers://items/do/Items", "Items",
                        "com.example.Item#v1", "PT5M", Map.of("objects", "1"),
                        Map.of("mode", "read-only,invoke", "query", "aspace:cap/data-query",
                                "invoke", AssetInvocations.CAPABILITY, "invoke-ops", "read,update",
                                "consistency", "single-writer")));
            }

            @Override
            public QueryResult query(String asset, Map<String, String> parameters) {
                return QueryResult.of(List.of());
            }

            @Override
            public InvokeResult invoke(String asset, String operation, Map<String, String> params, String invocationId) {
                if ("read".equals(operation)) {
                    maxReads.accumulateAndGet(activeReads.incrementAndGet(), Math::max);
                    allReadsEntered.countDown();
                    try {
                        allReadsEntered.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        activeReads.decrementAndGet();
                    }
                    return InvokeResult.of(Map.of("ok", "true"));
                }
                maxWrites.accumulateAndGet(activeWrites.incrementAndGet(), Math::max);
                try {
                    Thread.sleep(60);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    activeWrites.decrementAndGet();
                }
                return InvokeResult.of(Map.of("ok", "true"));
            }
        };

        connector = new ConnectorRuntime(data, discovery, identity, "conc-connector", provider, groupId,
                InstantSource.system(), Duration.ofMinutes(1))
                .invokeConcurrency(4);
        connector.start();

        // 1. 4 reads that wait at a barrier together: impossible if dispatched serially
        List<AssetInvocation> reads = List.of(
                AssetInvocation.of("records.items", "read", Map.of()),
                AssetInvocation.of("records.items", "read", Map.of()),
                AssetInvocation.of("records.items", "read", Map.of()),
                AssetInvocation.of("records.items", "read", Map.of()));
        for (AssetInvocation inv : reads) {
            data.write(inv, Lease.of(Duration.ofMinutes(5)));
        }
        assertThat(allReadsEntered.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(maxReads.get()).isEqualTo(4);
        for (AssetInvocation inv : reads) {
            assertThat(resultOf(data, inv.invocationId()).ok()).isTrue();
        }

        // 2. 3 writes targeting the same key must never overlap
        List<AssetInvocation> writes = List.of(
                AssetInvocation.of("records.items", "update", Map.of("key", "k-1")),
                AssetInvocation.of("records.items", "update", Map.of("key", "k-1")),
                AssetInvocation.of("records.items", "update", Map.of("key", "k-1")));
        for (AssetInvocation inv : writes) {
            data.write(inv, Lease.of(Duration.ofMinutes(5)));
        }
        for (AssetInvocation inv : writes) {
            assertThat(resultOf(data, inv.invocationId()).ok()).isTrue();
        }
        assertThat(maxWrites.get()).isEqualTo(1);
    }

    private static AssetInvocationResult resultOf(LocalSpace data, String invocationId) throws InterruptedException {
        return data.read(Template.of(AssetInvocationResult.class).where("invocationId", eq(invocationId)), Duration.ofSeconds(30))
                .orElseThrow(() -> new AssertionError("no result for " + invocationId + " within 30 s"));
    }
}
