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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies {@link StreamConnectorRuntime} dispatches invocations through
 * {@code io.spring.streamsource} with concurrent reads, per-key write
 * serialization, injectable executor, and clean close.
 */
@Timeout(60)
class StreamConnectorRuntimeTest {

    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zStreamConnectConcurrency");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zStreamConnectConcurrency",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "stream-connect-concurrency",
            GroupAdvertisement.MembershipPolicy.INVITE, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private PeerNode node;
    private StreamConnectorRuntime connector;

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

        ExecutorService external = Executors.newVirtualThreadPerTaskExecutor();
        try {
            connector = new StreamConnectorRuntime(data, discovery, identity, "stream-conc-connector", provider, groupId,
                    InstantSource.system(), Duration.ofMinutes(1))
                    .invokeConcurrency(4)
                    .capacity(16)
                    .invokeExecutor(external);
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

            connector.close();
            // External executor must not be shut down by StreamConnectorRuntime.close()
            assertThat(external.isShutdown()).isFalse();
            connector = null;
        } finally {
            external.shutdownNow();
        }
    }

    @Test
    void smallBoundedPoolOfOneDoesNotStarveProducerOrWorkers() throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).build();
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, InstantSource.system()), codec, identity.peerId());
        LocalSpace data = LocalSpace.builder("data", identity.agent("connector")).build();

        AtomicInteger invokes = new AtomicInteger();
        AssetProvider provider = simpleProvider(invokes, (asset, op, params, id) ->
                AssetProvider.InvokeResult.of(Map.of("ok", "true", "id", id)));

        ExecutorService singleThreadPool = Executors.newFixedThreadPool(1);
        try {
            connector = new StreamConnectorRuntime(data, discovery, identity, "stream-pool1-connector", provider, groupId,
                    InstantSource.system(), Duration.ofMinutes(1))
                    .invokeConcurrency(4)
                    .capacity(8)
                    .invokeExecutor(singleThreadPool);
            connector.start();

            List<AssetInvocation> calls = List.of(
                    AssetInvocation.of("records.items", "read", Map.of()),
                    AssetInvocation.of("records.items", "read", Map.of()),
                    AssetInvocation.of("records.items", "update", Map.of("key", "k-1")),
                    AssetInvocation.of("records.items", "update", Map.of("key", "k-2")));
            for (AssetInvocation inv : calls) {
                data.write(inv, Lease.of(Duration.ofMinutes(5)));
            }
            for (AssetInvocation inv : calls) {
                assertThat(resultOf(data, inv.invocationId()).ok()).isTrue();
            }
            assertThat(invokes.get()).isEqualTo(4);

            connector.close();
            assertThat(singleThreadPool.isShutdown()).isFalse();
            connector = null;
        } finally {
            singleThreadPool.shutdownNow();
        }
    }

    @Test
    void bufferedEntriesRenewClaimsAndNeverLapseOrDuplicate() throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).build();
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, InstantSource.system()), codec, identity.peerId());
        LocalSpace data = LocalSpace.builder("data", identity.agent("connector")).build();

        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger invokes = new AtomicInteger();

        AssetProvider provider = simpleProvider(invokes, (asset, op, params, id) -> {
            if ("first".equals(params.get("seq"))) {
                firstEntered.countDown();
                try {
                    releaseFirst.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return AssetProvider.InvokeResult.of(Map.of("ok", "true", "seq", params.getOrDefault("seq", "")));
        });

        connector = new StreamConnectorRuntime(data, discovery, identity, "stream-buffer-renew", provider, groupId,
                InstantSource.system(), Duration.ofMinutes(1))
                .invokeConcurrency(1)
                .capacity(8)
                .invokeLease(Duration.ofMillis(200));
        connector.start();

        AssetInvocation first = AssetInvocation.of("records.items", "update", Map.of("key", "k-1", "seq", "first"));
        AssetInvocation second = AssetInvocation.of("records.items", "update", Map.of("key", "k-2", "seq", "second"));
        AssetInvocation third = AssetInvocation.of("records.items", "update", Map.of("key", "k-3", "seq", "third"));
        data.write(first, Lease.of(Duration.ofMinutes(5)));
        assertThat(firstEntered.await(10, TimeUnit.SECONDS)).isTrue();
        // Write second and third while first blocks the single worker: the producer takes them into the buffer.
        data.write(second, Lease.of(Duration.ofMinutes(5)));
        data.write(third, Lease.of(Duration.ofMinutes(5)));

        // Wait longer than 3x the 200 ms lease so buffered entries must be renewed to stay claimed.
        Thread.sleep(700);
        releaseFirst.countDown();

        assertThat(resultOf(data, first.invocationId()).ok()).isTrue();
        assertThat(resultOf(data, second.invocationId()).ok()).isTrue();
        assertThat(resultOf(data, third.invocationId()).ok()).isTrue();
        assertThat(invokes.get()).isEqualTo(3);
        assertThat(connector.repeated()).isZero();
        assertThat(connector.connectorRuntime().lateTakes()).isZero();
        assertThat(connector.renewals()).isGreaterThanOrEqualTo(4);
    }

    @Test
    void duplicateInvocationIdRunsOnceAndHotKeyDoesNotStarveReads() throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).build();
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, InstantSource.system()), codec, identity.peerId());
        LocalSpace data = LocalSpace.builder("data", identity.agent("connector")).build();

        CountDownLatch dupEntered = new CountDownLatch(1);
        CountDownLatch releaseDup = new CountDownLatch(1);
        CountDownLatch hotEntered = new CountDownLatch(1);
        CountDownLatch releaseHot = new CountDownLatch(1);
        AtomicInteger dupInvokes = new AtomicInteger();
        AtomicInteger activeHot = new AtomicInteger();
        AtomicInteger maxHot = new AtomicInteger();

        AssetProvider provider = simpleProvider(new AtomicInteger(), (asset, op, params, id) -> {
            if ("dup-id".equals(id)) {
                dupInvokes.incrementAndGet();
                dupEntered.countDown();
                try {
                    releaseDup.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return AssetProvider.InvokeResult.of(Map.of("ok", "true"));
            }
            if ("update".equals(op) && "hot".equals(params.get("key"))) {
                maxHot.accumulateAndGet(activeHot.incrementAndGet(), Math::max);
                try {
                    if ("0".equals(params.get("idx"))) {
                        hotEntered.countDown();
                        releaseHot.await(10, TimeUnit.SECONDS);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    activeHot.decrementAndGet();
                }
                return AssetProvider.InvokeResult.of(Map.of("ok", "true"));
            }
            return AssetProvider.InvokeResult.of(Map.of("ok", "true"));
        });

        connector = new StreamConnectorRuntime(data, discovery, identity, "stream-dup-hotkey", provider, groupId,
                InstantSource.system(), Duration.ofMinutes(1))
                .invokeConcurrency(3)
                .capacity(16);
        connector.start();

        // 1. Two entries carrying the same invocationId while target blocks: target must run exactly once.
        AssetInvocation dup1 = new AssetInvocation(AssetInvocations.VERSION, "records.items", "update",
                Map.of("key", "k-dup"), "dup-id");
        AssetInvocation dup2 = new AssetInvocation(AssetInvocations.VERSION, "records.items", "update",
                Map.of("key", "k-dup"), "dup-id");
        data.write(dup1, Lease.of(Duration.ofMinutes(5)));
        assertThat(dupEntered.await(10, TimeUnit.SECONDS)).isTrue();
        data.write(dup2, Lease.of(Duration.ofMinutes(5)));
        Thread.sleep(100);
        releaseDup.countDown();
        assertThat(resultOf(data, "dup-id").ok()).isTrue();
        awaitEmpty(data, Duration.ofSeconds(10));
        assertThat(dupInvokes.get()).isEqualTo(1);
        assertThat(connector.repeated()).isEqualTo(1);

        // 2. 6 writes to one hot key must not starve reads (concurrency=3 -> hot key holds at most 1 permit).
        AssetInvocation firstHot = AssetInvocation.of("records.items", "update", Map.of("key", "hot", "idx", "0"));
        data.write(firstHot, Lease.of(Duration.ofMinutes(5)));
        assertThat(hotEntered.await(10, TimeUnit.SECONDS)).isTrue();
        List<AssetInvocation> queuedHot = new java.util.ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            AssetInvocation w = AssetInvocation.of("records.items", "update", Map.of("key", "hot", "idx", String.valueOf(i)));
            queuedHot.add(w);
            data.write(w, Lease.of(Duration.ofMinutes(5)));
        }
        AssetInvocation read = AssetInvocation.of("records.items", "read", Map.of("key", "hot"));
        data.write(read, Lease.of(Duration.ofMinutes(5)));
        // Read must complete while firstHot is still blocked!
        assertThat(resultOf(data, read.invocationId()).ok()).isTrue();
        releaseHot.countDown();
        assertThat(resultOf(data, firstHot.invocationId()).ok()).isTrue();
        for (AssetInvocation w : queuedHot) {
            assertThat(resultOf(data, w.invocationId()).ok()).isTrue();
        }
        assertThat(maxHot.get()).isEqualTo(1);
    }

    @Test
    void closeDrainsRunningInvocationsBeforeReturning() throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).build();
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, InstantSource.system()), codec, identity.peerId());
        LocalSpace data = LocalSpace.builder("data", identity.agent("connector")).build();

        CountDownLatch entered = new CountDownLatch(1);
        java.util.concurrent.atomic.AtomicBoolean finished = new java.util.concurrent.atomic.AtomicBoolean();

        AssetProvider provider = simpleProvider(new AtomicInteger(), (asset, op, params, id) -> {
            entered.countDown();
            try {
                Thread.sleep(250);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            finished.set(true);
            return AssetProvider.InvokeResult.of(Map.of("ok", "true"));
        });

        connector = new StreamConnectorRuntime(data, discovery, identity, "stream-close-drain", provider, groupId,
                InstantSource.system(), Duration.ofMinutes(1))
                .invokeConcurrency(4);
        connector.start();

        AssetInvocation inv = AssetInvocation.of("records.items", "read", Map.of());
        data.write(inv, Lease.of(Duration.ofMinutes(5)));
        assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();

        connector.close();
        connector = null;
        assertThat(finished.get()).as("running invocation finished before close() returned").isTrue();
        assertThat(resultOf(data, inv.invocationId()).ok()).isTrue();
    }

    @FunctionalInterface
    private interface Invoker {
        AssetProvider.InvokeResult invoke(String asset, String op, Map<String, String> params, String id);
    }

    private static AssetProvider simpleProvider(AtomicInteger counter, Invoker invoker) {
        return new AssetProvider() {
            @Override
            public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
                return List.of(new AssetCard("aspace://" + group.value() + "/asset/items", issuer, group, now,
                        Duration.ofMinutes(15), "records.items", "workers://items/do/Items", "Items",
                        "com.example.Item#v1", "PT5M", Map.of("objects", "1"),
                        Map.of("mode", "read-only,invoke", "query", "aspace:cap/data-query",
                                "invoke", AssetInvocations.CAPABILITY, "invoke-ops", "read,update",
                                "effects.read", "reads", "effects.update", "writes",
                                "consistency", "single-writer")));
            }

            @Override
            public QueryResult query(String asset, Map<String, String> parameters) {
                return QueryResult.of(List.of());
            }

            @Override
            public InvokeResult invoke(String asset, String operation, Map<String, String> params, String invocationId) {
                counter.incrementAndGet();
                return invoker.invoke(asset, operation, params, invocationId);
            }
        };
    }

    private static void awaitEmpty(LocalSpace data, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!data.readAll(Template.of(AssetInvocation.class), 10).isEmpty()) {
            assertThat(System.nanoTime()).as("all invocation entries completed").isLessThan(deadline);
            Thread.sleep(10);
        }
    }

    private static AssetInvocationResult resultOf(LocalSpace data, String invocationId) throws InterruptedException {
        return data.read(Template.of(AssetInvocationResult.class).where("invocationId", eq(invocationId)), Duration.ofSeconds(30))
                .orElseThrow(() -> new AssertionError("no result for " + invocationId + " within 30 s"));
    }
}
