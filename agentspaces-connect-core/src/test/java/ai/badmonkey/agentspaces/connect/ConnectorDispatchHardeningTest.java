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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies ConnectorRuntime concurrent dispatch hardening:
 * per-invocation-id deduplication (P1), non-blocking hot-key serialization without starving reads (P2),
 * claim renewal while waiting on a stripe queue (P2), bounded close() drain (P2),
 * caller-runs rejection and permit release on exception/rejection (P3),
 * and card {@code effects.<op>} write detection including keyless and path-keyed writes (P3).
 */
@Timeout(60)
class ConnectorDispatchHardeningTest {

    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zConnectDispatchHardening");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zConnectDispatchHardening",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "connect-dispatch-hardening",
            GroupAdvertisement.MembershipPolicy.INVITE, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private PeerNode node;
    private ConnectorRuntime connector;

    @AfterEach
    void tearDown() {
        if (connector != null) {
            connector.close();
            connector = null;
        }
        if (node != null) {
            node.close();
            node = null;
        }
    }

    private record Env(PeerIdentity identity, DiscoveryService discovery, LocalSpace data) {
    }

    private Env newEnv() {
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).build();
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, InstantSource.system()), codec, identity.peerId());
        LocalSpace data = LocalSpace.builder("data", identity.agent("connector")).build();
        return new Env(identity, discovery, data);
    }

    @FunctionalInterface
    private interface Invoker {
        AssetProvider.InvokeResult invoke(String asset, String op, Map<String, String> params, String id);
    }

    private static AssetProvider providerWithAccess(Map<String, String> access, Invoker invoker) {
        return new AssetProvider() {
            @Override
            public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
                return List.of(new AssetCard("aspace://" + group.value() + "/asset/items", issuer, group, now,
                        Duration.ofMinutes(15), "records.items", "workers://items/do/Items", "Items",
                        "com.example.Item#v1", "PT5M", Map.of("objects", "1"), access));
            }

            @Override
            public QueryResult query(String asset, Map<String, String> parameters) {
                return QueryResult.of(List.of());
            }

            @Override
            public InvokeResult invoke(String asset, String operation, Map<String, String> params, String invocationId) {
                return invoker.invoke(asset, operation, params, invocationId);
            }
        };
    }

    private static Map<String, String> standardAccess() {
        return Map.of(
                "mode", "read-only,invoke",
                "query", "aspace:cap/data-query",
                "invoke", AssetInvocations.CAPABILITY,
                "invoke-ops", "read,versions,create,update,save_file,delete_file",
                "effects.read", "reads",
                "effects.versions", "reads",
                "effects.create", "writes",
                "effects.update", "writes",
                "effects.save_file", "writes",
                "effects.delete_file", "destructive");
    }

    @Test
    void duplicateInvocationIdRunsOnceUnderBlockingTarget() throws Exception {
        Env env = newEnv();
        CountDownLatch writeEntered = new CountDownLatch(1);
        CountDownLatch releaseWrite = new CountDownLatch(1);
        CountDownLatch readEntered = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        AtomicInteger writeInvokes = new AtomicInteger();
        AtomicInteger readInvokes = new AtomicInteger();

        AssetProvider provider = providerWithAccess(standardAccess(), (asset, op, params, id) -> {
            if ("update".equals(op)) {
                writeInvokes.incrementAndGet();
                writeEntered.countDown();
                awaitQuietly(releaseWrite);
                return AssetProvider.InvokeResult.of(Map.of("ok", "true", "op", "update"));
            }
            readInvokes.incrementAndGet();
            readEntered.countDown();
            awaitQuietly(releaseRead);
            return AssetProvider.InvokeResult.of(Map.of("ok", "true", "op", "read"));
        });

        connector = new ConnectorRuntime(env.data(), env.discovery(), env.identity(), "dup-connector", provider, groupId,
                InstantSource.system(), Duration.ofMinutes(1))
                .invokeConcurrency(8);
        connector.start();

        // 1. Two entries with the same id for a mutating op while the target blocks: invokes == 1.
        AssetInvocation w1 = new AssetInvocation(AssetInvocations.VERSION, "records.items", "update",
                Map.of("key", "k-1"), "same-write-id");
        AssetInvocation w2 = new AssetInvocation(AssetInvocations.VERSION, "records.items", "update",
                Map.of("key", "k-1"), "same-write-id");
        env.data().write(w1, Lease.of(Duration.ofMinutes(5)));
        assertThat(writeEntered.await(10, TimeUnit.SECONDS)).isTrue();
        env.data().write(w2, Lease.of(Duration.ofMinutes(5)));
        Thread.sleep(100);
        releaseWrite.countDown();

        assertThat(resultOf(env.data(), "same-write-id").ok()).isTrue();
        awaitNoPendingInvocations(env.data(), Duration.ofSeconds(10));
        assertThat(writeInvokes.get()).as("write target ran exactly once").isEqualTo(1);
        assertThat(connector.repeated()).isEqualTo(1);

        // 2. Two entries with the same id for a read-only op (no stripe lock) while target blocks: invokes == 1.
        AssetInvocation r1 = new AssetInvocation(AssetInvocations.VERSION, "records.items", "read",
                Map.of("key", "k-1"), "same-read-id");
        AssetInvocation r2 = new AssetInvocation(AssetInvocations.VERSION, "records.items", "read",
                Map.of("key", "k-1"), "same-read-id");
        env.data().write(r1, Lease.of(Duration.ofMinutes(5)));
        assertThat(readEntered.await(10, TimeUnit.SECONDS)).isTrue();
        env.data().write(r2, Lease.of(Duration.ofMinutes(5)));
        Thread.sleep(100);
        releaseRead.countDown();

        assertThat(resultOf(env.data(), "same-read-id").ok()).isTrue();
        awaitNoPendingInvocations(env.data(), Duration.ofSeconds(10));
        assertThat(readInvokes.get()).as("read target ran exactly once").isEqualTo(1);
        assertThat(connector.repeated()).isEqualTo(2);
    }

    @Test
    void hotKeyWritesDoNotStarveConcurrentReads() throws Exception {
        Env env = newEnv();
        CountDownLatch firstHotEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstHot = new CountDownLatch(1);
        CountDownLatch allReadsEntered = new CountDownLatch(3);
        AtomicInteger activeHotWrites = new AtomicInteger();
        AtomicInteger maxHotWrites = new AtomicInteger();
        AtomicInteger activeReads = new AtomicInteger();
        AtomicInteger maxReads = new AtomicInteger();

        AssetProvider provider = providerWithAccess(standardAccess(), (asset, op, params, id) -> {
            if ("read".equals(op)) {
                maxReads.accumulateAndGet(activeReads.incrementAndGet(), Math::max);
                allReadsEntered.countDown();
                try {
                    allReadsEntered.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    activeReads.decrementAndGet();
                }
                return AssetProvider.InvokeResult.of(Map.of("ok", "true"));
            }
            maxHotWrites.accumulateAndGet(activeHotWrites.incrementAndGet(), Math::max);
            try {
                if ("0".equals(params.get("idx"))) {
                    firstHotEntered.countDown();
                    awaitQuietly(releaseFirstHot);
                } else {
                    Thread.sleep(15);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                activeHotWrites.decrementAndGet();
            }
            return AssetProvider.InvokeResult.of(Map.of("ok", "true"));
        });

        connector = new ConnectorRuntime(env.data(), env.discovery(), env.identity(), "hotkey-connector", provider, groupId,
                InstantSource.system(), Duration.ofMinutes(1))
                .invokeConcurrency(4);
        connector.start();

        // Queue 8 writes (> concurrency=4) all to the same hot key, with write 0 blocking.
        AssetInvocation firstHot = AssetInvocation.of("records.items", "update", Map.of("key", "hot-key", "idx", "0"));
        env.data().write(firstHot, Lease.of(Duration.ofMinutes(5)));
        assertThat(firstHotEntered.await(10, TimeUnit.SECONDS)).isTrue();

        List<AssetInvocation> queuedWrites = new ArrayList<>();
        for (int i = 1; i < 8; i++) {
            AssetInvocation w = AssetInvocation.of("records.items", "update", Map.of("key", "hot-key", "idx", String.valueOf(i)));
            queuedWrites.add(w);
            env.data().write(w, Lease.of(Duration.ofMinutes(5)));
        }

        // Write 3 reads that require all 3 remaining permits simultaneously at a barrier while write 0 is still blocked.
        List<AssetInvocation> reads = List.of(
                AssetInvocation.of("records.items", "read", Map.of("key", "hot-key")),
                AssetInvocation.of("records.items", "read", Map.of("key", "hot-key")),
                AssetInvocation.of("records.items", "read", Map.of("key", "hot-key")));
        for (AssetInvocation r : reads) {
            env.data().write(r, Lease.of(Duration.ofMinutes(5)));
        }
        assertThat(allReadsEntered.await(10, TimeUnit.SECONDS))
                .as("all 3 reads must enter concurrently while 8 writes are queued on one hot key").isTrue();
        assertThat(maxReads.get()).isEqualTo(3);
        for (AssetInvocation r : reads) {
            assertThat(resultOf(env.data(), r.invocationId()).ok()).isTrue();
        }

        // Release write 0; all 8 hot-key writes must finish strictly serially.
        releaseFirstHot.countDown();
        assertThat(resultOf(env.data(), firstHot.invocationId()).ok()).isTrue();
        for (AssetInvocation w : queuedWrites) {
            assertThat(resultOf(env.data(), w.invocationId()).ok()).isTrue();
        }
        assertThat(maxHotWrites.get()).as("same-key writes never overlapped").isEqualTo(1);
    }

    @Test
    void queuedSameKeyWriteRenewsClaimWhileWaitingOnStripe() throws Exception {
        Env env = newEnv();
        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger invokes = new AtomicInteger();

        AssetProvider provider = providerWithAccess(standardAccess(), (asset, op, params, id) -> {
            invokes.incrementAndGet();
            if ("1".equals(params.get("seq"))) {
                firstEntered.countDown();
                awaitQuietly(releaseFirst);
            }
            return AssetProvider.InvokeResult.of(Map.of("ok", "true", "seq", params.getOrDefault("seq", "")));
        });

        connector = new ConnectorRuntime(env.data(), env.discovery(), env.identity(), "stripe-renew-connector", provider, groupId,
                InstantSource.system(), Duration.ofMinutes(1))
                .invokeConcurrency(4)
                .invokeLease(Duration.ofMillis(200));
        connector.start();

        AssetInvocation w1 = AssetInvocation.of("records.items", "update", Map.of("key", "k-same", "seq", "1"));
        AssetInvocation w2 = AssetInvocation.of("records.items", "update", Map.of("key", "k-same", "seq", "2"));
        env.data().write(w1, Lease.of(Duration.ofMinutes(5)));
        assertThat(firstEntered.await(10, TimeUnit.SECONDS)).isTrue();
        env.data().write(w2, Lease.of(Duration.ofMinutes(5)));

        // Wait > 3x the 200 ms lease while w2 is queued behind w1 on the same stripe.
        Thread.sleep(700);
        releaseFirst.countDown();

        assertThat(resultOf(env.data(), w1.invocationId()).ok()).isTrue();
        assertThat(resultOf(env.data(), w2.invocationId()).ok()).isTrue();
        assertThat(invokes.get()).isEqualTo(2);
        assertThat(connector.lateTakes()).as("queued write claim was renewed and never lapsed").isZero();
        assertThat(connector.repeated()).isZero();
        assertThat(connector.renewals()).isGreaterThanOrEqualTo(4);
    }

    @Test
    void cardEffectsDriveReadParallelismAndKeylessOrPathWriteSerialization() throws Exception {
        Env env = newEnv();
        CountDownLatch keyedReadsBarrier = new CountDownLatch(3);
        AtomicInteger activeKeyedReads = new AtomicInteger();
        AtomicInteger maxKeyedReads = new AtomicInteger();
        AtomicInteger activeCreates = new AtomicInteger();
        AtomicInteger maxCreates = new AtomicInteger();
        AtomicInteger activeSamePath = new AtomicInteger();
        AtomicInteger maxSamePath = new AtomicInteger();
        CountDownLatch distinctPathsBarrier = new CountDownLatch(2);
        AtomicInteger activeDistinctPaths = new AtomicInteger();
        AtomicInteger maxDistinctPaths = new AtomicInteger();

        AssetProvider provider = providerWithAccess(standardAccess(), (asset, op, params, id) -> {
            switch (op) {
                case "versions" -> {
                    maxKeyedReads.accumulateAndGet(activeKeyedReads.incrementAndGet(), Math::max);
                    keyedReadsBarrier.countDown();
                    try {
                        keyedReadsBarrier.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        activeKeyedReads.decrementAndGet();
                    }
                }
                case "create" -> {
                    maxCreates.accumulateAndGet(activeCreates.incrementAndGet(), Math::max);
                    try {
                        Thread.sleep(40);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        activeCreates.decrementAndGet();
                    }
                }
                case "save_file" -> {
                    if ("/same.txt".equals(params.get("path"))) {
                        maxSamePath.accumulateAndGet(activeSamePath.incrementAndGet(), Math::max);
                        try {
                            Thread.sleep(40);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } finally {
                            activeSamePath.decrementAndGet();
                        }
                    } else {
                        maxDistinctPaths.accumulateAndGet(activeDistinctPaths.incrementAndGet(), Math::max);
                        distinctPathsBarrier.countDown();
                        try {
                            distinctPathsBarrier.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } finally {
                            activeDistinctPaths.decrementAndGet();
                        }
                    }
                }
                default -> { }
            }
            return AssetProvider.InvokeResult.of(Map.of("ok", "true"));
        });

        connector = new ConnectorRuntime(env.data(), env.discovery(), env.identity(), "effects-connector", provider, groupId,
                InstantSource.system(), Duration.ofMinutes(1))
                .invokeConcurrency(4);
        connector.start();

        // 1. Keyed read declared effects.versions=reads must run in parallel even with key param.
        List<AssetInvocation> versions = List.of(
                AssetInvocation.of("records.items", "versions", Map.of("key", "k-1")),
                AssetInvocation.of("records.items", "versions", Map.of("key", "k-1")),
                AssetInvocation.of("records.items", "versions", Map.of("key", "k-1")));
        for (AssetInvocation inv : versions) {
            env.data().write(inv, Lease.of(Duration.ofMinutes(5)));
        }
        assertThat(keyedReadsBarrier.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(maxKeyedReads.get()).isEqualTo(3);
        for (AssetInvocation inv : versions) {
            assertThat(resultOf(env.data(), inv.invocationId()).ok()).isTrue();
        }

        // 2. Keyless writes declared effects.create=writes must serialize per asset.
        List<AssetInvocation> creates = List.of(
                AssetInvocation.of("records.items", "create", Map.of("fields", "{}")),
                AssetInvocation.of("records.items", "create", Map.of("fields", "{}")),
                AssetInvocation.of("records.items", "create", Map.of("fields", "{}")));
        for (AssetInvocation inv : creates) {
            env.data().write(inv, Lease.of(Duration.ofMinutes(5)));
        }
        for (AssetInvocation inv : creates) {
            assertThat(resultOf(env.data(), inv.invocationId()).ok()).isTrue();
        }
        assertThat(maxCreates.get()).as("keyless writes serialize per asset").isEqualTo(1);

        // 3. Path-keyed writes serialize for the same path and run in parallel for distinct paths.
        List<AssetInvocation> samePath = List.of(
                AssetInvocation.of("records.items", "save_file", Map.of("path", "/same.txt")),
                AssetInvocation.of("records.items", "save_file", Map.of("path", "/same.txt")),
                AssetInvocation.of("records.items", "save_file", Map.of("path", "/same.txt")));
        for (AssetInvocation inv : samePath) {
            env.data().write(inv, Lease.of(Duration.ofMinutes(5)));
        }
        for (AssetInvocation inv : samePath) {
            assertThat(resultOf(env.data(), inv.invocationId()).ok()).isTrue();
        }
        assertThat(maxSamePath.get()).as("same-path writes serialize").isEqualTo(1);

        List<AssetInvocation> distinctPaths = List.of(
                AssetInvocation.of("records.items", "save_file", Map.of("path", "/a.txt")),
                AssetInvocation.of("records.items", "save_file", Map.of("path", "/b.txt")));
        for (AssetInvocation inv : distinctPaths) {
            env.data().write(inv, Lease.of(Duration.ofMinutes(5)));
        }
        assertThat(distinctPathsBarrier.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(maxDistinctPaths.get()).as("distinct-path writes run in parallel").isEqualTo(2);
        for (AssetInvocation inv : distinctPaths) {
            assertThat(resultOf(env.data(), inv.invocationId()).ok()).isTrue();
        }
    }

    @Test
    void permitsAreReleasedOnProviderExceptionAndExecutorRejection() throws Exception {
        Env env = newEnv();
        CountDownLatch barrierAfterErrors = new CountDownLatch(2);
        AtomicInteger rejectCount = new AtomicInteger(2);
        ExecutorService backing = Executors.newVirtualThreadPerTaskExecutor();
        Executor flakyExecutor = command -> {
            if (rejectCount.getAndDecrement() > 0) {
                throw new RejectedExecutionException("simulated overload");
            }
            backing.execute(command);
        };

        AssetProvider provider = providerWithAccess(standardAccess(), (asset, op, params, id) -> {
            if ("boom".equals(params.get("mode"))) {
                throw new IllegalStateException("provider boom");
            }
            if ("barrier".equals(params.get("mode"))) {
                barrierAfterErrors.countDown();
                try {
                    barrierAfterErrors.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return AssetProvider.InvokeResult.of(Map.of("ok", "true"));
        });

        try {
            connector = new ConnectorRuntime(env.data(), env.discovery(), env.identity(), "permit-release-connector",
                    provider, groupId, InstantSource.system(), Duration.ofMinutes(1))
                    .invokeConcurrency(2)
                    .invokeExecutor(flakyExecutor);
            connector.start();

            // 1. Two rejected dispatches (caller-runs fallback) + two throwing invocations must not strand entries or leak permits.
            List<AssetInvocation> rejectedCalls = List.of(
                    AssetInvocation.of("records.items", "read", Map.of()),
                    AssetInvocation.of("records.items", "update", Map.of("key", "k-rej")));
            for (AssetInvocation inv : rejectedCalls) {
                env.data().write(inv, Lease.of(Duration.ofMinutes(5)));
            }
            for (AssetInvocation inv : rejectedCalls) {
                assertThat(resultOf(env.data(), inv.invocationId()).ok())
                        .as("rejected dispatch runs inline instead of stranding claim").isTrue();
            }

            List<AssetInvocation> failingCalls = List.of(
                    AssetInvocation.of("records.items", "read", Map.of("mode", "boom")),
                    AssetInvocation.of("records.items", "update", Map.of("key", "k-boom", "mode", "boom")));
            for (AssetInvocation inv : failingCalls) {
                env.data().write(inv, Lease.of(Duration.ofMinutes(5)));
            }
            for (AssetInvocation inv : failingCalls) {
                AssetInvocationResult r = resultOf(env.data(), inv.invocationId());
                assertThat(r.ok()).isFalse();
                assertThat(r.error()).isEqualTo("target-error");
            }

            // 2. Two concurrent reads hitting a 2-party barrier prove BOTH permits were released cleanly.
            List<AssetInvocation> barrierReads = List.of(
                    AssetInvocation.of("records.items", "read", Map.of("mode", "barrier")),
                    AssetInvocation.of("records.items", "read", Map.of("mode", "barrier")));
            for (AssetInvocation inv : barrierReads) {
                env.data().write(inv, Lease.of(Duration.ofMinutes(5)));
            }
            assertThat(barrierAfterErrors.await(10, TimeUnit.SECONDS))
                    .as("both permits available after rejections and exceptions").isTrue();
            for (AssetInvocation inv : barrierReads) {
                assertThat(resultOf(env.data(), inv.invocationId()).ok()).isTrue();
            }
            awaitNoPendingInvocations(env.data(), Duration.ofSeconds(10));
        } finally {
            backing.shutdownNow();
        }
    }

    @Test
    void shutDownExternalExecutorFallsBackInlineWithoutStrandingClaims() throws Exception {
        Env env = newEnv();
        ExecutorService shutDown = Executors.newSingleThreadExecutor();
        shutDown.shutdownNow();

        AssetProvider provider = providerWithAccess(standardAccess(), (asset, op, params, id) ->
                AssetProvider.InvokeResult.of(Map.of("ok", "true")));

        connector = new ConnectorRuntime(env.data(), env.discovery(), env.identity(), "shutdown-exec-connector",
                provider, groupId, InstantSource.system(), Duration.ofMinutes(1))
                .invokeConcurrency(4)
                .invokeExecutor(shutDown);
        connector.start();

        List<AssetInvocation> calls = List.of(
                AssetInvocation.of("records.items", "read", Map.of()),
                AssetInvocation.of("records.items", "update", Map.of("key", "k-1")),
                AssetInvocation.of("records.items", "update", Map.of("key", "k-1")));
        for (AssetInvocation inv : calls) {
            env.data().write(inv, Lease.of(Duration.ofMinutes(5)));
        }
        for (AssetInvocation inv : calls) {
            assertThat(resultOf(env.data(), inv.invocationId()).ok()).isTrue();
        }
        awaitNoPendingInvocations(env.data(), Duration.ofSeconds(10));
    }

    @Test
    void closeDrainsRunningInvocationsAndPreservesExternalExecutor() throws Exception {
        Env env = newEnv();
        CountDownLatch entered = new CountDownLatch(1);
        AtomicBoolean finished = new AtomicBoolean();
        ExecutorService external = Executors.newVirtualThreadPerTaskExecutor();

        AssetProvider provider = providerWithAccess(standardAccess(), (asset, op, params, id) -> {
            entered.countDown();
            try {
                Thread.sleep(250);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            finished.set(true);
            return AssetProvider.InvokeResult.of(Map.of("ok", "true"));
        });

        try {
            connector = new ConnectorRuntime(env.data(), env.discovery(), env.identity(), "close-drain-connector",
                    provider, groupId, InstantSource.system(), Duration.ofMinutes(1))
                    .invokeConcurrency(4)
                    .invokeExecutor(external);
            connector.start();

            AssetInvocation inv = AssetInvocation.of("records.items", "update", Map.of("key", "k-1"));
            env.data().write(inv, Lease.of(Duration.ofMinutes(5)));
            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();

            connector.close();
            connector = null;
            assertThat(finished.get()).as("running invocation finished before close() returned").isTrue();
            assertThat(resultOf(env.data(), inv.invocationId()).ok()).isTrue();
            assertThat(external.isShutdown()).as("external executor must not be shut down by close()").isFalse();
        } finally {
            external.shutdownNow();
        }
    }

    @Test
    void holdLimitAndWatchdogExcludeStripeQueueTime() throws Exception {
        ai.badmonkey.agentspaces.test.VirtualTime time = ai.badmonkey.agentspaces.test.VirtualTime.create();
        time.watchdog().heldReport(Duration.ofSeconds(10));
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).clock(time).time(time).build();
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, time), codec, identity.peerId());
        LocalSpace data = LocalSpace.builder("data", identity.agent("connector")).clock(time).build();

        java.util.Set<Thread> renewers = java.util.concurrent.ConcurrentHashMap.newKeySet();
        AutoCloseable waits = time.onOutsideWait(() -> {
            if (Thread.currentThread().getName().startsWith("connector-renew-")) {
                renewers.add(Thread.currentThread());
            }
        });
        CountDownLatch[] entered = {
                new CountDownLatch(1), new CountDownLatch(1), new CountDownLatch(1), new CountDownLatch(1)
        };
        CountDownLatch[] release = {
                new CountDownLatch(1), new CountDownLatch(1), new CountDownLatch(1), new CountDownLatch(1)
        };
        AtomicInteger invokes = new AtomicInteger();

        AssetProvider provider = providerWithAccess(standardAccess(), (asset, op, params, id) -> {
            int idx = Integer.parseInt(params.get("seq")) - 1;
            invokes.incrementAndGet();
            entered[idx].countDown();
            awaitQuietly(release[idx]);
            return AssetProvider.InvokeResult.of(Map.of("ok", "true", "seq", params.get("seq")));
        });

        try {
            connector = new ConnectorRuntime(data, discovery, identity, "hold-limit-queue", provider, groupId,
                    time, Duration.ofMinutes(1))
                    .invokeConcurrency(4)
                    .invokeLease(Duration.ofSeconds(4))
                    .holdLimit(Duration.ofSeconds(10));
            connector.start();

            AssetInvocation w1 = AssetInvocation.of("records.items", "update", Map.of("key", "k-hold", "seq", "1"));
            AssetInvocation w2 = AssetInvocation.of("records.items", "update", Map.of("key", "k-hold", "seq", "2"));
            AssetInvocation w3 = AssetInvocation.of("records.items", "update", Map.of("key", "k-hold", "seq", "3"));
            data.write(w1, Lease.of(Duration.ofMinutes(30)));
            assertThat(entered[0].await(10, TimeUnit.SECONDS)).isTrue();
            data.write(w2, Lease.of(Duration.ofMinutes(30)));
            data.write(w3, Lease.of(Duration.ofMinutes(30)));

            // Wait until w2 and w3 are taken and queued on the stripe with their renewers parked on virtual time.
            ai.badmonkey.agentspaces.measure.Measure.await("connect.p3.queued-renewers", Duration.ofSeconds(10),
                    () -> data.readAll(Template.of(AssetInvocation.class), 10).isEmpty()
                            && renewers.size() == 3
                            && renewers.stream().allMatch(time::waitingOutside));

            // w1 runs 6 s (< 10 s holdLimit); w2 and w3 wait queued for 6 s.
            advanceWithRenewals(time, Duration.ofSeconds(6), renewers);
            release[0].countDown();
            assertThat(entered[1].await(10, TimeUnit.SECONDS)).isTrue();

            // w2 runs 6 s (< 10 s holdLimit); w3 has now been queued 12 s (> 10 s holdLimit and > 10 s watchdog).
            advanceWithRenewals(time, Duration.ofSeconds(6), renewers);
            assertThat(connector.holdLimitStops())
                    .as("queue time must not trip holdLimit before target runs past limit").isZero();
            assertThat(time.watchdog().heldReports())
                    .as("queue time must not trigger watchdog held-operation reports").isZero();

            release[1].countDown();
            assertThat(entered[2].await(10, TimeUnit.SECONDS)).isTrue();

            // w3 runs 6 s (< 10 s holdLimit), total age 18 s since enqueue.
            advanceWithRenewals(time, Duration.ofSeconds(6), renewers);
            release[2].countDown();

            for (AssetInvocation inv : List.of(w1, w2, w3)) {
                ai.badmonkey.agentspaces.measure.Measure.await("connect.p3.result-" + inv.invocationId(),
                        Duration.ofSeconds(10),
                        () -> !data.readAll(Template.of(AssetInvocationResult.class)
                                .where("invocationId", eq(inv.invocationId())), 1).isEmpty());
                AssetInvocationResult r = data.readAll(Template.of(AssetInvocationResult.class)
                        .where("invocationId", eq(inv.invocationId())), 1).getFirst();
                assertThat(r.ok()).isTrue();
            }
            assertThat(invokes.get()).isEqualTo(3);
            assertThat(connector.holdLimitStops()).isZero();
            assertThat(time.watchdog().heldReports()).isZero();
            assertThat(connector.lateTakes()).isZero();
            assertThat(connector.repeated()).isZero();

            // Confirm holdLimit and watchdog still fire once a target actually runs past the 10 s limit.
            AssetInvocation w4 = AssetInvocation.of("records.items", "update", Map.of("key", "k-hold", "seq", "4"));
            data.write(w4, Lease.of(Duration.ofMinutes(30)));
            assertThat(entered[3].await(10, TimeUnit.SECONDS)).isTrue();
            ai.badmonkey.agentspaces.measure.Measure.await("connect.p3.w4-renewer", Duration.ofSeconds(10),
                    () -> renewers.size() == 4 && renewers.stream().allMatch(t -> !t.isAlive() || time.waitingOutside(t)));
            advanceWithRenewals(time, Duration.ofSeconds(12), renewers);
            assertThat(connector.holdLimitStops()).as("running past holdLimit stops renewal").isEqualTo(1);
            assertThat(time.watchdog().heldReports()).as("running past watchdog bound reports held op").isGreaterThanOrEqualTo(1);
            release[3].countDown();
        } finally {
            for (CountDownLatch latch : release) {
                latch.countDown();
            }
            waits.close();
        }
    }

    @Test
    void hotKeyStripeQueueIsBoundedAndStopsTakingWhenFull() throws Exception {
        Env env = newEnv();
        CountDownLatch firstHotEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstHot = new CountDownLatch(1);
        AtomicInteger activeWrites = new AtomicInteger();
        AtomicInteger maxWrites = new AtomicInteger();

        AssetProvider provider = providerWithAccess(standardAccess(), (asset, op, params, id) -> {
            if ("read".equals(op)) {
                return AssetProvider.InvokeResult.of(Map.of("ok", "true", "op", "read"));
            }
            maxWrites.accumulateAndGet(activeWrites.incrementAndGet(), Math::max);
            try {
                if ("0".equals(params.get("idx"))) {
                    firstHotEntered.countDown();
                    awaitQuietly(releaseFirstHot);
                } else {
                    Thread.sleep(10);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                activeWrites.decrementAndGet();
            }
            return AssetProvider.InvokeResult.of(Map.of("ok", "true", "idx", params.get("idx")));
        });

        int concurrency = 2;
        connector = new ConnectorRuntime(env.data(), env.discovery(), env.identity(), "bounded-stripe-connector",
                provider, groupId, InstantSource.system(), Duration.ofMinutes(1))
                .invokeConcurrency(concurrency);
        connector.start();

        try {
            AssetInvocation firstHot = AssetInvocation.of("records.items", "update", Map.of("key", "hot-cap", "idx", "0"));
            env.data().write(firstHot, Lease.of(Duration.ofMinutes(5)));
            assertThat(firstHotEntered.await(10, TimeUnit.SECONDS)).isTrue();

            List<AssetInvocation> extraWrites = new ArrayList<>();
            for (int i = 1; i <= 9; i++) {
                AssetInvocation w = AssetInvocation.of("records.items", "update",
                        Map.of("key", "hot-cap", "idx", String.valueOf(i)));
                extraWrites.add(w);
                env.data().write(w, Lease.of(Duration.ofMinutes(5)));
            }

            // Let invokeLoop fill up to the queue cap (max queued = invokeConcurrency = 2).
            Thread.sleep(250);
            int unclaimed = env.data().readAll(Template.of(AssetInvocation.class), 20).size();
            assertThat(unclaimed)
                    .as("connector must stop taking hot-key writes once queued claims reach invokeConcurrency (%d)", concurrency)
                    .isEqualTo(extraWrites.size() - concurrency);

            // Reads must still proceed while the write stripe queue is at capacity.
            AssetInvocation read = AssetInvocation.of("records.items", "read", Map.of("key", "hot-cap"));
            env.data().write(read, Lease.of(Duration.ofMinutes(5)));
            assertThat(resultOf(env.data(), read.invocationId()).ok()).isTrue();
            assertThat(env.data().readAll(Template.of(AssetInvocation.class), 20).size())
                    .as("excess hot-key writes stay unclaimed while firstHot is still blocked")
                    .isEqualTo(extraWrites.size() - concurrency);

            // Once firstHot completes, all remaining hot-key writes drain and finish serially.
            releaseFirstHot.countDown();
            assertThat(resultOf(env.data(), firstHot.invocationId()).ok()).isTrue();
            for (AssetInvocation w : extraWrites) {
                assertThat(resultOf(env.data(), w.invocationId()).ok()).isTrue();
            }
            assertThat(maxWrites.get()).as("same-key writes stay strictly serial").isEqualTo(1);
            awaitNoPendingInvocations(env.data(), Duration.ofSeconds(10));
        } finally {
            releaseFirstHot.countDown();
        }
    }

    @Test
    void followerRetryThreadExitsWhenCloseDrainsPermits() throws Exception {
        Env env = newEnv();
        CountDownLatch leaderEntered = new CountDownLatch(1);
        CountDownLatch releaseLeader = new CountDownLatch(1);
        CountDownLatch retryReachedAcquire = new CountDownLatch(1);
        CountDownLatch proceedAcquire = new CountDownLatch(1);
        AtomicReference<Thread> retryThread = new AtomicReference<>();

        AssetProvider provider = providerWithAccess(standardAccess(), (asset, op, params, id) -> {
            leaderEntered.countDown();
            awaitQuietly(releaseLeader);
            return AssetProvider.InvokeResult.failed(ConnectorRuntime.UNAVAILABLE, "test", "retry later");
        });

        connector = new ConnectorRuntime(env.data(), env.discovery(), env.identity(), "follower-close-race",
                provider, groupId, InstantSource.system(), Duration.ofMinutes(1))
                .externalInvokeDispatch(true)
                .invokeConcurrency(2);
        connector.start();

        Semaphore permits = new Semaphore(2, true) {
            private void interceptIfRetry() {
                if (Thread.currentThread().getName().startsWith("connector-retry-")
                        && retryThread.compareAndSet(null, Thread.currentThread())) {
                    retryReachedAcquire.countDown();
                    awaitQuietly(proceedAcquire);
                }
            }

            @Override
            public void acquire() throws InterruptedException {
                interceptIfRetry();
                super.acquire();
            }

            @Override
            public boolean tryAcquire(long timeout, TimeUnit unit) throws InterruptedException {
                interceptIfRetry();
                return super.tryAcquire(timeout, unit);
            }
        };

        ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor();
        try {
            AssetInvocation inv1 = new AssetInvocation(AssetInvocations.VERSION, "records.items", "update",
                    Map.of("key", "k-race"), "retry-close-race");
            AssetInvocation inv2 = new AssetInvocation(AssetInvocations.VERSION, "records.items", "update",
                    Map.of("key", "k-race"), "retry-close-race");
            env.data().write(inv1, Lease.of(Duration.ofMinutes(5)));
            env.data().write(inv2, Lease.of(Duration.ofMinutes(5)));
            var taken1 = env.data().take(Template.of(AssetInvocation.class), Lease.of(Duration.ofMinutes(1)),
                    Duration.ofSeconds(5)).orElseThrow();
            var taken2 = env.data().take(Template.of(AssetInvocation.class), Lease.of(Duration.ofMinutes(1)),
                    Duration.ofSeconds(5)).orElseThrow();

            permits.acquire();
            connector.dispatchInvocation(env.data(), taken1, Map.of(), null, exec, permits);
            assertThat(leaderEntered.await(10, TimeUnit.SECONDS)).isTrue();

            permits.acquire();
            connector.dispatchInvocation(env.data(), taken2, Map.of(), null, exec, permits);

            releaseLeader.countDown();
            assertThat(retryReachedAcquire.await(10, TimeUnit.SECONDS))
                    .as("follower retry thread reached permit acquisition").isTrue();

            // close() flips running=false and drains every permit while the retry thread is about to acquire.
            connector.close();
            connector = null;
            assertThat(permits.tryAcquire(2, 5, TimeUnit.SECONDS))
                    .as("all permits drained during close").isTrue();

            proceedAcquire.countDown();
            Thread retry = retryThread.get();
            assertThat(retry).isNotNull();
            retry.join(2000);
            assertThat(retry.isAlive())
                    .as("follower retry thread must not park forever when close() drained all permits")
                    .isFalse();
        } finally {
            releaseLeader.countDown();
            proceedAcquire.countDown();
            Thread retry = retryThread.get();
            if (retry != null && retry.isAlive()) {
                retry.interrupt();
            }
            exec.shutdownNow();
        }
    }

    private static void advanceWithRenewals(ai.badmonkey.agentspaces.test.VirtualTime time, Duration total,
                                            java.util.Set<Thread> renewers) {
        Duration step = Duration.ofMillis(500);
        long remainingMs = total.toMillis();
        while (remainingMs > 0) {
            long slice = Math.min(step.toMillis(), remainingMs);
            time.advance(Duration.ofMillis(slice));
            time.watchdog().tick();
            remainingMs -= slice;
            ai.badmonkey.agentspaces.measure.Measure.await("connect.p3.renewers-settled", Duration.ofSeconds(10),
                    () -> renewers.stream().allMatch(t -> !t.isAlive() || time.waitingOutside(t)));
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static AssetInvocationResult resultOf(LocalSpace data, String invocationId) throws InterruptedException {
        return data.read(Template.of(AssetInvocationResult.class).where("invocationId", eq(invocationId)), Duration.ofSeconds(30))
                .orElseThrow(() -> new AssertionError("no result for " + invocationId + " within 30 s"));
    }

    private static void awaitNoPendingInvocations(LocalSpace data, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!data.readAll(Template.of(AssetInvocation.class), 10).isEmpty()) {
            assertThat(System.nanoTime()).as("no pending invocations remain in space").isLessThan(deadline);
            Thread.sleep(10);
        }
    }
}
