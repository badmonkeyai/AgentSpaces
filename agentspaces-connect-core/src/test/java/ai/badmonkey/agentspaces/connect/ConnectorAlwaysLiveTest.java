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
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocation;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocationResult;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataQuery;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * An asset whose card declares a freshness of zero or less ({@code PT0S}, which the platform shows as live) is always
 * live: its successful invocation results reach the caller under a short lease, and each of its queries reads the
 * source. The window became the result lease, which {@link Lease#of} refuses, so the caller of an invocation timed out
 * and a query failed with "lease duration must be positive" (2026-12-31). A malformed window still falls back to the
 * connector's default. No sleeps: each wait is a read's own timeout or a semaphore's.
 */
@Timeout(60)
class ConnectorAlwaysLiveTest {

    private static final Duration DEFAULT_FRESHNESS = Duration.ofMinutes(10);
    private static final Duration WAIT = Duration.ofSeconds(15);
    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zConnectAlwaysLive");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zConnectAlwaysLive",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "connect-always-live",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private PeerNode node;
    private ConnectorRuntime connector;
    private LocalSpace data;

    /** A clock asset whose card declares the given freshness; each read of the source releases a permit. */
    private static final class Clock implements AssetProvider {
        private final String freshness;
        private final AtomicInteger reads = new AtomicInteger();
        private final Semaphore read = new Semaphore(0);

        Clock(String freshness) {
            this.freshness = freshness;
        }

        @Override
        public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
            return List.of(new AssetCard("aspace://" + group.value() + "/asset/clock", issuer, group, now,
                    Duration.ofMinutes(15), "clock", "workers://ops/do/Clock", "The time now",
                    "com.example.Tick#v1", freshness, Map.of(),
                    Map.of("mode", "read-only,invoke", "query", "aspace:cap/data-query",
                            "invoke", AssetInvocations.CAPABILITY, "invoke-ops", "ping")));
        }

        @Override
        public QueryResult query(String asset, Map<String, String> parameters) {
            int n = reads.incrementAndGet();
            read.release();
            return QueryResult.of(List.of(Map.of("read", String.valueOf(n))));
        }

        @Override
        public InvokeResult invoke(String asset, String operation, Map<String, String> params, String invocationId) {
            return InvokeResult.of(Map.of("pong", "yes"));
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

    private void start(Clock provider) {
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).build();
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, InstantSource.system()), codec,
                identity.peerId());
        data = LocalSpace.builder("data", identity.agent("connector")).build();
        connector = new ConnectorRuntime(data, discovery, identity, "clock-connector", provider, groupId,
                InstantSource.system(), DEFAULT_FRESHNESS);
        connector.start();
    }

    @ParameterizedTest
    @ValueSource(strings = {"PT0S", "-PT1M"})
    void anAlwaysLiveAssetsSuccessfulInvocationReachesTheCaller(String freshness) throws Exception {
        start(new Clock(freshness));
        AssetInvocation ping = AssetInvocation.of("clock", "ping", Map.of());
        long before = System.currentTimeMillis();
        data.write(ping, Lease.of(Duration.ofMinutes(5)));

        Space.Entry<AssetInvocationResult> got = resultOf(ping.invocationId());
        assertThat(got.value().ok()).isTrue();
        assertThat(got.value().result()).containsEntry("pong", "yes");
        assertThat(got.lease().expiresAtMillis())
                .as("kept for the short lease of an always-live result, not a window no lease can carry")
                .isGreaterThan(before)
                .isLessThanOrEqualTo(System.currentTimeMillis() + ConnectorRuntime.MIN_RESULT_LEASE.toMillis());
    }

    @ParameterizedTest
    @ValueSource(strings = {"PT0S", "-PT1M"})
    void anAlwaysLiveAssetsQueriesAnswerAndEachReadsTheSource(String freshness) throws Exception {
        Clock clock = new Clock(freshness);
        start(clock);
        DataQueryClient client = new DataQueryClient(data, "reader");

        DataQueryClient.Fetched first = client.fetch("clock", Map.of("zone", "utc"), WAIT).orElseThrow();
        assertThat(first.result().error()).isNull();
        assertThat(first.result().rows()).containsExactly(Map.of("read", "1"));

        // the same query again, past the client's own check: the connector reads the source, not the first answer
        String hash = DataQueryEntries.canonicalHash("clock", Map.of("zone", "utc"));
        data.write(new DataQuery(hash, "clock", Map.of("zone", "utc"), "reader"), Lease.of(Duration.ofMinutes(1)));
        assertThat(clock.read.tryAcquire(2, WAIT.toSeconds(), TimeUnit.SECONDS))
                .as("both queries read the source").isTrue();
        assertThat(connector.servedFromSpace()).isZero();
    }

    @Test
    void aMalformedFreshnessFallsBackToTheDefault() throws Exception {
        start(new Clock("soon"));
        AssetInvocation ping = AssetInvocation.of("clock", "ping", Map.of());
        long before = System.currentTimeMillis();
        data.write(ping, Lease.of(Duration.ofMinutes(5)));

        Space.Entry<AssetInvocationResult> got = resultOf(ping.invocationId());
        assertThat(got.value().ok()).isTrue();
        assertThat(got.lease().expiresAtMillis())
                .as("leased for the connector's default window")
                .isGreaterThanOrEqualTo(before + DEFAULT_FRESHNESS.toMillis())
                .isLessThanOrEqualTo(System.currentTimeMillis() + DEFAULT_FRESHNESS.toMillis());
    }

    private Space.Entry<AssetInvocationResult> resultOf(String invocationId) throws InterruptedException {
        Template<AssetInvocationResult> template =
                Template.of(AssetInvocationResult.class).where("invocationId", eq(invocationId));
        data.read(template, WAIT).orElseThrow(() -> new AssertionError("no result for " + invocationId + " within " + WAIT));
        return data.readAllEntries(template, 1).getFirst();
    }
}
