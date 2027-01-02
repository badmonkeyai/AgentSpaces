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
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * OMS stability walk 2027-01-02 (task 8122c42f): on a replicated data space every guarded take of an invocation waits the
 * space's settle window (200 ms by default), and the runtime took one invocation at a time, so a connector answered about
 * 4.7 invocations a second however many it could run at once (f6a559fc's 8). The records provider serves every OMS set's
 * signed reads and writes through one connector; at the walk's load a delete queued behind the reads past the feed's 20 s
 * wait. The takes now run up to {@code invokeConcurrency} at once, so their settle windows overlap.
 */
@Timeout(60)
class ConnectorTakeThroughputTest {

    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zConnectTakeThroughput");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zConnectTakeThroughput",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "connect-take-throughput",
            GroupAdvertisement.MembershipPolicy.INVITE, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private PeerNode node;
    private ReplicatedSpace data;
    private ConnectorRuntime connector;

    @AfterEach
    void tearDown() {
        if (connector != null) {
            connector.close();
        }
        if (data != null) {
            data.close();
        }
        if (node != null) {
            node.close();
        }
    }

    @Test
    void aWriteIsAnsweredPromptlyBehindABurstOfReadsOnASettlingSpace() throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).build();
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, InstantSource.system()), codec, identity.peerId());
        data = ReplicatedSpace.builder(runtime, "data", identity, "connector").settleWindow(Duration.ofMillis(200)).build();
        node.startTicking(Duration.ofMillis(50));

        AssetProvider provider = new AssetProvider() {
            @Override
            public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
                return List.of(new AssetCard("aspace://" + group.value() + "/asset/items", issuer, group, now,
                        Duration.ofMinutes(15), "records.items", "workers://items/do/Items", "Items",
                        "com.example.Item#v1", "PT5M", Map.of("objects", "1"),
                        Map.of("mode", "read-only,invoke", "query", "aspace:cap/data-query",
                                "invoke", AssetInvocations.CAPABILITY, "invoke-ops", "read,delete",
                                "effects.read", "reads", "effects.delete", "writes")));
            }

            @Override
            public QueryResult query(String asset, Map<String, String> parameters) {
                return QueryResult.of(List.of());
            }

            @Override
            public InvokeResult invoke(String asset, String operation, Map<String, String> params, String invocationId) {
                return InvokeResult.of(Map.of("ok", "true"));   // answers at once, as the records provider does
            }
        };
        connector = new ConnectorRuntime(data, discovery, identity, "take-connector", provider, groupId,
                InstantSource.system(), Duration.ofMinutes(1));
        connector.start();

        // warm: the first invocation is answered
        AssetInvocation warm = AssetInvocation.of("records.items", "read", Map.of());
        data.write(warm, Lease.of(Duration.ofMinutes(5)));
        assertThat(resultOf(warm.invocationId(), Duration.ofSeconds(20)).ok()).isTrue();

        // 40 reads, the shell's signed reads, then a delete behind them
        List<AssetInvocation> reads = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            AssetInvocation read = AssetInvocation.of("records.items", "read", Map.of("where.key", "k-" + i));
            reads.add(read);
            data.write(read, Lease.of(Duration.ofMinutes(5)));
        }
        AssetInvocation delete = AssetInvocation.of("records.items", "delete", Map.of("key", "A-100"));
        long start = System.nanoTime();
        data.write(delete, Lease.of(Duration.ofMinutes(5)));
        assertThat(resultOf(delete.invocationId(), Duration.ofSeconds(30)).ok()).isTrue();
        Duration deleteWaited = Duration.ofNanos(System.nanoTime() - start);
        for (AssetInvocation read : reads) {
            assertThat(resultOf(read.invocationId(), Duration.ofSeconds(30)).ok()).isTrue();
        }
        Duration all = Duration.ofNanos(System.nanoTime() - start);
        System.out.println("take throughput: delete answered in " + deleteWaited.toMillis() + " ms, 41 invocations in " + all.toMillis() + " ms");
        // one take at a time costs a settle window each: 41 x 200 ms = 8.2 s; overlapped takes answer them in well under 4 s
        assertThat(all).as("41 invocations on a 200 ms settle window, answered in " + all.toMillis() + " ms").isLessThan(Duration.ofSeconds(4));
        assertThat(deleteWaited).as("the delete behind 40 reads").isLessThan(Duration.ofSeconds(4));
    }

    private AssetInvocationResult resultOf(String invocationId, Duration timeout) throws InterruptedException {
        return data.read(Template.of(AssetInvocationResult.class).where("invocationId", eq(invocationId)), timeout)
                .orElseThrow(() -> new AssertionError("no result for " + invocationId + " within " + timeout));
    }
}
