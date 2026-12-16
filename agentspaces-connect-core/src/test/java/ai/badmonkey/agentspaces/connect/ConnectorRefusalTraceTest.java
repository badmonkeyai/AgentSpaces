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
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocation;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocationResult;
import ai.badmonkey.agentspaces.connect.hitl.ApprovalGate;
import ai.badmonkey.agentspaces.connect.hitl.HitlClient;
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
import java.util.Optional;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * RMX-Q-MNT-03 for the connector runtime (the adversarial review of 2026-12-15, r3 S4): each refusal of the runtime, an
 * operation outside the card's {@code invoke-ops} and the source gate's {@code approval-required}, carries its rule and
 * its measured duration ({@code ms}) in the result, and its trace line names both. No sleeps: the test waits on the
 * result entry with a read's own timeout.
 */
@Timeout(60)
class ConnectorRefusalTraceTest {

    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupId groupId = GroupId.of("zConnectRefusals");
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zConnectRefusals",
            PeerIdentity.generate().peerId(), groupId, Instant.EPOCH, Duration.ofDays(1), "connect-refusals",
            GroupAdvertisement.MembershipPolicy.INVITE, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private PeerNode node;
    private ConnectorRuntime connector;

    /** Orders whose refund needs a desk's approval ({@code hitl.refund}). */
    private static final class Orders implements AssetProvider {
        @Override
        public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
            return List.of(new AssetCard("aspace://" + group.value() + "/asset/orders", issuer, group, now,
                    Duration.ofMinutes(15), "orders", "workers://shop/do/Orders", "Orders",
                    "com.example.Order#v1", "PT5M", Map.of("objects", "1"),
                    Map.of("mode", "read-only,invoke", "query", "aspace:cap/data-query",
                            "invoke", AssetInvocations.CAPABILITY, "invoke-ops", "refund",
                            "hitl.refund", "#finance-approvals", "consistency", "single-writer")));
        }

        @Override
        public QueryResult query(String asset, Map<String, String> parameters) {
            return QueryResult.of(List.of());
        }

        @Override
        public InvokeResult invoke(String asset, String operation, Map<String, String> params, String invocationId) {
            return InvokeResult.of(Map.of("refunded", "yes"));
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

    @Test
    void eachRefusalCarriesItsRuleAndMeasuredDuration() throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        node = PeerNode.builder(identity).build();
        GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
        DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(codec, InstantSource.system()), codec, identity.peerId());
        LocalSpace data = LocalSpace.builder("data", identity.agent("connector")).build();
        connector = new ConnectorRuntime(data, discovery, identity, "orders-connector", new Orders(), groupId,
                InstantSource.system(), Duration.ofMinutes(1));
        connector.approvalGate(new ApprovalGate(List::of, () -> GroupAdvertisement.MembershipPolicy.INVITE,
                HitlClient.Trust.openCore(), (desk, id) -> Optional.empty(), InstantSource.system()));
        connector.start();

        AssetInvocation explode = AssetInvocation.of("orders", "explode", Map.of());
        AssetInvocation refund = AssetInvocation.of("orders", "refund", Map.of("order", "o-7"));
        data.write(explode, Lease.of(Duration.ofMinutes(5)));
        data.write(refund, Lease.of(Duration.ofMinutes(5)));

        AssetInvocationResult unknown = resultOf(data, explode.invocationId());
        AssetInvocationResult unapproved = resultOf(data, refund.invocationId());
        assertThat(unknown.error()).isEqualTo("unknown-operation");
        assertThat(unknown.result()).containsEntry("rule", AssetInvocations.INVOKE_OPS);
        assertThat(unapproved.error()).isEqualTo("approval-required");
        assertThat(unapproved.result()).containsEntry("rule", ApprovalGate.KEY + "refund");
        for (AssetInvocationResult r : List.of(unknown, unapproved)) {
            assertThat(r.ok()).isFalse();
            assertThat(r.result()).containsKey(ConnectorRuntime.REFUSAL_MS);
            assertThat(Double.parseDouble(r.result().get(ConnectorRuntime.REFUSAL_MS))).isNotNegative();
        }
        assertThat(ConnectorRuntime.refusalTrace(unapproved))
                .isEqualTo("connector refused asset=orders op=refund invocation=" + refund.invocationId()
                        + " code=approval-required rule=hitl.refund ms=" + unapproved.result().get(ConnectorRuntime.REFUSAL_MS));
        assertThat(connector.refused()).isEqualTo(2);
    }

    private static AssetInvocationResult resultOf(LocalSpace data, String invocationId) throws InterruptedException {
        return data.read(Template.of(AssetInvocationResult.class).where("invocationId", eq(invocationId)), Duration.ofSeconds(30))
                .orElseThrow(() -> new AssertionError("no result for " + invocationId + " within 30 s"));
    }
}
