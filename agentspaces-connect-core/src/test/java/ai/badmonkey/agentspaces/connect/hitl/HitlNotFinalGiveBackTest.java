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

package ai.badmonkey.agentspaces.connect.hitl;

import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement.MembershipPolicy;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.AssetInvocations;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocation;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocationResult;
import ai.badmonkey.agentspaces.connect.AssetProvider;
import ai.badmonkey.agentspaces.connect.ConnectorRuntime;
import ai.badmonkey.agentspaces.discovery.AdCache;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.measure.Measure;
import ai.badmonkey.agentspaces.measure.Wait;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.space.local.LocalSpace;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * An approval is given back when the provider's answer is not final (owner approved 2026-12-28). The feed resends an approved write under {@code <id>-approved}; a provider that
 * answers {@code unavailable} (a records replica still catching up) ran nothing, so the resend runs once it is ready.
 * A final answer, success or a final error, still uses the approval once. Each case was red before the fix.
 */
@Timeout(120)
class HitlNotFinalGiveBackTest {

    private static final Instant NOW = Instant.parse("2026-12-28T12:00:00Z");

    private final PeerIdentity deskPeer = PeerIdentity.generate();
    private final LocalSpace deskSpace = LocalSpace.builder("approvals", deskPeer.agent("desk")).build();
    private final InstantSource clock = () -> NOW;
    private final AssetCard desk = HitlTest.desk(deskPeer.peerId(), "finance-approvals", Map.of());
    private final Map<String, String> args = Map.of("order", "o-7");

    /** The desk's approving decision on an ask for the refund, unticketed (a desk read through its issuer's results). */
    private String approve() {
        AssetInvocation ask = HitlClient.ask(desk, new HitlClient.Ask("orders#refund", Hitl.argumentsOf(args), "Refund o-7?", "",
                "agent", "", Duration.ofHours(1), ""));
        Map<String, String> result = new LinkedHashMap<>(Map.of(Hitl.VERDICT, Hitl.APPROVED, Hitl.BY, "person:ana",
                Hitl.PROOF, "oidc:https://idp", Hitl.ARGS_HASH, ask.params().get(Hitl.ARGS_HASH), Hitl.DECIDED_AT, NOW.toString(),
                Hitl.VALID_UNTIL, NOW.plusSeconds(3600).toString()));
        deskSpace.write(new AssetInvocationResult(1, ask.invocationId(), desk.asset(), "ask", true, result, null),
                Lease.of(Duration.ofHours(1)));
        return ask.invocationId();
    }

    private ApprovalGate gate() {
        return new ApprovalGate(() -> List.of(desk), () -> MembershipPolicy.INVITE, HitlClient.Trust.openCore(),
                ApprovalGate.reader(card -> deskSpace), clock);
    }

    private AssetInvocation call(String approval, String invocationId) {
        Map<String, String> params = new HashMap<>(args);
        params.put(ApprovalGate.PARAM, approval);
        return new AssetInvocation(AssetInvocations.VERSION, "orders", "refund", params, invocationId);
    }

    @Test
    void aResendAfterUnavailableRunsOnTheSameApprovalAndLandsOnce() throws Exception {
        Orders orders = new Orders();
        try (Fleet fleet = new Fleet(1, orders, gate())) {
            AssetInvocation call = call(approve(), "refund-o-7-approved");
            LocalSpace data = fleet.data[0];

            data.write(call, Lease.of(Duration.ofMinutes(5)));
            AssetInvocationResult first = await(data, call.invocationId(), r -> true);
            assertThat(first.error()).isEqualTo("unavailable");
            assertThat(orders.landed.get()).isZero();

            orders.ready.set(true);
            data.write(call, Lease.of(Duration.ofMinutes(5)));
            AssetInvocationResult resent = await(data, call.invocationId(), r -> !"unavailable".equals(r.error()));
            assertThat(resent.ok()).as("the resend runs on the approval given back: %s", resent).isTrue();
            assertThat(orders.landed.get()).as("the write landed once").isEqualTo(1);
        }
    }

    @Test
    void aFinalAnswerStillUsesTheApprovalOnce() throws Exception {
        Orders orders = new Orders();
        orders.ready.set(true);
        Orders failing = new Orders();
        failing.finalError.set(true);
        for (Orders provider : List.of(orders, failing)) {
            try (Fleet fleet = new Fleet(1, provider, gate())) {
                String approval = approve();
                LocalSpace data = fleet.data[0];
                AssetInvocation call = call(approval, "refund-o-7-approved");
                data.write(call, Lease.of(Duration.ofMinutes(5)));
                AssetInvocationResult answer = await(data, call.invocationId(), r -> true);
                assertThat(answer.ok()).isEqualTo(!provider.finalError.get());

                AssetInvocation again = call(approval, "refund-o-7-again");
                data.write(again, Lease.of(Duration.ofMinutes(5)));
                AssetInvocationResult second = await(data, again.invocationId(), r -> true);
                assertThat(second.error()).as("a final answer used the approval up").isEqualTo("approval-used");
                assertThat(provider.calls.get()).as("the provider ran once").isEqualTo(1);
            }
        }
    }

    /**
     * Two resends race on one approval: the first is in flight while the provider is unavailable; the second, on a
     * second connector sharing the gate, is answered pending, runs nothing, and runs once the first gave the approval
     * back and the provider is ready. Latches order every step.
     */
    @Test
    void twoResendsRacingOnOneApprovalLandTheWriteOnce() throws Exception {
        Orders orders = new Orders();
        CountDownLatch release = new CountDownLatch(1);
        orders.hold = release;
        try (Fleet fleet = new Fleet(2, orders, gate())) {
            AssetInvocation call = call(approve(), "refund-o-7-approved");
            LocalSpace a = fleet.data[0];
            LocalSpace b = fleet.data[1];

            a.write(call, Lease.of(Duration.ofMinutes(5)));
            assertThat(orders.entered.await(30, TimeUnit.SECONDS)).as("the first resend reached the provider").isTrue();

            b.write(call, Lease.of(Duration.ofMinutes(5)));
            AssetInvocationResult racing = await(b, call.invocationId(), r -> true);
            assertThat(racing.error()).as("the racing resend while the approval is in flight: %s", racing)
                    .isEqualTo("approval-pending");
            assertThat(orders.calls.get()).isEqualTo(1);

            release.countDown();
            assertThat(await(a, call.invocationId(), r -> true).error()).isEqualTo("unavailable");

            orders.ready.set(true);
            b.write(call, Lease.of(Duration.ofMinutes(5)));
            AssetInvocationResult landed = await(b, call.invocationId(), r -> !"approval-pending".equals(r.error()));
            assertThat(landed.ok()).as("the racing resend runs on the approval given back: %s", landed).isTrue();

            a.write(call, Lease.of(Duration.ofMinutes(5)));
            AssetInvocationResult late = await(a, call.invocationId(), r -> !"unavailable".equals(r.error()));
            assertThat(late.error()).isEqualTo("approval-used");
            assertThat(orders.landed.get()).as("the write landed once").isEqualTo(1);
            assertThat(orders.calls.get()).isEqualTo(2);
        }
    }

    /** A ticketed approval this gate took and gave back stays held here: the resend runs without a second take. */
    @Test
    void aTicketTakenAndGivenBackServesTheResendHere() {
        AssetInvocation ask = HitlClient.ask(desk, new HitlClient.Ask("orders#refund", Hitl.argumentsOf(args), "Refund o-7?", "",
                "agent", "", Duration.ofHours(1), ""));
        Map<String, String> result = new LinkedHashMap<>(Map.of(Hitl.VERDICT, Hitl.APPROVED, Hitl.BY, "person:ana",
                Hitl.PROOF, "oidc:https://idp", Hitl.ARGS_HASH, ask.params().get(Hitl.ARGS_HASH), Hitl.DECIDED_AT, NOW.toString(),
                Hitl.VALID_UNTIL, NOW.plusSeconds(3600).toString(), Hitl.TICKET, "true"));
        AssetInvocationResult decided = new AssetInvocationResult(1, ask.invocationId(), desk.asset(), "ask", true, result, null);
        deskSpace.write(decided, Lease.of(Duration.ofHours(1)));
        HitlTickets.issue(deskSpace, Hitl.Decision.of(decided), clock);
        AssetCard orders = HitlTest.tool(PeerIdentity.generate().peerId(), Map.of("hitl.refund", "#finance-approvals"));
        ApprovalGate gate = new ApprovalGate(() -> List.of(desk, orders), () -> MembershipPolicy.INVITE, HitlClient.Trust.openCore(),
                card -> deskSpace, clock);
        AssetInvocation call = call(ask.invocationId(), "refund-o-7-approved");

        assertThat(gate.admit(orders, call)).isEmpty();
        assertThat(gate.admit(orders, call)).hasValueSatisfying(r -> assertThat(r).startsWith("approval-pending"));
        gate.settle(orders, call, false);
        assertThat(HitlTickets.present(deskSpace, deskPeer.peerId(), ask.invocationId(), ask.params().get(Hitl.ARGS_HASH)))
                .as("the ticket was taken once").isFalse();
        assertThat(gate.admit(orders, call)).as("given back: the resend runs on the ticket held here").isEmpty();
        gate.settle(orders, call, true);
        assertThat(gate.refusal(orders, call)).hasValueSatisfying(r -> assertThat(r).startsWith("approval-used"));
    }

    /** The first result for the id that matches; each step names the answer it waits for, so it never reads an earlier one. */
    private static AssetInvocationResult await(LocalSpace data, String invocationId, Predicate<AssetInvocationResult> which) {
        AssetInvocationResult[] found = new AssetInvocationResult[1];
        Template<AssetInvocationResult> results = Template.of(AssetInvocationResult.class).where("invocationId", eq(invocationId));
        // fm: (a) ceiling 30 s (policy); the condition is the connector's own answer, written in milliseconds
        Measure.await("connect.hitl.give-back", Duration.ofSeconds(30), () -> {
            for (AssetInvocationResult r : data.readAll(results, 16)) {
                if (which.test(r)) {
                    found[0] = r;
                    return true;
                }
            }
            return false;
        }, Wait.with().poll(Duration.ofMillis(10)));
        return found[0];
    }

    /** Connectors over their own data spaces, sharing one gate, as connectors of one host do. */
    private static final class Fleet implements AutoCloseable {
        final PeerNode node;
        final LocalSpace[] data;
        final ConnectorRuntime[] connectors;

        Fleet(int size, Orders orders, ApprovalGate gate) throws Exception {
            PeerIdentity identity = PeerIdentity.generate();
            GroupId groupId = GroupId.of("zGiveBack");
            GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zGiveBack", PeerIdentity.generate().peerId(), groupId,
                    Instant.EPOCH, Duration.ofDays(1), "give-back", MembershipPolicy.INVITE, ConflictStrategyType.LEASE_RACE,
                    GroupAdvertisement.GossipParameters.defaults());
            node = PeerNode.builder(identity).build();
            GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
            DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(CborCodec.defaultCodec(), InstantSource.system()),
                    CborCodec.defaultCodec(), identity.peerId());
            data = new LocalSpace[size];
            connectors = new ConnectorRuntime[size];
            for (int i = 0; i < size; i++) {
                data[i] = LocalSpace.builder("data-" + i, identity.agent("connector-" + i)).build();
                connectors[i] = new ConnectorRuntime(data[i], discovery, identity, "orders-" + i, orders, groupId,
                        InstantSource.system(), Duration.ofMinutes(1));
                connectors[i].approvalGate(gate);
                connectors[i].start();
            }
        }

        @Override
        public void close() throws Exception {
            for (ConnectorRuntime c : connectors) {
                c.close();
            }
            node.close();
        }
    }

    /**
     * Orders whose refund needs the finance desk's approval: unavailable until {@link #ready} (a records replica still
     * catching up), then it lands the write; or a final error. The first call may be held on {@link #hold}.
     */
    private static final class Orders implements AssetProvider {
        final AtomicBoolean ready = new AtomicBoolean();
        final AtomicBoolean finalError = new AtomicBoolean();
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger landed = new AtomicInteger();
        final CountDownLatch entered = new CountDownLatch(1);
        volatile CountDownLatch hold;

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
            calls.incrementAndGet();
            entered.countDown();
            CountDownLatch h = hold;
            if (h != null) {
                hold = null;
                try {
                    if (!h.await(60, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("never released");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (finalError.get()) {
                return InvokeResult.failed("bad-params", "check", "the order is closed");
            }
            if (!ready.get()) {
                return InvokeResult.failed("unavailable", "replica", "the records replica is still catching up; try again");
            }
            landed.incrementAndGet();
            return InvokeResult.of(Map.of("refunded", "yes"));
        }
    }
}
