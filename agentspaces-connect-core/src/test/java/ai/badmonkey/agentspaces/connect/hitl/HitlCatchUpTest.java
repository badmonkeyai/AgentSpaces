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
import ai.badmonkey.agentspaces.api.space.EntryHandle;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.ReplicaState;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.SpaceListener;
import ai.badmonkey.agentspaces.api.space.Subscription;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.common.id.SpaceId;
import ai.badmonkey.agentspaces.connect.AssetInvocations;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocation;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocationResult;
import ai.badmonkey.agentspaces.connect.AssetProvider;
import ai.badmonkey.agentspaces.connect.ConnectorRuntime;
import ai.badmonkey.agentspaces.constraints.ApprovalBinding;
import ai.badmonkey.agentspaces.constraints.ApprovalVerifier;
import ai.badmonkey.agentspaces.constraints.ApprovalVerifier.Outcome;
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
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.badmonkey.agentspaces.api.space.Matchers.eq;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * srad/replica-caught-up.md §20: a desk's ticket missing from a replica that is still catching up is pending, not used.
 * The desk's space here is a forwarding space held {@code CATCHING_UP} by hand: the decision has reached it, the ticket
 * has not. When it turns caught up the ticket arrives with it, and the approval runs once; a second use is refused as
 * before. Each case was red with only its own guard reverted (§20.3).
 */
@Timeout(120)
class HitlCatchUpTest {

    public record Refund(String claimId, String order, long amount, String approval) {
    }

    private static final Instant NOW = Instant.parse("2026-12-17T12:00:00Z");

    private final PeerIdentity deskPeer = PeerIdentity.generate();
    private final CatchingUpDesk deskSpace = new CatchingUpDesk(LocalSpace.builder("approvals", deskPeer.agent("desk")).build());
    private final InstantSource clock = () -> NOW;

    /** A decision on the ask, ticketed, written by the desk's peer; the ticket is held back until the replica turns. */
    private Hitl.Decision decide(AssetCard desk, AssetInvocation ask) {
        Map<String, String> result = new LinkedHashMap<>(Map.of(Hitl.VERDICT, Hitl.APPROVED, Hitl.BY, "person:ana",
                Hitl.PROOF, "oidc:https://idp", Hitl.ARGS_HASH, ask.params().get(Hitl.ARGS_HASH), Hitl.DECIDED_AT, NOW.toString(),
                Hitl.VALID_UNTIL, NOW.plusSeconds(3600).toString(), Hitl.TICKET, "true"));
        AssetInvocationResult r = new AssetInvocationResult(1, ask.invocationId(), desk.asset(), "ask", true, result, null);
        deskSpace.inner.write(r, Lease.of(Duration.ofHours(1)));
        return Hitl.Decision.of(r);
    }

    /** The replica turns caught up, and the ticket that was on its way is here. */
    private void catchUp(Hitl.Decision approving) {
        HitlTickets.issue(deskSpace.inner, approving, clock);
        deskSpace.state = ReplicaState.CAUGHT_UP;
    }

    @Test
    void theRuleGatesVerifierAnswersPendingWhileTheDeskSpaceCatchesUpThenHonoursTheApprovalOnce() {
        AssetCard desk = HitlTest.desk(deskPeer.peerId(), "refund", Map.of());
        HitlApprovalVerifier v = new HitlApprovalVerifier(() -> List.of(desk), () -> MembershipPolicy.INVITE,
                HitlClient.Trust.openCore(), card -> deskSpace, clock, Duration.ofMillis(300));
        Refund draft = new Refund("c-1", "B-220", 180, "");
        String hash = ApprovalBinding.hashOf(draft, null);
        AssetInvocation ask = HitlClient.ask(desk, Hitl.boundAsk(draft, null, "Refund 180 EUR?", "model-desk", Duration.ofHours(1), "B-220"));
        Hitl.Decision approving = decide(desk, ask);
        String id = ask.invocationId();

        ApprovalVerifier.Result consuming = v.verify("#refund", id, hash, true);
        assertThat(consuming.outcome()).as("a valid approval on a replica still catching up is pending, not used")
                .isEqualTo(Outcome.PENDING);
        assertThat(consuming.reason()).contains("catching up");
        assertThat(v.verify("#refund", id, hash, false).outcome()).as("a dry check too").isEqualTo(Outcome.PENDING);

        catchUp(approving);
        assertThat(v.verify("#refund", id, hash, true).outcome()).as("caught up: honoured").isEqualTo(Outcome.ACCEPTED);
        assertThat(v.verify("#refund", id, hash, true).outcome()).as("once").isEqualTo(Outcome.USED);
        assertThat(v.verify("#refund", id, hash, false).outcome()).isEqualTo(Outcome.USED);
    }

    @Test
    void theSourceGateAnswersApprovalPendingWhileTheDeskSpaceCatchesUpThenRunsTheCallOnce() {
        AssetCard desk = HitlTest.desk(deskPeer.peerId(), "refund", Map.of());
        AssetCard orders = HitlTest.tool(PeerIdentity.generate().peerId(), Map.of("hitl.refund", "#refund"));
        Map<String, String> args = Map.of("order", "o-7", "amount", "250");
        AssetInvocation ask = HitlClient.ask(desk, new HitlClient.Ask("orders#refund", Hitl.argumentsOf(args), "Refund 250?", "",
                "agent", "", Duration.ofHours(1), ""));
        Hitl.Decision approving = decide(desk, ask);
        Map<String, String> withId = new HashMap<>(args);
        withId.put(ApprovalGate.PARAM, ask.invocationId());
        AssetInvocation call = AssetInvocation.of("orders", "refund", withId);
        ApprovalGate gate = new ApprovalGate(() -> List.of(desk, orders), () -> MembershipPolicy.INVITE, HitlClient.Trust.openCore(),
                card -> deskSpace, clock);

        assertThat(gate.refusal(orders, call)).hasValueSatisfying(r -> assertThat(r).startsWith("approval-pending").contains("catching up"));
        catchUp(approving);
        assertThat(gate.refusal(orders, call)).as("caught up: the call runs").isEmpty();
        // a second replica's gate, whose own memory never saw the call: the used ticket on a caught-up replica refuses it
        ApprovalGate replicaB = new ApprovalGate(() -> List.of(desk, orders), () -> MembershipPolicy.INVITE, HitlClient.Trust.openCore(),
                card -> deskSpace, clock);
        assertThat(replicaB.refusal(orders, call)).hasValueSatisfying(r -> assertThat(r).startsWith("approval-used"));
    }

    /**
     * How pending flows back: the connector answers {@code approval-pending}, and a retry under the same invocation id
     * (as the feed retries an approved write) is judged again, not answered from the connector's memory, so it runs
     * once the replica has caught up.
     */
    @Test
    void aConnectorRetryUnderTheSameIdRunsOnceTheDeskSpaceHasCaughtUp() throws Exception {
        PeerIdentity identity = PeerIdentity.generate();
        GroupId groupId = GroupId.of("zHitlCatchUp");
        GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zHitlCatchUp", PeerIdentity.generate().peerId(), groupId,
                Instant.EPOCH, Duration.ofDays(1), "hitl-catch-up", MembershipPolicy.INVITE, ConflictStrategyType.LEASE_RACE,
                GroupAdvertisement.GossipParameters.defaults());
        AssetCard desk = HitlTest.desk(deskPeer.peerId(), "finance-approvals", Map.of());
        Map<String, String> args = Map.of("order", "o-7");
        AssetInvocation ask = HitlClient.ask(desk, new HitlClient.Ask("orders#refund", Hitl.argumentsOf(args), "Refund o-7?", "",
                "agent", "", Duration.ofHours(1), ""));
        Hitl.Decision approving = decide(desk, ask);
        AtomicInteger runs = new AtomicInteger();
        try (PeerNode node = PeerNode.builder(identity).build()) {
            GroupRuntime runtime = node.joinGroup(groupAd, GroupMembership.Config.defaults(), List.of());
            DiscoveryService discovery = new DiscoveryService(runtime, new AdCache(CborCodec.defaultCodec(), InstantSource.system()),
                    CborCodec.defaultCodec(), identity.peerId());
            LocalSpace data = LocalSpace.builder("data", identity.agent("connector")).build();
            try (ConnectorRuntime connector = new ConnectorRuntime(data, discovery, identity, "orders-connector", new Orders(runs), groupId,
                    InstantSource.system(), Duration.ofMinutes(1))) {
                connector.approvalGate(new ApprovalGate(() -> List.of(desk), () -> MembershipPolicy.INVITE, HitlClient.Trust.openCore(),
                        card -> deskSpace, clock));
                connector.start();
                Map<String, String> params = new HashMap<>(args);
                params.put(ApprovalGate.PARAM, ask.invocationId());
                AssetInvocation call = new AssetInvocation(AssetInvocations.VERSION, "orders", "refund", params, "refund-o-7-approved");

                data.write(call, Lease.of(Duration.ofMinutes(5)));
                AssetInvocationResult pending = data.read(results(call.invocationId()), Duration.ofSeconds(30))
                        .orElseThrow(() -> new AssertionError("no answer within 30 s"));
                assertThat(pending.ok()).isFalse();
                assertThat(pending.error()).isEqualTo("approval-pending");
                assertThat(runs.get()).isZero();

                catchUp(approving);
                data.write(call, Lease.of(Duration.ofMinutes(5)));
                // fm: (a) ceiling 20 s (policy); the condition is the run's own answer; the retry is judged in milliseconds
                Measure.await("connect.hitl.pending-retry", Duration.ofSeconds(20),
                        () -> data.readAll(results(call.invocationId()), 8).stream().anyMatch(AssetInvocationResult::ok),
                        Wait.with().poll(Duration.ofMillis(10)).diagnostics(() -> "runs " + runs.get() + ", repeated " + connector.repeated()));
                assertThat(runs.get()).isEqualTo(1);

                data.write(call, Lease.of(Duration.ofMinutes(5)));
                // fm: (a) ceiling 20 s (policy); the condition is the connector answering the retry from its memory
                Measure.await("connect.hitl.ran-retry", Duration.ofSeconds(20), () -> connector.repeated() >= 1,
                        Wait.with().poll(Duration.ofMillis(10)));
                assertThat(runs.get()).as("the approval ran once").isEqualTo(1);
            }
        }
    }

    private static Template<AssetInvocationResult> results(String invocationId) {
        return Template.of(AssetInvocationResult.class).where("invocationId", eq(invocationId));
    }

    /** Orders whose refund needs the finance desk's approval, counting its runs. */
    private record Orders(AtomicInteger runs) implements AssetProvider {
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
            runs.incrementAndGet();
            return InvokeResult.of(Map.of("refunded", "yes"));
        }
    }

    /** A desk space on a replica held catching up by hand: everything goes to the local space behind it. */
    private static final class CatchingUpDesk implements Space {
        final LocalSpace inner;
        volatile ReplicaState state = ReplicaState.CATCHING_UP;

        CatchingUpDesk(LocalSpace inner) {
            this.inner = inner;
        }

        @Override public ReplicaState replicaState() { return state; }
        @Override public String name() { return inner.name(); }
        @Override public SpaceId id() { return inner.id(); }
        @Override public Optional<AgentId> writer() { return inner.writer(); }
        @Override public <T> EntryHandle write(T entry, Lease lease) { return inner.write(entry, lease); }
        @Override public <T> EntryHandle write(T entry, Lease lease, Map<String, String> tags) { return inner.write(entry, lease, tags); }
        @Override public <T> Optional<T> read(Template<T> template) { return inner.read(template); }
        @Override public <T> Optional<T> read(Template<T> template, Duration timeout) { return inner.read(template, timeout); }
        @Override public <T> List<T> readAll(Template<T> template, int limit) { return inner.readAll(template, limit); }
        @Override public <T> List<Issued<T>> readAllIssued(Template<T> template, int limit) { return inner.readAllIssued(template, limit); }
        @Override public <T> Optional<TakenEntry<T>> take(Template<T> template, Lease takeLease, Duration timeout) {
            return inner.take(template, takeLease, timeout);
        }
        @Override public void complete(TakenEntry<?> taken) { inner.complete(taken); }
        @Override public <R> EntryHandle complete(TakenEntry<?> taken, R result, Lease resultLease) {
            return inner.complete(taken, result, resultLease);
        }
        @Override public <T> Subscription notify(Template<T> template, SpaceListener<T> listener, Lease lease) {
            return inner.notify(template, listener, lease);
        }
    }
}
