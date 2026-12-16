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
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.constraints.ApprovalVerifier;
import ai.badmonkey.agentspaces.constraints.ConstraintGate;
import ai.badmonkey.agentspaces.space.warrants.WarrantsIndex;

import java.time.Duration;
import java.time.InstantSource;
import java.util.Collection;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Installs a rule gate's approvers (srad/springai-callback-updates.md SCU-R-04 and §10.16): units that name a desk are
 * judged by that desk's signed decisions ({@link HitlApprovalVerifier}), and units that name a role by a role holder's
 * decision in the rules' space ({@link RoleApprovalVerifier}); the gate's roles come from the group's warrants, so a
 * peer that holds a unit's role performs its B itself. The Spring, Micronaut and LangChain4j runtimes install the same
 * thing through this one call.
 */
public final class RuleApprovers {

    private RuleApprovers() {
    }

    /**
     * @param gate     the gate
     * @param cards    the group's live AssetCards, the desks among them
     * @param policy   the group's membership policy, for the open-core trust rule
     * @param deskSpace the space a desk takes asks in, as this peer holds it; null when not held
     * @param warrants the group's warrants index, empty when the group has none (then no role is proven)
     * @param self     this peer
     * @param clock    the clock
     * @return the gate
     */
    public static ConstraintGate install(ConstraintGate gate, Supplier<Collection<AssetCard>> cards,
                                         Supplier<GroupAdvertisement.MembershipPolicy> policy,
                                         Function<AssetCard, Space> deskSpace, Supplier<Optional<WarrantsIndex>> warrants,
                                         PeerId self, InstantSource clock) {
        InstantSource c = clock == null ? InstantSource.system() : clock;
        Function<AgentId, Optional<Set<String>>> roles = agent -> warrants.get().map(index -> index.roles(agent, c.millis()));
        gate.roles(roles, new AgentId(self, WarrantsIndex.PEER_ASKS));
        gate.approvals(ApprovalVerifier.byApprover(
                new HitlApprovalVerifier(cards, policy, HitlClient.Trust.openCore(), deskSpace, c, Duration.ofSeconds(2)),
                new RoleApprovalVerifier(gate.space(), gate::rolesOf, c, Duration.ofSeconds(2))));
        return gate;
    }
}
