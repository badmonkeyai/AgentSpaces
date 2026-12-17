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
import ai.badmonkey.agentspaces.constraints.ApprovalVerifier;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Collection;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The rule gate's {@link ApprovalVerifier} over desks of people (srad/springai-callback-updates.md SCU-A-01, A-02): it
 * resolves the unit's desk under the trust rule ({@link HitlClient#resolve}), reads the decision the desk's issuer wrote
 * for the approval, and accepts when it approves, its {@code argsHash} is the entry's, it is valid, and its single-use
 * {@link ApprovalTicket} is there; consuming takes that ticket. A decision with no ticket is refused: an approval a rule
 * depends on must run once across the fleet.
 */
public final class HitlApprovalVerifier implements ApprovalVerifier {

    private final Supplier<Collection<AssetCard>> cards;
    private final Supplier<GroupAdvertisement.MembershipPolicy> policy;
    private final HitlClient.Trust trust;
    private final Function<AssetCard, Space> spaceOf;
    private final InstantSource clock;
    private final Duration takeWait;

    /**
     * @param cards    the group's live AssetCards, the desks among them
     * @param policy   the group's membership policy, for the open-core trust rule
     * @param trust    the issuers trusted for {@code #name} desks; null for the open core's rule
     * @param spaceOf  the space a desk takes asks in, as this peer holds it ({@link Hitl#spaceOf}); null when not held
     * @param clock    the clock
     * @param takeWait how long a consuming check waits to take the ticket
     */
    public HitlApprovalVerifier(Supplier<Collection<AssetCard>> cards, Supplier<GroupAdvertisement.MembershipPolicy> policy,
                                HitlClient.Trust trust, Function<AssetCard, Space> spaceOf, InstantSource clock, Duration takeWait) {
        this.cards = Objects.requireNonNull(cards, "cards");
        this.policy = Objects.requireNonNull(policy, "policy");
        this.trust = trust == null ? HitlClient.Trust.openCore() : trust;
        this.spaceOf = Objects.requireNonNull(spaceOf, "spaceOf");
        this.clock = clock == null ? InstantSource.system() : clock;
        this.takeWait = takeWait == null ? Duration.ofSeconds(2) : takeWait;
    }

    @Override
    public Result verify(String desk, String approvalId, String argsHash, boolean consume) {
        HitlClient.Resolution r = HitlClient.resolve(desk, cards.get(), policy.get(), trust);
        if (!r.ok()) {
            return new Result(Outcome.REFUSED, "approval-desk: " + r.refusal());
        }
        Space space = spaceOf.apply(r.desk());
        if (space == null) {
            return new Result(Outcome.PENDING, "the space " + Hitl.spaceOf(r.desk()) + " of " + desk + " is not open on this peer");
        }
        Optional<Hitl.Decision> decision = HitlClient.decided(space, r.desk(), approvalId);
        if (decision.isEmpty()) {
            return new Result(Outcome.PENDING, desk + " has not decided " + approvalId);
        }
        return judge(desk, decision.get(), approvalId, argsHash, consume, space, r.desk().issuer(), clock, takeWait);
    }

    /**
     * What a decision proves for one entry, whoever decided it: it approves, binds to {@code argsHash}, is valid now and
     * has a single-use ticket, which a consuming check takes. Shared by desks (the desk's issuer decides) and roles (a
     * holder of the role decides, srad/springai-callback-updates.md SCU-R-09).
     *
     * @param approver   the desk or role, for the reasons
     * @param d          the decision
     * @param approvalId the approval
     * @param argsHash   the entry's hash
     * @param consume    whether to take the ticket
     * @param space      the space the decision and its ticket are in
     * @param decider    the peer whose decision and ticket count
     * @param clock      the clock
     * @param takeWait   how long a consuming check waits to take the ticket
     * @return the finding
     */
    static Result judge(String approver, Hitl.Decision d, String approvalId, String argsHash, boolean consume, Space space,
                        ai.badmonkey.agentspaces.common.id.PeerId decider, InstantSource clock, Duration takeWait) {
        if (!d.approves()) {
            return new Result(Outcome.REFUSED, approver + " decided " + d.verdict() + (d.reason().isEmpty() ? "" : " (" + d.reason() + ")"));
        }
        if (!d.argsHash().equals(argsHash)) {
            return new Result(Outcome.MISMATCH, "the approval " + approvalId + " was for another entry");
        }
        Instant now = clock.instant();
        if (d.validUntil() != null && !now.isBefore(d.validUntil())) {
            return new Result(Outcome.REFUSED, "the approval was valid until " + d.validUntil());
        }
        if (!d.ticketed()) {
            return new Result(Outcome.REFUSED, approver + " wrote no single-use ticket for " + approvalId
                    + "; an approval a rule depends on needs one (" + Hitl.TICKET + "=true and an ApprovalTicket)");
        }
        boolean ticket = consume
                ? HitlTickets.take(space, decider, approvalId, argsHash, takeWait)
                : HitlTickets.present(space, decider, approvalId, argsHash);
        if (!ticket) {
            // srad/replica-caught-up.md §20: a replica still catching up may not hold the ticket yet; a missing ticket
            // means used only once it has caught up, so a person's approval is not refused while it fills
            if (HitlTickets.mayStillArrive(space)) {
                return new Result(Outcome.PENDING, HitlTickets.notHereYet(space, approvalId));
            }
            return new Result(Outcome.USED, "the approval " + approvalId + " ran an entry already; one approval runs one entry");
        }
        return Result.ok();
    }
}
