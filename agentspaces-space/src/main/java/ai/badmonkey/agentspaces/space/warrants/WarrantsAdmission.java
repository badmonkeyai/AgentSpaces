/*
 * Copyright 2026 Bad Monkey, Inc.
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

package ai.badmonkey.agentspaces.space.warrants;

import ai.badmonkey.agentspaces.api.ad.SpaceAdvertisement;
import ai.badmonkey.agentspaces.api.warrants.Permission;
import ai.badmonkey.agentspaces.api.warrants.Posture;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.space.replicated.SpaceAdmission;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * The admission of one space of a warranted group (srad/authorization.md D3, AZ-E-01 to E-03, E-07, E-08, E-14): the
 * reused {@code AUTHORIZER} rule, judged per entry from the group's {@link WarrantsIndex}. Every replica asks it for
 * every local write, take and completion and for every inbound record, claim, completion and renewal, and drops what
 * the writer had no right to write. A refusal is counted and logged ({@link Refusals}); it never strikes, because a
 * grant or a book may simply be late, except a forged book or grant in {@code warrants}, which can never count.
 *
 * <p>In the {@code warrants} space itself a book or grant is admitted when its signer is the writer's peer and has the
 * standing its rules need (the record is then offered to the index); any other kind, and every take, needs
 * {@code officer}; every member reads it.
 *
 * <p>Before the replica holds a counted book every other space is {@code closed} (D27): only the founder's entries are
 * admitted, and the rest are refused as {@code no-book} and judged again when the book arrives ({@link #onEvidenceChange}).
 *
 * <p>A refusal is acknowledged in the digest until the warrants move (D31, §10.8 item 4), not re-offered every round:
 * the replica's acknowledgement stops partners re-sending the entry, and is forgotten when the index moves, so the
 * entry comes back by anti-entropy and is judged on the new evidence. A newer book is never fetched by entry id; it
 * arrives by anti-entropy like any entry.
 */
public final class WarrantsAdmission implements SpaceAdmission {

    private final WarrantsIndex index;
    private final String space;
    private final boolean warrants;

    /**
     * The admission of one space.
     *
     * @param index the group's index
     * @param space the space's name
     */
    public WarrantsAdmission(WarrantsIndex index, String space) {
        this.index = Objects.requireNonNull(index, "index");
        this.space = Objects.requireNonNull(space, "space");
        this.warrants = WarrantRules.SPACE.equals(space);
    }

    /** The group's index this rule reads. */
    public WarrantsIndex index() {
        return index;
    }

    /** The space this rule judges. */
    public String space() {
        return space;
    }

    @Override
    public SpaceAdvertisement.Admission rule() {
        return SpaceAdvertisement.Admission.AUTHORIZER;
    }

    @Override
    public boolean judgesEntries() {
        return true;
    }

    /** The evidence is the group's warrants: a replica forgets its acknowledged refusals whenever they move (AZ-J-07, D31). */
    @Override
    public AutoCloseable onEvidenceChange(Runnable listener) {
        return index.onChange(listener);
    }

    /**
     * The coarse question: whether the agent may perform the scope on some entry of this space. An officer may; in
     * {@code warrants} anyone may offer a signed record (it is judged per record) and only an officer takes; elsewhere
     * the agent may when the posture gives it its own entries or a role gives it any.
     */
    @Override
    public boolean admits(AgentId agent, Scope scope, long nowMillis) {
        if (index.isOfficer(agent, nowMillis)) {
            return true;
        }
        if (warrants) {
            return scope == Scope.WRITE;
        }
        String verb = scope == Scope.TAKE ? Permission.TAKE : Permission.WRITE;
        return index.judge(agent, verb, space, null, true, Map.of(), nowMillis).permitted()
                || index.judge(agent, verb, space, null, false, Map.of(), nowMillis).permitted()
                || anyKind(agent, verb, nowMillis);
    }

    /** Whether some role of the agent names this space for the verb with a kind (the coarse check must not refuse it). */
    private boolean anyKind(AgentId agent, String verb, long nowMillis) {
        var book = index.book(nowMillis).orElse(null);
        if (book == null) {
            return false;
        }
        for (String role : index.roles(agent, nowMillis)) {
            RoleBook.CustomRole custom = book.roles().get(role);
            if (custom == null) {
                continue;
            }
            for (Permission p : custom.grants()) {
                if (!p.isOperation() && verb.equals(p.verb()) && WarrantsIndex.coversSpace(p, space)) {
                    return true;
                }
            }
        }
        return false;
    }

    @Override
    public boolean admitsEntry(AgentId agent, Scope scope, EntryFacts facts, long nowMillis) {
        Objects.requireNonNull(agent, "agent");
        Objects.requireNonNull(scope, "scope");
        if (facts == null) {
            return admits(agent, scope, nowMillis);
        }
        String verb = scope == Scope.TAKE ? Permission.TAKE : Permission.WRITE;
        if (warrants) {
            return admitsWarrants(agent, scope, verb, facts, nowMillis);
        }
        boolean own = scope == Scope.WRITE || facts.ownedBy(agent);
        WarrantsIndex.Decision decision = index.judge(agent, verb, space, facts.kind(), own, facts.tags(), nowMillis);
        if (!decision.permitted()) {
            index.refusals().refused(agent, space, verb, decision.reason(), decision.explain(), nowMillis);
            return false;
        }
        if (decision.officer() && scope == Scope.WRITE) {
            index.refusals().officerWrote(officerSubject(agent, nowMillis), nowMillis);
        }
        return true;
    }

    private boolean admitsWarrants(AgentId agent, Scope scope, String verb, EntryFacts facts, long nowMillis) {
        boolean recordKind = WarrantRules.BOOK_TYPE.equals(facts.kind()) || WarrantRules.GRANT_TYPE.equals(facts.kind());
        if (scope == Scope.WRITE && recordKind) {
            Object value = facts.value().get();
            WarrantsIndex.RecordVerdict verdict = index.judgeRecord(value, agent, nowMillis);
            if (!verdict.counts()) {
                index.refusals().refused(agent, space, verb, verdict.reason(), verdict.explain(), nowMillis);
                return false;
            }
            if (value instanceof RoleBook book) {
                index.offer(book, nowMillis);
            } else if (value instanceof RoleGrant grant) {
                index.offer(grant, nowMillis);
            }
            if (index.isOfficer(agent, nowMillis)) {
                index.refusals().officerWrote(officerSubject(agent, nowMillis), nowMillis);
            }
            return true;
        }
        if (index.isOfficer(agent, nowMillis)) {
            if (scope == Scope.WRITE) {
                index.refusals().officerWrote(officerSubject(agent, nowMillis), nowMillis);
            }
            return true;
        }
        index.refusals().refused(agent, space, verb, "posture", verb + " " + WarrantRules.SPACE
                + " needs officer: only books and grants from signers with standing are written there", nowMillis);
        return false;
    }

    /**
     * A forged book or grant in {@code warrants} (one that does not verify, names another group, or was written by a
     * peer other than its signer) can never count, so its refusal strikes, as a foreign {@code SpaceCredential} does
     * (AZ-M-06). Everything else this rule refuses is late evidence and does not.
     */
    @Override
    public boolean strikesOnRefusal(AgentId agent, EntryFacts facts, long nowMillis) {
        if (!warrants || facts == null) {
            return false;
        }
        boolean recordKind = WarrantRules.BOOK_TYPE.equals(facts.kind()) || WarrantRules.GRANT_TYPE.equals(facts.kind());
        return recordKind && index.judgeRecord(facts.value().get(), agent, nowMillis).strikes();
    }

    @Override
    public Optional<String> explain(AgentId agent, Scope scope, EntryFacts facts, long nowMillis) {
        String verb = scope == Scope.TAKE ? Permission.TAKE : Permission.WRITE;
        if (warrants) {
            if (facts != null && scope == Scope.WRITE) {
                return Optional.of(index.judgeRecord(facts.value().get(), agent, nowMillis).explain());
            }
            return Optional.of(verb + " " + WarrantRules.SPACE + " needs officer");
        }
        if (facts == null) {
            WarrantsIndex.Decision any = index.judge(agent, verb, space, null, false, Map.of(), nowMillis);
            WarrantsIndex.Decision own = index.judge(agent, verb, space, null, true, Map.of(), nowMillis);
            return Optional.of((own.permitted() ? any : own).explain());
        }
        boolean own = scope == Scope.WRITE || facts.ownedBy(agent);
        return Optional.of(index.judge(agent, verb, space, facts.kind(), own, facts.tags(), nowMillis).explain());
    }

    /** The read question (AZ-E-04, E-06): whether the agent may read this space now. */
    public boolean admitsRead(AgentId agent, long nowMillis) {
        if (warrants) {
            return true;
        }
        return index.judge(agent, Permission.READ, space, null, false, Map.of(), nowMillis).permitted();
    }

    /**
     * Read secrecy (SPEC §7.5a, D29, AZ-E-04): how this replica serves the space to a member, judged by this replica's
     * own counted book for both peers ({@link WarrantsIndex#peerReads}, {@link WarrantsIndex#peerWrites}). Only a
     * {@code closed} space is ever withheld; {@code warrants}, {@code guarded} and {@code open} spaces are served to
     * every member, as before.
     * <ul>
     * <li>both peers read: {@code FULL};</li>
     * <li>this peer reads, the member writes and does not read: {@code COLLECT} (the member is a drop box);</li>
     * <li>this peer writes and does not read, the member reads: {@code DELIVER} (this replica is the drop box);</li>
     * <li>anything else: {@code NONE}, both ways, so the two sides' digests never disagree over the space.</li>
     * </ul>
     */
    @Override
    public ai.badmonkey.agentspaces.peering.gossip.ReconcilableState.Serving serving(
            ai.badmonkey.agentspaces.common.id.PeerId self, ai.badmonkey.agentspaces.common.id.PeerId peer,
            long nowMillis) {
        var full = ai.badmonkey.agentspaces.peering.gossip.ReconcilableState.Serving.FULL;
        if (warrants || posture(nowMillis) != Posture.CLOSED) {
            return full;
        }
        boolean selfReads = index.peerReads(self, space, nowMillis);
        boolean peerReads = index.peerReads(peer, space, nowMillis);
        if (selfReads && peerReads) {
            return full;
        }
        if (selfReads && index.peerWrites(peer, space, nowMillis)) {
            return ai.badmonkey.agentspaces.peering.gossip.ReconcilableState.Serving.COLLECT;
        }
        if (peerReads && index.peerWrites(self, space, nowMillis)) {
            return ai.badmonkey.agentspaces.peering.gossip.ReconcilableState.Serving.DELIVER;
        }
        return ai.badmonkey.agentspaces.peering.gossip.ReconcilableState.Serving.NONE;
    }

    /**
     * D29h: an agent reads every entry of the space when the space is not {@code closed}, when it is an officer, or
     * when a role of its subjects holds {@code read <space>} (or {@code read *}) without a kind. Before the book every
     * space is {@code closed} (D27), so only the founder's agents read.
     */
    @Override
    public boolean readsAll(AgentId agent, long nowMillis) {
        if (warrants || posture(nowMillis) != Posture.CLOSED) {
            return true;
        }
        return index.judge(agent, Permission.READ, space, null, false, Map.of(), nowMillis).permitted();
    }

    /**
     * D29h: an agent may read some entry when it reads all of them, or when a role of its subjects holds {@code read} or
     * {@code take} on the space for some kind (D29g per agent: an agent that may take sees what it may take). A refusal
     * is counted ({@link Refusals}) and logged as a write's is. The replica does not ask when the agent issued an entry
     * it holds (D44: the agent then reads its own entries).
     */
    @Override
    public boolean readsAny(AgentId agent, long nowMillis) {
        if (readsAll(agent, nowMillis) || anyKind(agent, Permission.READ, nowMillis)
                || anyKind(agent, Permission.TAKE, nowMillis)) {
            return true;
        }
        WarrantsIndex.Decision decision = index.judge(agent, Permission.READ, space, null, false, Map.of(), nowMillis);
        index.refusals().refused(agent, space, Permission.READ, decision.reason(), decision.explain(), nowMillis);
        return false;
    }

    /**
     * D29h, per entry: the agent may read the entry when a permission of its roles covers reading its kind, or taking
     * it (its own, or any). D44: an agent always reads the entries it issued itself, whatever its read rights; it sees
     * its own copy as its replica holds it, and learns nothing more of what became of it (D29i).
     */
    @Override
    public boolean admitsRead(AgentId agent, EntryFacts facts, long nowMillis) {
        boolean own = facts != null && facts.ownedBy(agent);
        if (own || readsAll(agent, nowMillis)) {
            return true;
        }
        String kind = facts == null ? null : facts.kind();
        return index.judge(agent, Permission.READ, space, kind, false, Map.of(), nowMillis).permitted()
                || index.judge(agent, Permission.TAKE, space, kind, own, Map.of(), nowMillis).permitted();
    }

    @Override
    public Optional<String> explainRead(AgentId agent, long nowMillis) {
        return Optional.of(index.judge(agent, Permission.READ, space, null, false, Map.of(), nowMillis).explain());
    }

    /** D29b: a replica of a {@code closed} space whose peer may write into it and may not read it. */
    @Override
    public boolean dropBox(ai.badmonkey.agentspaces.common.id.PeerId self, long nowMillis) {
        return !warrants && posture(nowMillis) == Posture.CLOSED && !index.peerReads(self, space, nowMillis)
                && index.peerWrites(self, space, nowMillis);
    }

    /**
     * AZ-E-04: a peer that may neither read nor write a {@code closed} space under a counted book attaches no replica of
     * it. Before the book counts (D27) the answer waits: the space is built, and holders serve it nothing until their
     * books say this peer reads it.
     */
    @Override
    public Optional<String> refusesAttach(ai.badmonkey.agentspaces.common.id.PeerId self, long nowMillis) {
        if (warrants || index.book(nowMillis).isEmpty() || posture(nowMillis) != Posture.CLOSED
                || index.peerReads(self, space, nowMillis) || index.peerWrites(self, space, nowMillis)) {
            return Optional.empty();
        }
        index.refusals().refused(new AgentId(self, WarrantsIndex.PEER_ASKS), space, Permission.READ, "no-read",
                "attach " + space + " needs read " + space + ": the space is closed (SPEC §7.5a, AZ-E-04)", nowMillis);
        return Optional.of("cannot attach the closed space '" + space + "': peer " + self.display()
                + " holds no read on it (SPEC §7.5a, AZ-E-04); a steward or an officer may grant read " + space
                + ", or write " + space + " to use it as a drop box");
    }

    /** This space's posture under the counted book; {@code closed} before any book counts (D27). */
    public Posture posture(long nowMillis) {
        if (warrants) {
            return Posture.GUARDED;
        }
        return WarrantsIndex.postureOf(index.book(nowMillis).orElse(null), space);
    }

    private String officerSubject(AgentId agent, long nowMillis) {
        String agentSubject = WarrantRules.agentSubject(agent);
        return !agent.peer().equals(index.founder()) && index.officers(nowMillis).contains(agentSubject)
                ? agentSubject : WarrantRules.peerSubject(agent.peer());
    }

    @Override
    public String toString() {
        return "WARRANTS[" + space + "]";
    }
}
