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
package ai.badmonkey.agentspaces.space.replicated;

import ai.badmonkey.agentspaces.api.ad.SpaceAdvertisement;
import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.PeerId;

import java.util.Objects;
import java.util.Set;

/**
 * The space admission rule (SPEC §7.5, TECH-SPEC §7.10): whether an agent may
 * write, take, or complete in a space right now. A {@link ReplicatedSpace}
 * asks its rule on every local mutation and on every inbound record or claim,
 * after the signature has been verified, so a refusal is always attributable
 * to an authenticated agent.
 *
 * <p>Four rules ship. {@link #group()} admits every group member (the
 * default). {@link #allowlist(Set)} admits the listed AgentIDs; the list is
 * local configuration, so a remote refusal is misbehaviour and strikes.
 * {@link #credentials(PeerId, CredentialIndex)} admits the credential issuer
 * always and any other agent while a live {@link SpaceCredential} naming it
 * and the scope is present in the local replica; a refusal never strikes,
 * because the credential may simply not have arrived yet, and anti-entropy
 * re-offers the dropped delta on the next round. {@link #authorizer(Authorizer,
 * String)} defers to the fleet's {@link Authorizer} with
 * {@link Authorizer.Operation#SPACE_WRITE} or {@code SPACE_TAKE} in the scope
 * of the space name; an authorizer's evidence (an OIDC token) may also be
 * late, so a refusal does not strike either.
 */
public interface SpaceAdmission {

    /** What an agent is asking to do. A completion requires {@link #TAKE}. */
    enum Scope { WRITE, TAKE }

    /**
     * Whether the agent may perform the scope now.
     *
     * @param agent     the authenticated agent
     * @param scope     the operation: {@code WRITE} for a record, {@code TAKE}
     *                  for a claim or a completion
     * @param nowMillis the space clock, so leased evidence can be judged live
     * @return whether the agent is admitted
     */
    boolean admits(AgentId agent, Scope scope, long nowMillis);

    /**
     * The rule this admission implements, carried in the space's
     * {@link SpaceAdvertisement} so members learn how the space admits before
     * attaching.
     *
     * @return the advertised rule
     */
    SpaceAdvertisement.Admission rule();

    /**
     * Whether a remote refusal is witnessed misbehaviour the replica should
     * report. {@code true} only when the rule rests on local configuration that
     * cannot be late (the allowlist); rules that rest on replicated or external
     * evidence drop the delta silently and let anti-entropy re-offer it.
     *
     * @return whether a refused remote record or claim strikes its author
     */
    default boolean strikesOnRefusal() {
        return false;
    }

    /**
     * Whether a remote refusal of this entry is witnessed misbehaviour (srad/authorization.md AZ-M-06): a rule whose
     * evidence may be late answers per entry, so a refusal that can never turn into an admission (a forged record)
     * still strikes. The default is {@link #strikesOnRefusal()}.
     *
     * @param agent     the refused agent
     * @param facts     the entry, or null
     * @param nowMillis the space clock
     * @return whether the refusal strikes its author
     */
    default boolean strikesOnRefusal(AgentId agent, EntryFacts facts, long nowMillis) {
        return strikesOnRefusal();
    }

    /**
     * What a replica knows of the entry a transition touches (srad/authorization.md §6.2, AZ-E-02): its kind, its
     * writer, its tags, and its decoded value on demand.
     *
     * @param kind  the entry's schema name, as its record carries it
     * @param owner the agent that wrote the entry, or null when the replica does not hold its record yet (a claim
     *              that arrived before the record)
     * @param tags  the entry's tags, never null
     * @param value the entry's decoded value, read only when a rule needs it; may answer null (undecodable here)
     * @param actMillis the act's own time, the physical part of its stamp (a merged record's {@code issued}, a merged
     *              claim's {@code stamp}), or 0 for an act this replica judges as it happens (srad/authorization.md
     *              D65: a grant that names roles counts for an act it was live at)
     */
    record EntryFacts(String kind, AgentId owner, java.util.Map<String, String> tags,
                      java.util.function.Supplier<Object> value, long actMillis) {
        public EntryFacts {
            tags = tags == null ? java.util.Map.of() : tags;
            value = value == null ? () -> null : value;
            actMillis = Math.max(0, actMillis);
        }

        /** The facts of an act judged as it happens: no stamp of its own. */
        public EntryFacts(String kind, AgentId owner, java.util.Map<String, String> tags,
                          java.util.function.Supplier<Object> value) {
            this(kind, owner, tags, value, 0);
        }

        /** These facts for an act stamped at {@code millis} (D65). */
        public EntryFacts at(long millis) {
            return new EntryFacts(kind, owner, tags, value, millis);
        }

        /** Whether the acting agent wrote the entry; an unknown writer counts as another's. */
        public boolean ownedBy(AgentId agent) {
            return owner != null && owner.equals(agent);
        }
    }

    /**
     * Whether the agent may perform the scope on one entry now (srad/authorization.md AZ-E-02): the judgement by kind,
     * own or any entries, and tags, which a rule that judges entries ({@link #judgesEntries()}) overrides. The default
     * is {@link #admits(AgentId, Scope, long)}, so the four shipped rules are unchanged.
     *
     * @param agent     the authenticated agent
     * @param scope     {@code WRITE} for a record or a renewal, {@code TAKE} for a claim or a completion
     * @param facts     the entry the transition touches
     * @param nowMillis the space clock
     * @return whether the agent is admitted for this entry
     */
    default boolean admitsEntry(AgentId agent, Scope scope, EntryFacts facts, long nowMillis) {
        return admits(agent, scope, nowMillis);
    }

    /**
     * Whether this rule judges each entry ({@link #admitsEntry}) from local state alone. A replica asks such a rule per
     * entry, under its own lock, and never asks it ahead of a batch; {@link #admits(AgentId, Scope, long)} is then
     * only the coarse question "may the agent do this to some entry here". False for the four shipped rules.
     *
     * @return whether the replica must ask {@link #admitsEntry} per entry
     */
    default boolean judgesEntries() {
        return false;
    }

    /**
     * Registers a listener told whenever the evidence this rule judges by moves (srad/authorization.md AZ-J-07): a
     * replica then offers again what it refused on the old evidence. The listener must be quick and take no lock. The
     * default is a rule whose evidence never moves.
     *
     * @param listener the listener
     * @return closes the registration
     */
    default AutoCloseable onEvidenceChange(Runnable listener) {
        return () -> { };
    }

    /**
     * Read secrecy (SPEC §7.5a, srad/authorization.md D29, AZ-E-04): how this replica serves the space to a member,
     * judged by this replica's own evidence for both peers. The space answers the gossip bus with it on every path
     * (probes, openings, digests, pulls, fetches, the trie audit, rumors, announcements, graft answers, relays and the
     * payloads its entries reference). The default, and every rule but the warrants on a {@code closed} space, serves
     * everyone.
     *
     * @param self      this replica's peer
     * @param peer      the member
     * @param nowMillis the space clock
     * @return the serving
     */
    default ai.badmonkey.agentspaces.peering.gossip.ReconcilableState.Serving serving(PeerId self, PeerId peer,
                                                                                      long nowMillis) {
        return ai.badmonkey.agentspaces.peering.gossip.ReconcilableState.Serving.FULL;
    }

    /**
     * Local reads per agent (SPEC §7.5a, srad/authorization.md D29h): whether the agent may read every entry of the
     * space now, so a local read needs no per-entry judgement. The default, and every rule but the warrants on a
     * {@code closed} space, is yes.
     *
     * @param agent     the reading agent
     * @param nowMillis the space clock
     * @return whether it reads every entry
     */
    default boolean readsAll(AgentId agent, long nowMillis) {
        return true;
    }

    /**
     * Whether the agent may read some entry of the space now (D29h): when not, its {@code read} and {@code readAll} are
     * refused at once, and the rule counts the refusal. The replica asks only when it holds no entry the agent issued
     * itself (D44: an agent always reads its own entries). The default is yes.
     *
     * @param agent     the reading agent
     * @param nowMillis the space clock
     * @return whether it may read any entry
     */
    default boolean readsAny(AgentId agent, long nowMillis) {
        return true;
    }

    /**
     * Whether the agent may read one entry (D29h): asked only when {@link #readsAll} said no. A local read, a take's
     * candidates and the agent's notifications leave out the entries it may not read. A rule must admit the entries
     * the agent issued itself (D44).
     *
     * @param agent     the reading agent
     * @param facts     the entry
     * @param nowMillis the space clock
     * @return whether it may read the entry
     */
    default boolean admitsRead(AgentId agent, EntryFacts facts, long nowMillis) {
        return true;
    }

    /**
     * Why the agent may not read the space, in words a refused reader can act on (D29h); empty when the rule has nothing
     * to add.
     *
     * @param agent     the reading agent
     * @param nowMillis the space clock
     * @return the explanation, or empty
     */
    default java.util.Optional<String> explainRead(AgentId agent, long nowMillis) {
        return java.util.Optional.empty();
    }

    /**
     * Whether this replica is a drop box (D29b): its peer may write its own entries into the space and may not read
     * it, so it keeps its own entries only, pushes them to readers and offers in its digest only those no reader has
     * acknowledged yet. The default is never.
     *
     * @param self      this replica's peer
     * @param nowMillis the space clock
     * @return whether it is a drop box now
     */
    default boolean dropBox(PeerId self, long nowMillis) {
        return false;
    }

    /**
     * Why this peer may not attach the space now (AZ-E-04), or empty: a replica of a {@code closed} space is built only
     * for a peer that may read it or write into it. The default never refuses.
     *
     * @param self      this replica's peer
     * @param nowMillis the space clock
     * @return the refusal in words, or empty
     */
    default java.util.Optional<String> refusesAttach(PeerId self, long nowMillis) {
        return java.util.Optional.empty();
    }

    /**
     * Why the agent may not perform the scope on the entry, in words a refused writer can act on (AZ-E-01): the
     * missing permission and the roles that hold it. Empty when the rule has nothing to add to its name.
     *
     * @param agent     the agent
     * @param scope     the scope
     * @param facts     the entry, or null for the coarse question
     * @param nowMillis the space clock
     * @return the explanation, or empty
     */
    default java.util.Optional<String> explain(AgentId agent, Scope scope, EntryFacts facts, long nowMillis) {
        return java.util.Optional.empty();
    }

    /** Every group member may write, take, and complete: today's {@code GROUP}. */
    static SpaceAdmission group() {
        return GroupAdmission.INSTANCE;
    }

    /**
     * Only the listed agents may write, take, and complete: today's
     * {@code ALLOWLIST}. A refusal strikes, since the list is local.
     *
     * @param agents the admitted agents
     * @return the rule
     */
    static SpaceAdmission allowlist(Set<AgentId> agents) {
        return new AllowlistAdmission(Set.copyOf(Objects.requireNonNull(agents, "agents")));
    }

    /**
     * Credential-based admission: the issuer is always admitted, and any other
     * agent is admitted for a scope while the index holds a live
     * {@link SpaceCredential} for it. The space maintains the index from its
     * own replicated state; pass a fresh {@link CredentialIndex} per space.
     *
     * @param issuer the peer whose signed credential entries the space honours
     * @param index  the index the space maintains and this rule reads
     * @return the rule
     */
    static SpaceAdmission credentials(PeerId issuer, CredentialIndex index) {
        return new CredentialAdmission(Objects.requireNonNull(issuer, "issuer"),
                Objects.requireNonNull(index, "index"));
    }

    /**
     * Authorizer-based admission: the agent's peer must be permitted
     * {@link Authorizer.Operation#SPACE_WRITE} or {@code SPACE_TAKE} in the
     * scope of the space name.
     *
     * @param authorizer the fleet's authorizer
     * @param spaceName  the space name, passed as the operation's scope
     * @return the rule
     */
    static SpaceAdmission authorizer(Authorizer authorizer, String spaceName) {
        return new AuthorizerAdmission(Objects.requireNonNull(authorizer, "authorizer"),
                Objects.requireNonNull(spaceName, "spaceName"));
    }

    /** {@code GROUP}: everyone. */
    final class GroupAdmission implements SpaceAdmission {
        static final GroupAdmission INSTANCE = new GroupAdmission();

        private GroupAdmission() {
        }

        @Override
        public boolean admits(AgentId agent, Scope scope, long nowMillis) {
            return true;
        }

        @Override
        public SpaceAdvertisement.Admission rule() {
            return SpaceAdvertisement.Admission.GROUP;
        }

        @Override
        public String toString() {
            return "GROUP";
        }
    }

    /** {@code ALLOWLIST}: the listed agents, and a refusal strikes. */
    final class AllowlistAdmission implements SpaceAdmission {
        private final Set<AgentId> agents;

        private AllowlistAdmission(Set<AgentId> agents) {
            this.agents = agents;
        }

        /** The admitted agents. */
        public Set<AgentId> agents() {
            return agents;
        }

        @Override
        public boolean admits(AgentId agent, Scope scope, long nowMillis) {
            return agents.contains(agent);
        }

        @Override
        public SpaceAdvertisement.Admission rule() {
            return SpaceAdvertisement.Admission.ALLOWLIST;
        }

        @Override
        public boolean strikesOnRefusal() {
            return true;
        }

        @Override
        public String toString() {
            return "ALLOWLIST" + agents;
        }
    }

    /** {@code CREDENTIAL}: the issuer, plus holders of a live credential. */
    final class CredentialAdmission implements SpaceAdmission {
        private final PeerId issuer;
        private final CredentialIndex index;

        private CredentialAdmission(PeerId issuer, CredentialIndex index) {
            this.issuer = issuer;
            this.index = index;
        }

        /** The peer whose credential entries the space honours. */
        public PeerId issuer() {
            return issuer;
        }

        /** The index the space maintains from its credential entries. */
        public CredentialIndex index() {
            return index;
        }

        @Override
        public boolean admits(AgentId agent, Scope scope, long nowMillis) {
            return issuer.equals(agent.peer()) || index.admits(agent, scope, nowMillis);
        }

        @Override
        public SpaceAdvertisement.Admission rule() {
            return SpaceAdvertisement.Admission.CREDENTIAL;
        }

        @Override
        public String toString() {
            return "CREDENTIAL[issuer=" + issuer.display() + "]";
        }
    }

    /** {@code AUTHORIZER}: one {@code permits} question per scope. */
    final class AuthorizerAdmission implements SpaceAdmission {
        private final Authorizer authorizer;
        private final String spaceName;

        private AuthorizerAdmission(Authorizer authorizer, String spaceName) {
            this.authorizer = authorizer;
            this.spaceName = spaceName;
        }

        @Override
        public boolean admits(AgentId agent, Scope scope, long nowMillis) {
            Authorizer.Operation operation = scope == Scope.TAKE
                    ? Authorizer.Operation.SPACE_TAKE : Authorizer.Operation.SPACE_WRITE;
            return authorizer.permits(agent.peer(), operation, spaceName);
        }

        @Override
        public SpaceAdvertisement.Admission rule() {
            return SpaceAdvertisement.Admission.AUTHORIZER;
        }

        @Override
        public String toString() {
            return "AUTHORIZER[" + spaceName + "]";
        }
    }
}
