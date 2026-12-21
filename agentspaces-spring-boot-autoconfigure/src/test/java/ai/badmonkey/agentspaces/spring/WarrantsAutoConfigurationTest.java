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

package ai.badmonkey.agentspaces.spring;

import ai.badmonkey.agentspaces.agent.AgentSpaces;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.warrants.Posture;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.hlc.HlcTimestamp;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.node.GroupFounding;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.node.SignedGroupAdvertisement;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.space.warrants.GroupWarrants;
import ai.badmonkey.agentspaces.space.warrants.WarrantsAdmission;
import ai.badmonkey.agentspaces.space.warrants.WarrantsAuthorizer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The starter's warranted groups (srad/authorization.md §7.2, AZ-M-13, AZ-G-02, AZ-J-01 to J-03, J-08, D3): a group
 * founded from text is refused, a group with a signed founding gets its {@code warrants} space first, every space
 * judges by the warrants under the reused {@code AUTHORIZER} rule, the founder writes the first book with the
 * configured postures, a configured grant rides the joiner's hint, and a member without {@code wire.authz=1} is
 * refused.
 */
class WarrantsAutoConfigurationTest {

    private final AgentSpacesAutoConfiguration autoConfig = new AgentSpacesAutoConfiguration();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() {
        for (AutoCloseable closeable : closeables) {
            try {
                closeable.close();
            } catch (Exception ignored) {
                // best effort
            }
        }
    }

    private static int freePort() throws IOException {
        return ai.badmonkey.agentspaces.test.Ports.free();
    }

    private static AgentSpacesProperties properties(int port, List<String> seeds, boolean warrants) {
        AgentSpacesProperties properties = new AgentSpacesProperties();
        properties.setBind("127.0.0.1:" + port);
        properties.setTickMillis(100);
        properties.getTransport().getTls().setEnabled(false);
        AgentSpacesProperties.Group group = new AgentSpacesProperties.Group();
        group.setName("fleet");
        group.setFounding("warrants-test-v1");
        group.setSeeds(seeds);
        AgentSpacesProperties.SpaceDef jobs = new AgentSpacesProperties.SpaceDef();
        jobs.setName("jobs");
        jobs.setSettleWindowMillis(50);
        AgentSpacesProperties.SpaceDef ledger = new AgentSpacesProperties.SpaceDef();
        ledger.setName("ledger");
        ledger.setPosture("closed");
        group.setSpaces(List.of(jobs, ledger));
        if (warrants) {
            group.getAuthz().setMode("warrants");
        }
        properties.setGroups(List.of(group));
        return properties;
    }

    private record Wired(PeerIdentity identity, PeerNode node, AgentSpaces spaces, Authorizers authorizers) {
        AgentSpaces.GroupContext group() {
            return spaces.group("fleet");
        }
    }

    private Wired wire(AgentSpacesProperties properties, PeerIdentity identity) {
        PeerNode node = autoConfig.buildNode(properties, identity, List.of(), List.of(), List.of(), null);
        Authorizers authorizers = autoConfig.agentSpacesAuthorizers(properties, identity);
        AgentSpaces spaces = autoConfig.agentSpacesWithRegistry(properties, node, identity, authorizers,
                autoConfig.agentSpacesEmbedder(), java.time.InstantSource.system(),
                autoConfig.agentSpacesAgentIdentities(properties, identity, java.time.InstantSource.system()),
                null, List.of(), BootstrapChainFactory.defaults());
        AgentSpacesLifecycle lifecycle = autoConfig.agentSpacesLifecycle(properties, node, spaces, authorizers);
        closeables.add(lifecycle::stop);
        lifecycle.start();
        return new Wired(identity, node, spaces, authorizers);
    }

    private static String document(PeerIdentity founder) {
        SignedGroupAdvertisement founding = GroupFounding.found(founder, "warranted fleet",
                GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
                GroupAdvertisement.GossipParameters.defaults(), Instant.now(), Duration.ofDays(1));
        return Base64.getEncoder().encodeToString(CborCodec.defaultCodec().toBytes(founding));
    }

    private static AgentSpacesProperties withDocument(AgentSpacesProperties properties, String document) {
        properties.getGroups().getFirst().setFounding(null);
        properties.getGroups().getFirst().setFoundingDocument(document);
        return properties;
    }

    /** Waits on a condition with a ceiling, checking every 10 ms; returns whether it held. */
    private static boolean await(Duration ceiling, BooleanSupplier condition) {
        long end = System.nanoTime() + ceiling.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > end) {
                return false;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
        return true;
    }

    @Test
    void aGroupFoundedFromTextCannotBeWarranted() throws Exception {
        AgentSpacesProperties properties = properties(freePort(), List.of(), true);
        assertThatThrownBy(() -> wire(properties, PeerIdentity.generate()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("group 'fleet' sets authz.mode: warrants but is founded from a text")
                .hasMessageContaining("founding-document");
        assertThat(properties.getGroups().getFirst().getAuthz().warranted()).isTrue();
        properties.getGroups().getFirst().getAuthz().setMode("bylaws");
        assertThatThrownBy(() -> properties.getGroups().getFirst().getAuthz().warranted())
                .hasMessageContaining("warrants or legacy");
    }

    @Test
    void aWarrantedGroupJudgesEverySpaceByItsWarrants() throws Exception {
        PeerIdentity founder = PeerIdentity.generate();
        String document = document(founder);
        int founderPort = freePort();
        Wired f = wire(withDocument(properties(founderPort, List.of(), true), document), founder);

        AgentSpaces.GroupContext group = f.group();
        GroupWarrants warrants = group.warrants().orElseThrow();
        assertThat(group.space(WarrantRules.SPACE)).as("the warrants space is attached").isNotNull();
        assertThat(((ReplicatedSpace) group.space("jobs")).admissionRule()).isInstanceOf(WarrantsAdmission.class);
        assertThat(((ReplicatedSpace) group.space("jobs")).admission().name()).as("D3").isEqualTo("AUTHORIZER");
        assertThat(f.authorizers().forGroup("fleet")).isInstanceOf(WarrantsAuthorizer.class);
        assertThat(f.node().requiredMemberHints(group.runtime().id())).containsEntry(WarrantRules.AUTHZ_HINT, "1");
        // the founder wrote the first book: the default posture, and the ledger's own
        assertThat(warrants.book()).hasValueSatisfying(book -> {
            assertThat(book.version()).isEqualTo(1);
            assertThat(book.postureOf("jobs")).isEqualTo(Posture.GUARDED);
            assertThat(book.postureOf("ledger")).isEqualTo(Posture.CLOSED);
        });
        assertThat(warrants.officers()).containsExactly(WarrantRules.peerSubject(founder.peerId()));

        // a joiner carries a configured grant in its hint; a legacy-configured peer is refused (AZ-J-08)
        PeerIdentity joinerId = PeerIdentity.generate();
        RoleGrant grant = signed(founder, group.runtime().id(), WarrantRules.peerSubject(joinerId.peerId()),
                List.of("observer"));
        AgentSpacesProperties joinerProps = withDocument(properties(freePort(), List.of("127.0.0.1:" + founderPort), true),
                document);
        joinerProps.getGroups().getFirst().getAuthz().setGrant(WarrantRules.hint(List.of(grant)));
        Wired joiner = wire(joinerProps, joinerId);
        Wired legacy = wire(withDocument(properties(freePort(), List.of("127.0.0.1:" + founderPort), false), document),
                PeerIdentity.generate());
        assertThat(await(Duration.ofSeconds(20), () -> f.group().runtime().membership().member(joiner.node().peerId())
                .isPresent() && warrants.roles(joinerId.agent("app")).contains("observer")))
                .as("the joiner is admitted and its hinted grant counts at the founder").isTrue();
        assertThat(joiner.group().warrants().orElseThrow().publishedHint()).isNotNull();
        assertThat(await(Duration.ofSeconds(20), () -> joiner.group().warrants().orElseThrow().book().isPresent()))
                .as("the joiner reads the book on attach").isTrue();
        assertThat(f.group().runtime().membership().member(legacy.node().peerId()))
                .as("a member without wire.authz=1 is refused").isEmpty();
        assertThatThrownBy(() -> joiner.group().space("jobs").write(new Job("x"),
                ai.badmonkey.agentspaces.api.space.Lease.of(Duration.ofMinutes(1))))
                .as("an observer writes nothing that counts")
                .hasMessageContaining("write jobs/Job#v1 own");

        // the seam from the starter to the index (authorization audit 2026-12-10): the group's authorizer, as wired, answers
        // privileged questions from the book, not from membership, so a cut WarrantsAuthorizer fails here, not only in a unit test
        ai.badmonkey.agentspaces.api.spi.Authorizer wired = f.authorizers().forGroup("fleet");
        assertThat(wired.permits(founder.agent("app"), ai.badmonkey.agentspaces.api.spi.Authorizer.Operation.SPACE_READ, "ledger")).as("the founder reads the closed ledger").isTrue();
        assertThat(wired.permits(joinerId.agent("app"), ai.badmonkey.agentspaces.api.spi.Authorizer.Operation.SPACE_READ, "ledger"))
                .as("an observer member does not read the closed ledger").isFalse();
        assertThat(wired.permits(joinerId.agent("app"), ai.badmonkey.agentspaces.api.spi.Authorizer.Operation.SPACE_WRITE, "jobs")).as("nor write jobs").isFalse();
        assertThat(wired.permits(joinerId.peerId(), ai.badmonkey.agentspaces.api.spi.Authorizer.Operation.KEY_HOLDER, "ledger"))
                .as("nor hold the closed ledger's key").isFalse();
    }

    @Test
    void aSpaceOfAWarrantedGroupCannotSetAnotherAdmission() throws Exception {
        PeerIdentity founder = PeerIdentity.generate();
        AgentSpacesProperties properties = withDocument(properties(freePort(), List.of(), true), document(founder));
        properties.getGroups().getFirst().getSpaces().getFirst().setAdmission("allowlist");
        properties.getGroups().getFirst().getSpaces().getFirst().setAllowedAgents(List.of(founder.agent("app").encoded()));
        assertThatThrownBy(() -> wire(properties, founder))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("space 'jobs' sets admission: allowlist in a warranted group");
    }

    /**
     * MF-5, task c2c9df40, option (b) (srad/authorization.md §10.33): the founder asks its {@link WarrantsSeed} for
     * the founding book's roles and grants before it builds the application spaces. So from the moment the closed
     * ledger space exists (the node already listens) a member's entry is judged with the seed's role in force; without
     * a seed the same entry is judged against book v1 with no roles and refused, as the FIT saw (no-grant, book v1).
     */
    @Test
    void aSeededFounderJudgesAMembersEntryByTheSeedFromItsFirstApplicationSpace() throws Exception {
        PeerIdentity member = PeerIdentity.generate();
        String memberSubject = WarrantRules.peerSubject(member.peerId());
        WarrantsSeed seed = (name, group) -> java.util.Optional.of(WarrantsSeed.Founding.of(
                java.util.Map.of("keeper", new ai.badmonkey.agentspaces.api.warrants.RoleBook.CustomRole("Writes the ledger",
                        List.of(ai.badmonkey.agentspaces.api.warrants.Permission.parse("write ledger own")))),
                List.of(new WarrantsSeed.Grant(memberSubject, List.of("keeper"), null))));
        for (boolean seeded : List.of(false, true)) {
            PeerIdentity founder = PeerIdentity.generate();
            AgentSpacesProperties properties = withDocument(properties(freePort(), List.of(), true), document(founder));
            AgentSpacesAutoConfiguration config = new AgentSpacesAutoConfiguration();
            if (seeded) {
                config.warrantsSeeds(List.of(seed));
            }
            PeerNode node = config.buildNode(properties, founder, List.of(), List.of(), List.of(), null);
            Authorizers authorizers = config.agentSpacesAuthorizers(properties, founder);
            AgentSpaces spaces = config.agentSpacesWithRegistry(properties, node, founder, authorizers,
                    config.agentSpacesEmbedder(), java.time.InstantSource.system(),
                    config.agentSpacesAgentIdentities(properties, founder, java.time.InstantSource.system()),
                    null, List.of(), BootstrapChainFactory.defaults());
            AgentSpacesLifecycle lifecycle = config.agentSpacesLifecycle(properties, node, spaces, authorizers);
            closeables.add(lifecycle::stop);
            closeables.add(node);

            // the moment the application spaces exist, before anything else of the application runs
            ReplicatedSpace ledger = (ReplicatedSpace) spaces.group("fleet").space("ledger");
            long now = System.currentTimeMillis();
            assertThat(ledger.admissionRule().admits(member.agent("app"),
                    ai.badmonkey.agentspaces.space.replicated.SpaceAdmission.Scope.WRITE, now))
                    .as(seeded ? "with the seed the member's ledger entry is admitted" : "without it the entry is refused")
                    .isEqualTo(seeded);
            GroupWarrants warrants = spaces.group("fleet").warrants().orElseThrow();
            assertThat(warrants.book()).hasValueSatisfying(book -> {
                assertThat(book.version()).as("one founding book").isEqualTo(1);
                assertThat(book.postureOf("ledger")).as("the configured posture stays").isEqualTo(Posture.CLOSED);
                assertThat(book.roles().keySet()).isEqualTo(seeded ? java.util.Set.of("keeper") : java.util.Set.of());
            });
            assertThat(warrants.roles(member.agent("app")).contains("keeper")).isEqualTo(seeded);
            lifecycle.start();
        }
    }

    private static RoleGrant signed(PeerIdentity signer, ai.badmonkey.agentspaces.common.id.GroupId group, String subject,
                                    List<String> roles) {
        Instant now = Instant.now();
        RoleGrant unsigned = new RoleGrant(1, group, subject, roles, 1, 1,
                new HlcTimestamp(now.toEpochMilli(), 0, signer.peerId().value()), now,
                now.plus(WarrantRules.DEFAULT_GRANT_LIFETIME), signer.peerId(), signer.rawPublicKey(), null);
        return unsigned.withSig(signer.sign(unsigned.signingBytes()));
    }

    /** An application entry. */
    public record Job(String name) {
    }
}
