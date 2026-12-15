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
package ai.badmonkey.agentspaces.connect.schemas;

import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.connect.ConnectorRuntime;
import ai.badmonkey.agentspaces.connect.DataQueryClient;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;
import ai.badmonkey.agentspaces.connect.DataSpaces;
import ai.badmonkey.agentspaces.connect.SchemaCard;
import ai.badmonkey.agentspaces.connect.SchemaCards;
import ai.badmonkey.agentspaces.connect.SchemaForms;
import ai.badmonkey.agentspaces.discovery.AdCache;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.blocks.BlockExchange;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.test.SimNetwork;
import ai.badmonkey.agentspaces.test.TestClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The schema runtime a connector host runs (SchemaCards.Server in a ConnectorRuntime, srad/a2ui-remix.md §6.3.6 L1, L2),
 * over a simulated network: a card whose canonical form is Avro is published, a reader on another peer resolves it by a
 * {@code DataQuery} to its issuer and verifies it over the Avro Parsing Canonical Form, and asks a rendering of this module
 * (Parquet) through {@code format}, with no content swarm anywhere.
 */
class SchemaFormsOverTheSpaceTest {

    private static final GroupId GROUP = GroupId.of("zSchemaFormsSpace");

    private final TestClock clock = TestClock.create();
    private final SimNetwork network = new SimNetwork();
    private final List<PeerNode> nodes = new ArrayList<>();
    private final CborCodec codec = CborCodec.defaultCodec();
    private final GroupAdvertisement groupAd = new GroupAdvertisement("aspace://zSchemaFormsSpace",
            PeerIdentity.generate().peerId(), GROUP, Instant.EPOCH, Duration.ofDays(1), "schema-forms",
            GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
            GroupAdvertisement.GossipParameters.defaults());
    private ConnectorRuntime runtime;

    private record Wired(PeerIdentity identity, DiscoveryService discovery, ReplicatedSpace data) {
    }

    @AfterEach
    void tearDown() {
        if (runtime != null) {
            runtime.close();
        }
        nodes.forEach(PeerNode::close);
    }

    private Wired newPeer(String address, long seed, String... seedAddresses) throws IOException {
        PeerIdentity identity = PeerIdentity.generate();
        PeerNode node = PeerNode.builder(identity).clock(clock).randomSeed(seed).build();
        node.listen(network.register(address), address);
        List<PeerAdvertisement.Endpoint> seeds = new ArrayList<>();
        for (String s : seedAddresses) {
            seeds.add(new PeerAdvertisement.Endpoint("mem", s, 0));
        }
        GroupRuntime group = node.joinGroup(groupAd, GroupMembership.Config.defaults(), seeds);
        DiscoveryService discovery = new DiscoveryService(group, new AdCache(codec, clock), codec, identity.peerId());
        ReplicatedSpace data = DataSpaces.builder(group, DataSpaces.DEFAULT_NAME, identity, address,
                new BlockExchange(group, codec)).clock(clock).settleWindow(Duration.ZERO).build();
        nodes.add(node);
        return new Wired(identity, discovery, data);
    }

    private void tickAll(int rounds) {
        for (int i = 0; i < rounds; i++) {
            nodes.forEach(PeerNode::tick);
        }
    }

    @Test
    @Timeout(60)
    void aReaderResolvesAnAvroCardByQueryAndAsksAParquetRendering() throws Exception {
        Wired host = newPeer("host", 1);
        Wired reader = newPeer("reader", 2, "host");
        tickAll(4);
        SchemaCards.Schema avro = SchemaCards.Schema.of("Order", "urn:example:schema:Order", "1", SchemaCard.AVRO,
                Fixtures.text("order.avsc"), List.of("id"), "An order");
        runtime = new ConnectorRuntime(host.data(), host.discovery(), host.identity(), "orders-schemas",
                SchemaCards.Server.of(() -> List.of(avro), Duration.ofHours(1)), GROUP, clock, Duration.ofMinutes(1));
        runtime.start();
        tickAll(4);

        SchemaCards cards = new SchemaCards(reader.discovery(), SchemaCards.Fetcher.none(),
                SchemaCards.Querier.of(new DataQueryClient(reader.data(), "schema-reader"), Duration.ofSeconds(10)));
        SchemaRef ref = new SchemaRef("urn:example:schema:Order", "1", SchemaForms.digest(SchemaCard.AVRO, Fixtures.text("order.avsc")));
        SchemaCards.Resolved resolved = cards.resolve(ref).orElseThrow(() -> new AssertionError(String.valueOf(cards.findings())));
        assertThat(resolved.card().form()).isEqualTo(SchemaCard.AVRO);
        assertThat(resolved.card().card().issuer()).isEqualTo(host.identity().peerId());
        assertThat(resolved.checks()).isTrue();
        assertThat(resolved.schema()).containsEntry("title", "Order");
        AssetCard card = resolved.card().card();
        assertThat(card.access().get("renderings")).startsWith(SchemaCard.AVRO + "," + SchemaCard.CANONICAL).contains(SchemaCard.PARQUET);
        assertThat(cards.rendering(resolved, SchemaCard.PARQUET)).hasValueSatisfying(text -> assertThat(text)
                .startsWith("message Order {").contains("required binary amount (DECIMAL(9,2));"));
        assertThat(cards.findings()).isEmpty();
    }
}
