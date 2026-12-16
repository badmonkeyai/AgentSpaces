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
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataResult;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.space.local.LocalSpace;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * T3 of the A2UI Remix adversarial review (2026-12-15): the schema-choosing {@code items} keeps the {@code results} gate.
 * A card that does not list {@code items} answers text rows only, and a provider that predates typed results drops a
 * query whose hash covers {@code accepts}; so the schema-choosing call asks such a card as the plain call does, for text
 * rows under the hash with no {@code accepts}, and never waits out its timeout for an answer that cannot come.
 */
class SchemaChoiceResultsGateTest {

    @Test
    void aCardThatListsNoItemsIsAskedForTextRowsUnderTheHashItsProviderAnswers() {
        PeerIdentity connector = PeerIdentity.generate();
        LocalSpace data = LocalSpace.builder("data", connector.agent("connector")).build();
        AssetCard textOnly = new AssetCard("aspace://x/asset/orders", connector.peerId(), GroupId.of("zGate"), Instant.now(), Duration.ofMinutes(10),
                "orders", "postgres://ops/orders", "Orders", "urn:example:schema:order@1", "PT5M", Map.of(),
                Map.of(DataCard.CONFORMS_TO, "urn:example:schema:order@1,urn:example:schema:order@2"));
        Map<String, String> params = Map.of("limit", "10");
        // the provider's answer, as a provider of text rows writes it: under the hash with no accepts
        String plainHash = DataQueryEntries.canonicalHash("orders", params, List.of());
        data.write(new DataResult(plainHash, "orders", List.of(Map.of("id", "1")), null, connector.peerId().value()), Lease.of(Duration.ofMinutes(5)), Map.of());

        DataQueryClient client = new DataQueryClient(data, "analyst");
        Optional<DataQueryClient.Fetched> fetched = client.items(textOnly, params, new SchemaRef("urn:example:schema:order", "2", ""), Duration.ofMillis(300));

        assertThat(fetched).as("the text rows its provider answers, not a wait for a hash it drops").isPresent();
        assertThat(fetched.get().result().rows()).containsExactly(Map.of("id", "1"));
        assertThat(fetched.get().result().schema()).as("text rows name no schema").isNull();
        assertThat(client.queriesSent()).as("answered from the shared result; no query under a forged-looking hash").isZero();
    }
}
