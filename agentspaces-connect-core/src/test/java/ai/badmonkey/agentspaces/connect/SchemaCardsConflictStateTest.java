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
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The A2UI Remix adversarial review of 2026-12-15 (srad/a2ui-remix.md §10.38):
 * <ul>
 *   <li>T2: the conflict state is judged again on each resolve, from the cards live now and only the digests whose card
 *       verifies, so it clears once the stale card lapses, and a card that cannot be read raises no conflict;</li>
 *   <li>T5: a document verified under one IRI and version is never reused for a card of another IRI or version that
 *       carries the same digest.</li>
 * </ul>
 */
class SchemaCardsConflictStateTest {

    private final GroupId group = GroupId.of("zConflicts");
    private final Instant now = Instant.parse("2026-12-15T00:00:00Z");
    private final Map<String, byte[]> swarm = new HashMap<>();
    private final List<AssetCard> live = new ArrayList<>();
    private final List<SchemaCards.Finding> raised = new ArrayList<>();
    private final java.util.concurrent.atomic.AtomicInteger roots = new java.util.concurrent.atomic.AtomicInteger();

    private SchemaCards resolver() {
        return new SchemaCards(new SchemaCards.Cards() {
            @Override
            public List<AssetCard> local(String shape) {
                return live.stream().filter(c -> c.shape().equals(shape)).toList();
            }

            @Override
            public List<AssetCard> remote(String shape) {
                return local(shape);
            }
        }, root -> Optional.ofNullable(swarm.get(root)), raised::add, peer -> true);
    }

    /** A schema card of a document, its bundle on the fake swarm when {@code served}. */
    private AssetCard card(String iri, Map<String, Object> schema, boolean served) {
        byte[] bytes = SchemaCards.bundle(iri, "1", schema, Map.of()).toBytes();
        String root = "zRoot" + roots.incrementAndGet();
        if (served) {
            swarm.put(root, bytes);
        }
        PeerId issuer = PeerIdentity.generate().peerId();
        return SchemaCard.card(group, issuer, now, Duration.ofHours(1), "Order", "An order", new SchemaRef(iri, "1", SchemaCards.digest(schema)),
                root, bytes.length, List.of(SchemaCard.CANONICAL), List.of("id"), Map.of());
    }

    @Test
    void aConflictClearsOnceTheStaleCardLapses() {
        Map<String, Object> edited = SchemaCards.parse("{\"type\":\"object\",\"title\":\"Order, edited\"}");
        live.add(card(TypedOrders.IRI, TypedOrders.SCHEMA, true));
        AssetCard stale = card(TypedOrders.IRI, edited, true);
        live.add(stale);
        SchemaCards cards = resolver();
        assertThat(cards.resolve(TypedOrders.IRI, "1")).as("two verified digests: no pick").isEmpty();
        assertThat(raised).extracting(SchemaCards.Finding::kind).containsExactly("conflict");

        live.remove(stale);   // its lease ends: discovery no longer lists it
        assertThat(cards.resolve(TypedOrders.IRI, "1")).as("the next unpinned resolve succeeds")
                .hasValueSatisfying(r -> assertThat(r.ref().digest()).isEqualTo(TypedOrders.REF.digest()));

        live.add(stale);      // and it comes back: the conflict is raised again
        assertThat(cards.resolve(TypedOrders.IRI, "1")).isEmpty();
        assertThat(raised).extracting(SchemaCards.Finding::kind).containsExactly("conflict", "conflict");
    }

    @Test
    void aCardThatDoesNotVerifyRaisesNoConflict() {
        Map<String, Object> forged = SchemaCards.parse("{\"type\":\"object\",\"title\":\"Order, forged\"}");
        live.add(card(TypedOrders.IRI, TypedOrders.SCHEMA, true));
        live.add(card(TypedOrders.IRI, forged, false));   // its bundle is served by nobody: unverified, so not counted
        assertThat(resolver().resolve(TypedOrders.IRI, "1")).hasValueSatisfying(r -> assertThat(r.schema()).isEqualTo(TypedOrders.SCHEMA));
        assertThat(raised).extracting(SchemaCards.Finding::kind).doesNotContain("conflict");
    }

    @Test
    void aDigestVerifiedForOneIriIsNotReusedForAnother() {
        SchemaCards cards = resolver();
        AssetCard order = card(TypedOrders.IRI, TypedOrders.SCHEMA, true);
        assertThat(cards.verify(order)).isPresent();
        // another IRI's card carries the same digest, and nobody serves its document
        String other = "https://example.com/schemas/Invoice";
        AssetCard unread = card(other, TypedOrders.SCHEMA, false);
        assertThat(unread.access().get(SchemaCard.ACCESS_DIGEST)).isEqualTo(order.access().get(SchemaCard.ACCESS_DIGEST));
        assertThat(cards.verify(unread)).as("not verified from the cache of another IRI").isEmpty();
        // served, it verifies under its own IRI
        AssetCard served = card(other, TypedOrders.SCHEMA, true);
        assertThat(cards.verify(served)).hasValueSatisfying(r -> assertThat(r.ref().iri()).isEqualTo(other));
        assertThat(cards.resolve(new SchemaRef(other, "1", TypedOrders.REF.digest()))).hasValueSatisfying(r -> assertThat(r.ref().iri()).isEqualTo(other));
    }
}
