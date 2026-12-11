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

package ai.badmonkey.agentspaces.peering.gossip;

import ai.badmonkey.agentspaces.api.spi.PeerSampler;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.crypto.Digests;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.wire.Bodies;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The gossip bus's read secrecy (SPEC §7.5a and §5.3, srad/authorization.md D29) with fakes: a state's per-member
 * {@link ReconcilableState.Serving} decides every path, a stream served {@code FULL} to everyone behaves exactly as
 * before, and a drop box's collector opens with the empty digest's hash and offers its acknowledgements in place of its
 * digest.
 */
class GossipBusServingTest {

    private final PeerId reader = PeerIdentity.generate().peerId();
    private final PeerId outsider = PeerIdentity.generate().peerId();
    private final PeerId writer = PeerIdentity.generate().peerId();
    private final List<PeerId> members = List.of(reader, outsider, writer);
    private final Map<PeerId, List<Object>> sent = new HashMap<>();
    private final PeerSampler sampler = new PeerSampler() {
        @Override
        public List<PeerId> randomMembers(int n) {
            return members.subList(0, Math.min(n, members.size()));
        }

        @Override
        public List<PeerId> members() {
            return members;
        }
    };
    private final GossipBus.FrameSender sender = new GossipBus.FrameSender() {
        @Override
        public void sendRumor(PeerId to, Bodies.Rumor rumor) {
            sent.computeIfAbsent(to, k -> new ArrayList<>()).add(rumor);
        }

        @Override
        public void sendDigest(PeerId to, Bodies.Digest digest) {
            sent.computeIfAbsent(to, k -> new ArrayList<>()).add(digest);
        }

        @Override
        public void sendPullResp(PeerId to, Bodies.PullResp resp) {
            sent.computeIfAbsent(to, k -> new ArrayList<>()).add(resp);
        }
    };
    private final GossipBus bus = new GossipBus(sampler, sender, CborCodec.defaultCodec(), 3, 6);

    /** A state served FULL to the reader, COLLECT from the writer and NONE to the outsider. */
    private final class Closed implements ReconcilableState {
        final byte[] digest = "e:1=a\ne:2=b\n".getBytes(StandardCharsets.UTF_8);

        @Override
        public byte[] digest() {
            return digest;
        }

        @Override
        public byte[] deltaFor(byte[] remoteDigest) {
            return "delta".getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public void applyDelta(byte[] delta) {
        }

        @Override
        public Serving servingTo(PeerId peer) {
            return peer.equals(reader) ? Serving.FULL : peer.equals(writer) ? Serving.COLLECT : Serving.NONE;
        }

        @Override
        public byte[] acknowledgementsFor(PeerId peer) {
            return "e:9=c\n".getBytes(StandardCharsets.UTF_8);
        }
    }

    private static ReconcilableState open() {
        return new ReconcilableState() {
            @Override
            public byte[] digest() {
                return "e:5=f\n".getBytes(StandardCharsets.UTF_8);
            }

            @Override
            public byte[] deltaFor(byte[] remoteDigest) {
                return "open-delta".getBytes(StandardCharsets.UTF_8);
            }

            @Override
            public void applyDelta(byte[] delta) {
            }
        };
    }

    private void register() {
        bus.reconcile("space:open", open());
        bus.reconcile("space:closed", new Closed());
        bus.gatedStream("space:closed");
    }

    @Test
    void probesAndRootsCarryAClosedStreamOnlyToItsReaders() {
        register();
        assertThat(bus.probeHashes(false, reader)).containsOnlyKeys("space:open", "space:closed");
        assertThat(bus.probeHashes(false, outsider)).containsOnlyKeys("space:open");
        assertThat(bus.probeHashes(false, writer)).as("a drop box's writer gets no probe hash either")
                .containsOnlyKeys("space:open");
        assertThat(bus.rootDigest(false, reader)).isEqualTo(bus.rootDigest(false));
        assertThat(bus.rootDigest(false, outsider)).isNotEqualTo(bus.rootDigest(false));
        // the outsider's own hash of the closed stream is withheld from the comparison, not compared and counted
        assertThat(bus.differs(outsider, Map.of("space:closed", new byte[32]), false)).isFalse();
        assertThat(bus.withheld().get("probe")).isEqualTo(1);
    }

    @Test
    void roundsLeaveTheClosedStreamOutAndACollectorOpensWithTheEmptyDigest() {
        register();
        bus.hashedDigests(peer -> true);
        bus.antiEntropyWith(outsider);
        bus.antiEntropyWith(writer);
        bus.antiEntropyWith(reader);
        Bodies.Digest toOutsider = (Bodies.Digest) sent.get(outsider).get(0);
        Bodies.Digest toWriter = (Bodies.Digest) sent.get(writer).get(0);
        Bodies.Digest toReader = (Bodies.Digest) sent.get(reader).get(0);
        assertThat(toOutsider.hashes()).containsOnlyKeys("space:open");
        assertThat(toReader.hashes()).containsOnlyKeys("space:open", "space:closed");
        assertThat(toWriter.hashes()).containsKey("space:closed");
        assertThat(toWriter.hashes().get("space:closed")).isEqualTo(Digests.sha256(new byte[0]));
        // the writer wants the closed stream: it gets the acknowledgements, never the digest
        bus.onDigest(writer, new Bodies.Digest(null, null, List.of("space:closed"), null, null, null, null));
        Bodies.Digest answer = (Bodies.Digest) sent.get(writer).get(1);
        assertThat(new String(answer.digests().get("space:closed"), StandardCharsets.UTF_8)).isEqualTo("e:9=c\n");
    }

    @Test
    void everyRequestOfAMemberWithoutReadIsWithheldAndCounted() {
        register();
        bus.audit(peer -> true); // the fetch by id and the trie audit are of wire.ae=2
        bus.onDigest(outsider, new Bodies.Digest(null, Map.of("space:closed", new byte[32]), null, null, null, null,
                null));
        bus.onDigest(outsider, new Bodies.Digest(Map.of("space:closed", new byte[0])));
        bus.onDigest(outsider, new Bodies.Digest(null, null, null, null, Map.of("space:closed", List.of("1")), 4096L,
                null));
        bus.onGraft(outsider, new Bodies.Graft("space:closed", new byte[32]));
        assertThat(sent.getOrDefault(outsider, List.of())).as("nothing at all goes back").isEmpty();
        assertThat(bus.withheld()).containsEntry("digest", 1L).containsEntry("pull", 1L).containsEntry("fetch", 1L)
                .containsEntry("graft", 1L);
        // the open stream is answered as before
        bus.onDigest(outsider, new Bodies.Digest(Map.of("space:open", new byte[0])));
        assertThat(sent.get(outsider)).singleElement().isInstanceOf(Bodies.PullResp.class);
    }

    @Test
    void rumorsOfAGatedStreamGoOnlyToReadersAndRelaysMustRead() {
        register();
        bus.publish("space:closed", "item-1", "payload".getBytes(StandardCharsets.UTF_8));
        assertThat(sent.keySet()).containsExactly(reader);
        assertThat(bus.pushesSkipped()).isEqualTo(2);
        assertThat(bus.mayRelay(reader, List.of("space:closed", "space:open"))).isTrue();
        assertThat(bus.mayRelay(outsider, List.of("space:closed"))).isFalse();
        assertThat(bus.mayRelay(outsider, List.of("space:open"))).isTrue();
    }

    @Test
    void aStreamNoStateHoldsIsServedByTheGateAndPayloadsFollowTheirStream() {
        bus.streamGate((stream, peer) -> stream.startsWith("pdt:") && !peer.equals(reader)
                ? ReconcilableState.Serving.NONE : ReconcilableState.Serving.FULL);
        bus.onRumor(writer, new Bodies.Rumor("pdt:ledger:head", "b-1", 3, "bundle".getBytes(StandardCharsets.UTF_8)));
        assertThat(sent.keySet()).as("relayed only to the reader").containsExactly(reader);
        register();
        bus.bindPayload("bafyblock", "space:closed");
        assertThat(bus.servesPayload(reader, "bafyblock")).isTrue();
        assertThat(bus.servesPayload(outsider, "bafyblock")).isFalse();
        assertThat(bus.servesPayload(outsider, "bafyunbound")).as("a payload no stream references, as before").isTrue();
        assertThat(bus.withheld().get("payload")).isEqualTo(1);
        bus.unbindPayload("bafyblock", "space:closed");
        assertThat(bus.servesPayload(outsider, "bafyblock")).isTrue();
    }

    @Test
    void aBusWithNoGateAndNoGatedStreamIsUnchanged() {
        bus.reconcile("space:open", open());
        assertThat(bus.gated()).isFalse();
        assertThat(bus.probeHashes(false, outsider).keySet()).isEqualTo(bus.probeHashes(false).keySet());
        assertThat(bus.probeHashes(false, outsider).get("space:open")).isEqualTo(bus.probeHashes(false).get("space:open"));
        assertThat(bus.rootDigest(false, outsider)).isSameAs(bus.rootDigest(false));
        assertThat(bus.servingTo("space:open", outsider)).isEqualTo(ReconcilableState.Serving.FULL);
    }
}
