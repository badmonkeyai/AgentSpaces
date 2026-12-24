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
package ai.badmonkey.agentspaces.peering.membership;

import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.test.TestClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A member's own frame that arrives after a probe of it started refutes that probe (the replaced card host of
 * 2026-12-07, a pod replaced under the same identity): the probe asked a process that had stopped, its replacement under the same
 * identity dialled in and spoke, and the probe's timeout still dropped the member, closing the replacement's link a
 * second after it opened. Contact is a verified frame the member sent of its own accord, so it is proof of life the
 * probe was looking for; an ACK alone is not contact and changes nothing here.
 */
class ProbeContactTest {

    private static final Duration INTERVAL = Duration.ofSeconds(1);
    private static final Duration PING_TIMEOUT = Duration.ofSeconds(1);
    private final TestClock clock = TestClock.create();
    private final PeerId self = PeerIdentity.generate().peerId();
    private final GroupId group = GroupId.of("zProbeContact");
    private final GroupMembership membership = new GroupMembership(self, clock, new Random(7),
            new GroupMembership.Config(Duration.ofMinutes(5), PING_TIMEOUT, 2, INTERVAL));

    /** Never answers: the process the probe asks has stopped. */
    private final class Prober implements GroupMembership.Prober {
        final List<PeerId> pinged = new ArrayList<>();

        @Override
        public void ping(PeerId target, long nonce) {
            pinged.add(target);
        }

        @Override
        public void pingReq(PeerId relay, PeerId target, long nonce) {
        }

        @Override
        public boolean carriesNews(PeerId target, long sinceMillis) {
            return false;
        }
    }

    private PeerId admit() {
        PeerId peer = PeerIdentity.generate().peerId();
        membership.onPeerAdvertisement(new PeerAdvertisement("aspace://" + group.value() + "/peer/" + peer.value(),
                peer, group, clock.instant(), Duration.ofMinutes(10),
                List.of(new PeerAdvertisement.Endpoint("mem", "x", 0)), Set.of(), Map.of()));
        return peer;
    }

    private void tick(Prober prober) {
        membership.tick(prober, false);
        clock.advance(Duration.ofMillis(250));
    }

    @Test
    void contactAfterAProbeStartedRefutesThatProbesDrop() {
        PeerId member = admit();
        Prober prober = new Prober();
        int ticks = 0;
        while (prober.pinged.isEmpty() && ticks++ < 40) {
            tick(prober);
        }
        assertThat(prober.pinged).as("a probe is out and will go unanswered").containsOnly(member);
        clock.advance(Duration.ofMillis(100));
        membership.recordHeard(member); // the replacement's own verified frame, on its new link
        // 1.5 s: past the probe's 1 s timeout, where an unanswered probe with no relay to ask drops at once; the next
        // probe (the member stays silent) would judge it only after another period and timeout
        for (int i = 0; i < 6; i++) {
            tick(prober);
        }
        assertThat(membership.member(member)).as("the probe that started before the contact drops nobody").isPresent();
        assertThat(membership.probesRefuted()).isPositive();
    }

    @Test
    void aMemberSilentAfterTheRefutingContactIsStillDroppedByALaterProbe() {
        PeerId member = admit();
        Prober prober = new Prober();
        int ticks = 0;
        while (prober.pinged.isEmpty() && ticks++ < 40) {
            tick(prober);
        }
        membership.recordHeard(member);
        long contactAt = clock.millis();
        ticks = 0;
        while (membership.member(member).isPresent() && ticks++ < 200) {
            tick(prober);
        }
        assertThat(membership.member(member)).as("one contact buys one probe, not a pass").isEmpty();
        assertThat(clock.millis() - contactAt).as("found within a few probe periods of its last contact")
                .isLessThanOrEqualTo(INTERVAL.toMillis() * 3 + PING_TIMEOUT.toMillis() * 2 + 500);
    }

    @Test
    void contactBeforeTheProbeStartedRefutesNothing() {
        PeerId member = admit();
        Prober prober = new Prober();
        membership.recordHeard(member); // its last frame, then silence
        clock.advance(Duration.ofMillis(50));
        long before = membership.probesRefuted();
        tick(prober); // the first turn probes at once (no earlier turn to rest on), after the contact
        int ticks = 0;
        while (membership.member(member).isPresent() && ticks++ < 200) {
            tick(prober);
        }
        assertThat(membership.member(member)).isEmpty();
        assertThat(membership.probesRefuted() - before).as("the later probe started after the contact").isZero();
    }
}
