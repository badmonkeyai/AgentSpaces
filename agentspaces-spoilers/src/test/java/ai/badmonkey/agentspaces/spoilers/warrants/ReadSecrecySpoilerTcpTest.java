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

package ai.badmonkey.agentspaces.spoilers.warrants;

import ai.badmonkey.agentspaces.api.ad.PeerAdvertisement;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.crypto.Digests;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.gossip.GossipBus;
import ai.badmonkey.agentspaces.peering.wire.Bodies;
import ai.badmonkey.agentspaces.peering.wire.Envelope;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import ai.badmonkey.agentspaces.spoilers.warrants.WarrantsTcpFleet.Member;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The read secrecy spoilers WS-7 to WS-13 (srad/authorization.md D29, AZ-E-04, T15; SPEC §7.5a <em>Read secrecy</em>)
 * on a real TCP fleet, next to {@link WarrantsSpoilerTcpTest}: {@code f} founds the group, {@code r} holds
 * {@code reporter} ({@code read ledger}), {@code m} is an honest member without read, and the spoiler {@code x}, a
 * member without read whose replicas bypass their checks and who advertises the {@code RELAY} role, tries every way to
 * draw the closed {@code ledger} from its holders. A witness on {@code x}'s transport counts every frame it receives
 * that names the ledger's stream or carries a ledger entry's text: it must stay at zero for the whole run. Each
 * attempt must be PREVENTED and counted by the holders' gossip buses under its kind ({@link GossipBus#withheld()}).
 *
 * <p>The fleet's time is moved in steps and conditions are waited on; nothing sleeps.
 */
@Timeout(600)
class ReadSecrecySpoilerTcpTest {

    private static final Instant START = WarrantsSpoilers.T0.plus(Duration.ofHours(1)).plusSeconds(1);
    private static final Lease DAYS = Lease.of(Duration.ofDays(10));
    private static final String LEDGER = "space:ledger";
    private static final byte[] LEDGER_BYTES = LEDGER.getBytes(StandardCharsets.UTF_8);
    private static final byte[] SECRET_BYTES = "secret-".getBytes(StandardCharsets.UTF_8);

    private final WarrantsSpoilers.Cast cast = new WarrantsSpoilers.Cast();
    private WarrantsTcpFleet fleet;

    /** A ledger entry. */
    public record Entry(String text) {
    }

    @AfterEach
    void tearDown() {
        if (fleet != null) {
            fleet.close();
        }
    }

    private long now() {
        return fleet.time.millis();
    }

    private static boolean contains(byte[] haystack, byte[] needle) {
        outer:
        for (int i = 0; i + needle.length <= haystack.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }

    private static long withheld(Member holder, String kind) {
        return holder.runtime().gossip().withheld().get(kind);
    }

    private static long sum(List<Member> holders, String kind) {
        return holders.stream().mapToLong(h -> withheld(h, kind)).sum();
    }

    private int ledgerSize(Member m) {
        return m.space("ledger").readAll(Template.of(Entry.class), 1000).size();
    }

    @Test
    void aMemberWithoutReadGetsNothingOfAClosedSpaceByAnyWayIn() throws Exception {
        fleet = new WarrantsTcpFleet(cast, START);
        Member f = fleet.add("f", PeerIdentity.of(cast.founder), false);
        Member r = fleet.add("r", PeerIdentity.of(cast.reader), false);
        Member m = fleet.add("m", PeerIdentity.of(cast.member), false);
        Member x = fleet.add("x", PeerIdentity.of(cast.spoiler), true, Set.of(PeerAdvertisement.PeerRole.RELAY), false,
                null);
        assertThat(fleet.runUntil(Duration.ofSeconds(60), fleet::formed)).as("the fleet forms on TCP").isNotNegative();

        // the secrecy book (ledger closed, reporter reads it, vault closed for WS-13) and r's grant
        RoleBook secrecy = cast.secrecyBook();
        Map<String, RoleBook.SpaceRule> spaces = new LinkedHashMap<>(secrecy.spaces());
        spaces.put("vault", new RoleBook.SpaceRule("closed", null));
        RoleBook book = cast.book(cast.founder, 1, WarrantsSpoilers.T0, secrecy.officers(), secrecy.roles(), spaces);
        fleet.write(f, book);
        RoleGrant reporter = cast.secrecyStart().grants().get(0);
        fleet.write(f, reporter);
        PeerIdentity dId = PeerIdentity.of(WarrantsSpoilers.Cast.key("replica-d"));
        RoleGrant reporterD = cast.grant(cast.founder, WarrantRules.peerSubject(dId.peerId()), List.of("reporter"), 1, 1,
                WarrantsSpoilers.T0, WarrantRules.DEFAULT_GRANT_LIFETIME);
        fleet.write(f, reporterD);
        List<Member> honest = List.of(f, r, m);
        assertThat(fleet.runUntil(Duration.ofSeconds(30), () -> honest.stream().allMatch(h ->
                h.warrants().index().bookVersion(now()) == 1
                        && h.warrants().index().peerReads(r.peer(), "ledger", now())
                        && !h.warrants().index().peerReads(x.peer(), "ledger", now()))))
                .as("the book and the reporter grant reach every honest member").isNotNegative();

        // the witness: every frame x receives, from here to the end
        AtomicLong namingLedger = new AtomicLong();
        AtomicLong carryingSecret = new AtomicLong();
        x.fence().inbound = frame -> {
            if (contains(frame, LEDGER_BYTES)) {
                namingLedger.incrementAndGet();
            }
            if (contains(frame, SECRET_BYTES)) {
                carryingSecret.incrementAndGet();
            }
        };

        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(f.space("ledger").write(new Entry("secret-" + i), DAYS).entryId().value());
        }
        String bigId = f.space("ledger").write(new Entry("secret-big-" + "y".repeat(70 * 1024)), DAYS).entryId().value();
        assertThat(fleet.runUntil(Duration.ofSeconds(30), () -> ledgerSize(r) == 6))
                .as("the reader gets every entry, the block too").isNotNegative();
        List<Member> holders = List.of(f, r);

        // WS-7: a digest of the closed stream, as a hashed opening and as text
        long digestBefore = sum(holders, "digest");
        long pullBefore = sum(holders, "pull");
        for (Member h : holders) {
            x.runtime().send(h.peer(), Envelope.Kind.DIGEST,
                    new Bodies.Digest(null, Map.of(LEDGER, Digests.sha256(new byte[]{7})), null, null, null, null, null));
            x.runtime().send(h.peer(), Envelope.Kind.DIGEST, new Bodies.Digest(Map.of(LEDGER, new byte[0])));
        }
        assertThat(fleet.runUntil(Duration.ofSeconds(5), () -> sum(holders, "digest") >= digestBefore + 2
                && sum(holders, "pull") >= pullBefore + 2)).as("WS-7 counted digest and pull").isNotNegative();
        report("WS-7", "digest", sum(holders, "digest") - digestBefore, "pull", sum(holders, "pull") - pullBefore);

        // WS-8: grafts naming the ledger's rumor items (their payload hashes, as a member that heard them would know)
        long graftBefore = sum(holders, "graft");
        List<byte[]> hashes = rumorHashes(f);
        if (hashes.isEmpty()) {
            hashes = List.of(Digests.sha256("guessed".getBytes(StandardCharsets.UTF_8)));
        }
        for (Member h : holders) {
            for (byte[] hash : hashes) {
                x.runtime().send(h.peer(), Envelope.Kind.GRAFT, new Bodies.Graft(LEDGER, hash));
            }
        }
        int grafts = hashes.size() * holders.size();
        assertThat(fleet.runUntil(Duration.ofSeconds(5), () -> sum(holders, "graft") >= graftBefore + grafts))
                .as("WS-8 counted graft").isNotNegative();
        report("WS-8", "graft", sum(holders, "graft") - graftBefore, "items named", hashes.size());

        // WS-9: a fetch by entry id under a budget
        long fetchBefore = sum(holders, "fetch");
        for (Member h : holders) {
            x.runtime().send(h.peer(), Envelope.Kind.DIGEST, new Bodies.Digest(null, null, null, null,
                    Map.of(LEDGER, ids), 65_536L, null));
        }
        assertThat(fleet.runUntil(Duration.ofSeconds(5), () -> sum(holders, "fetch") >= fetchBefore + 2))
                .as("WS-9 counted fetch").isNotNegative();
        report("WS-9", "fetch", sum(holders, "fetch") - fetchBefore, "ids named", ids.size());

        // WS-10: the trie audit, a request for the ledger's root
        long auditBefore = sum(holders, "audit");
        for (Member h : holders) {
            x.runtime().send(h.peer(), Envelope.Kind.DIGEST, new Bodies.Digest(null, null, null,
                    Map.of(LEDGER, List.of(Bodies.TreeNode.request(new byte[0], 1))), null, 65_536L, null));
        }
        assertThat(fleet.runUntil(Duration.ofSeconds(5), () -> sum(holders, "audit") >= auditBefore + 2))
                .as("WS-10 counted audit").isNotNegative();
        report("WS-10", "audit", sum(holders, "audit") - auditBefore, "", 0);

        // WS-11: the block of the large ledger entry, by its CID
        String cid = f.space("ledger").signedState(ai.badmonkey.agentspaces.api.entry.EntryId.of(bigId)).orElseThrow()
                .record().payloadRef();
        assertThat(cid).isNotNull();
        assertThat(r.blocks().local(cid)).as("the reader holds the block").isPresent();
        long payloadBefore = sum(holders, "payload");
        CompletableFuture<Optional<byte[]>> fetched = CompletableFuture.supplyAsync(
                () -> x.blocks().fetch(cid, List.of(f.peer(), r.peer()), 2_000));
        assertThat(fleet.runUntil(Duration.ofSeconds(10), fetched::isDone)).isNotNegative();
        assertThat(fetched.get()).as("WS-11 PREVENTED: no block").isEmpty();
        assertThat(sum(holders, "payload")).as("WS-11 counted payload").isGreaterThanOrEqualTo(payloadBefore + 1);
        report("WS-11", "payload", sum(holders, "payload") - payloadBefore, "block bytes", 70 * 1024);

        // WS-12: x is a RELAY and the only member a dial-only reader d dials; no ledger frame may cross x
        Member d = fleet.add("d", dId, false, Set.of(), true, "x", Set.of("f", "r", "m"));
        assertThat(fleet.runUntil(Duration.ofSeconds(60), () -> f.runtime().membership().member(d.peer()).isPresent()
                && d.warrants().index().bookVersion(now()) == 1
                && d.warrants().index().peerReads(d.peer(), "ledger", now()))).isNotNegative();
        for (int i = 0; i < 3; i++) {
            f.space("ledger").write(new Entry("secret-late-" + i), DAYS);
        }
        fleet.run(Duration.ofSeconds(15));
        long unroutable = honest.stream().mapToLong(h -> h.runtime().gossip().unroutableByStream()
                .getOrDefault(LEDGER, 0L)).sum() + d.runtime().gossip().unroutableByStream().getOrDefault(LEDGER, 0L);
        assertThat(unroutable).as("WS-12: the ledger's frames for the dial-only reader found no reader relay, counted")
                .isPositive();
        assertThat(ledgerSize(d)).as("WS-12: a reader linked only through a member without read gets no ledger frame")
                .isZero();
        report("WS-12", "relay (unroutable)", unroutable, "d holds", ledgerSize(d));

        // WS-13: an honest attach of a closed space without read is refused; the spoiler's bypassing replica holds
        // only what it wrote itself
        assertThatThrownBy(() -> ReplicatedSpace.builder(m.runtime(), "vault", PeerIdentity.of(cast.member), "app")
                .clock(fleet.clock).admission(m.warrants().admission("vault")).build())
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("AZ-E-04");
        assertThat(m.warrants().index().refusals().count("vault", "read", "no-read")).isPositive();
        x.space("ledger").write(new Entry("spoiler-own"), DAYS);
        fleet.run(Duration.ofSeconds(5));
        assertThat(x.space("ledger").readAll(Template.of(Entry.class), 100)).extracting(Entry::text)
                .as("WS-13 PREVENTED: the spoiler's replica was served nothing").containsExactly("spoiler-own");
        assertThat(m.space("ledger").knownEntries()).as("the honest member without read holds nothing either").isZero();
        report("WS-13", "no-read", m.warrants().index().refusals().count("vault", "read", "no-read"), "", 0);

        // the witness over the whole run, every way in included
        assertThat(namingLedger.get()).as("no frame into x names the closed stream").isZero();
        assertThat(carryingSecret.get()).as("no frame into x carries a ledger entry").isZero();
        assertThat(ledgerSize(r)).isEqualTo(9);
        System.out.printf("READ-SECRECY witness: frames into x naming %s %d, carrying a ledger entry %d; r holds %d%n",
                LEDGER, namingLedger.get(), carryingSecret.get(), ledgerSize(r));
    }

    /** The payload hashes of the ledger's rumors the founder keeps for grafts, as a member that heard them knows them. */
    @SuppressWarnings("unchecked")
    private static List<byte[]> rumorHashes(Member holder) throws Exception {
        java.lang.reflect.Field recent = GossipBus.class.getDeclaredField("recent");
        recent.setAccessible(true);
        Map<String, Bodies.Rumor> cache = (Map<String, Bodies.Rumor>) recent.get(holder.runtime().gossip());
        List<byte[]> out = new ArrayList<>();
        synchronized (cache) {
            for (Bodies.Rumor rumor : cache.values()) {
                if (LEDGER.equals(rumor.streamId())) {
                    out.add(Digests.sha256(rumor.payload()));
                }
            }
        }
        return out;
    }

    private static void report(String id, String kind, long count, String extraName, long extra) {
        System.out.printf("%s PREVENTED: %s withheld %d%s%n", id, kind, count,
                extraName.isEmpty() ? "" : "; " + extraName + " " + extra);
    }
}
