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

import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.entry.EntryId;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.warrants.Permission;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.crypto.Digests;
import ai.badmonkey.agentspaces.common.crypto.Ed25519;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.gossip.GossipBus;
import ai.badmonkey.agentspaces.peering.node.GroupFounding;
import ai.badmonkey.agentspaces.peering.node.SignedGroupAdvertisement;
import ai.badmonkey.agentspaces.peering.wire.Bodies;
import ai.badmonkey.agentspaces.peering.wire.Envelope;
import ai.badmonkey.agentspaces.spoilers.warrants.WarrantsTcpFleet.Member;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Read secrecy for {@code closed} spaces across languages (srad/authorization.md D29, D29a to D29j, AZ-E-04; SPEC §7.5a
 * <em>Read secrecy</em>; the client contract in {@code ai.badmonkey.agentspaces.space.warrants}). On real TCP a Java
 * founder {@code f} and a Java reader {@code r} (roles {@code reader} and {@code taker}) hold the closed {@code ledger};
 * {@code x} is a Java spoiler without read whose replicas admit everything. For each of Python, Ruby, Rust and
 * TypeScript five worker processes join, each with its grants in its {@code aspace:roles} hint, and the test proves:
 *
 * <ol>
 *   <li><b>A non-reader worker gets nothing</b> (W1, no grant, seeded at {@code r}): it holds no entry of the ledger,
 *       and a tap on {@code r}'s side of its link sees no frame that names the stream, carries a ledger entry's text
 *       or names a ledger entry id. Its explicit attempts (a text pull, a hashed opening, a fetch by ids and a
 *       {@code BLOCK_WANT} of the ledger's block) are withheld and counted by the Java holders under {@code pull},
 *       {@code digest}, {@code fetch} and {@code payload}.</li>
 *   <li><b>A reader worker receives the ledger</b> (W2, read through one of its agents, D29a), and so does a take-only
 *       worker (W3, D29g).</li>
 *   <li><b>A drop box gets its entry to the Java readers and learns only "received"</b> (W4, {@code write ledger own}):
 *       its replica holds its own entries and nothing else, and after {@code r} takes and completes its entry, and
 *       further rounds have passed on its link, the state it holds is unchanged (D29b, D29i).</li>
 *   <li><b>The worker's own replica, a reader holder, serves nothing to a Java non-reader</b> (W5, {@code keeper},
 *       seeded at {@code x}): {@code x} asks W5 by a text pull, a hashed opening, a fetch by ids and a
 *       {@code BLOCK_WANT}; nothing of the ledger reaches {@code x} (a tap on every frame into {@code x}), and W5
 *       counts the requests withheld ({@code pull} and {@code payload} in every client).</li>
 *   <li><b>Per-agent reads in the worker</b> (D29h, on W2): its agent {@code analyst}, which holds {@code reader},
 *       reads the ledger; its agent {@code helper}, which holds nothing, is refused at once, counted.</li>
 * </ol>
 *
 * <p>No sleeps: the test waits on the workers' output lines and on conditions, re-checked whenever a worker speaks or
 * 25 ms pass, each within a bound. Prerequisites as {@link WarrantsCrossLanguageTest}: skipped when missing unless
 * {@code -Dwarrants.xlang.required=true}. Each worker's output is kept in {@code target/read-secrecy-xlang-logs/}.
 */
@Timeout(300)
class ReadSecrecyCrossLanguageTest {

    private static final Path ROOT = Path.of("").toAbsolutePath().getParent().getParent();
    private static final Path LOGS = Path.of("target", "read-secrecy-xlang-logs");
    private static final Duration BOUND = Duration.ofSeconds(60);
    private static final long POLL_MILLIS = 25;
    private static final Lease LEASE = Lease.of(Duration.ofMinutes(10));
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String LEDGER = "space:ledger";
    private static final byte[] LEDGER_BYTES = LEDGER.getBytes(StandardCharsets.UTF_8);
    private static final byte[] SECRET_BYTES = "secret-".getBytes(StandardCharsets.UTF_8);
    private static final byte[] JAVA_SECRET_BYTES = "jsecret-".getBytes(StandardCharsets.UTF_8);
    private static final int BIG = 70 * 1024;

    private final WarrantsSpoilers.Cast cast = new WarrantsSpoilers.Cast();
    private final Object signal = new Object();
    private final List<Worker> workers = new ArrayList<>();
    private WarrantsTcpFleet fleet;
    private String testName;

    /** A ledger entry the Java founder writes. */
    public record Secret(String text) {
    }

    /** One client: the command that starts its worker, before the worker's arguments, and where it runs. */
    private record Lang(String name, List<String> launcher, Path cwd) {
    }

    /** What the tap on one link saw: frames naming the ledger, carrying a ledger text, naming a ledger entry id. */
    private static final class Seen {
        final AtomicLong frames = new AtomicLong();
        final AtomicLong namingLedger = new AtomicLong();
        final AtomicLong carryingSecret = new AtomicLong();
        final AtomicLong carryingJavaSecret = new AtomicLong();
        final AtomicLong namingId = new AtomicLong();

        @Override
        public String toString() {
            return "frames " + frames + ", naming " + LEDGER + " " + namingLedger + ", carrying a ledger text "
                    + carryingSecret + " (a Java one " + carryingJavaSecret + "), naming a ledger id " + namingId;
        }
    }

    /** The Java holders' log of what they withheld, by member: "withheld <kind> of <stream> from <member>". */
    private final List<String> withheldLog = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final Handler withheldLines = new Handler() {
        @Override
        public void publish(LogRecord record) {
            String message = record.getMessage();
            if (message != null && message.startsWith("withheld ")) {
                withheldLog.add(message);
                signal();
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    };
    private final Logger gossipLog = Logger.getLogger(GossipBus.class.getName());

    @BeforeEach
    void name(TestInfo info) {
        testName = info.getTestMethod().map(java.lang.reflect.Method::getName).orElse("test");
        gossipLog.addHandler(withheldLines);
    }

    @AfterEach
    void tearDown() {
        gossipLog.removeHandler(withheldLines);
        workers.forEach(Worker::close);
        if (fleet != null) {
            fleet.close();
        }
    }

    @Test
    void aPythonWorkerKeepsAndIsKeptFromAClosedSpace() throws Exception {
        scenario(python());
    }

    @Test
    void aRubyWorkerKeepsAndIsKeptFromAClosedSpace() throws Exception {
        scenario(ruby());
    }

    @Test
    void aRustWorkerKeepsAndIsKeptFromAClosedSpace() throws Exception {
        scenario(rust());
    }

    @Test
    void aTypeScriptWorkerKeepsAndIsKeptFromAClosedSpace() throws Exception {
        scenario(typescript());
    }

    // ------------------------------------------------------------------ the scenario

    private void scenario(Lang lang) throws Exception {
        startFleet();
        Member f = fleet.get("f");
        Member r = fleet.get("r");
        Member x = fleet.get("x");
        List<Member> holders = List.of(f, r);

        // the witnesses: every frame into x, and every frame r sends on each worker's link
        Seen intoX = new Seen();
        Map<String, Seen> fromR = new ConcurrentHashMap<>();
        List<String> javaIds = new java.util.concurrent.CopyOnWriteArrayList<>();
        x.fence().inbound = frame -> witness(intoX, frame, javaIds);
        r.fence().outbound = (peer, frame) -> witness(fromR.computeIfAbsent(peer, p -> new Seen()), frame, javaIds);

        // the ledger: four entries and one carried as a block
        for (int i = 0; i < 4; i++) {
            javaIds.add(f.space("ledger").write(new Secret("jsecret-" + i), LEASE).entryId().value());
        }
        String bigId = f.space("ledger").write(new Secret("jsecret-big-" + "y".repeat(BIG)), LEASE).entryId().value();
        javaIds.add(bigId);
        String type = f.space("ledger").signedState(EntryId.of(javaIds.get(0))).orElseThrow().record().type();
        String cid = f.space("ledger").signedState(EntryId.of(bigId)).orElseThrow().record().payloadRef();
        assertThat(cid).as("the large entry travels as a block").isNotNull();
        assertThat(await(BOUND, () -> javaIds.stream().allMatch(id -> holds(r, id)) && r.blocks().local(cid).isPresent()))
                .as("the Java reader r holds the ledger and its block").isTrue();

        // the workers: W1 to W4 dial the reader r, W5 dials the spoiler x
        PeerIdentity w1 = identity(seed(lang.name() + "-nonreader"));
        PeerIdentity w2 = identity(seed(lang.name() + "-reader"));
        PeerIdentity w3 = identity(seed(lang.name() + "-taker"));
        PeerIdentity w4 = identity(seed(lang.name() + "-dropbox"));
        PeerIdentity w5 = identity(seed(lang.name() + "-keeper"));
        AgentId analyst = AgentId.parse(w2.peerId().value() + "/analyst");
        Worker nonReader = launch(lang, "nonreader", r, seed(lang.name() + "-nonreader"), "-");
        Worker reader = launch(lang, "reader", r, seed(lang.name() + "-reader"),
                hint(f, WarrantRules.agentSubject(analyst), "reader"));
        Worker taker = launch(lang, "taker", r, seed(lang.name() + "-taker"),
                hint(f, WarrantRules.peerSubject(w3.peerId()), "taker"));
        Worker dropBox = launch(lang, "dropbox", r, seed(lang.name() + "-dropbox"),
                hint(f, WarrantRules.peerSubject(w4.peerId()), "dropper"));
        Worker keeper = launch(lang, "keeper", x, seed(lang.name() + "-keeper"),
                hint(f, WarrantRules.peerSubject(w5.peerId()), "keeper"));
        for (Worker w : List.of(nonReader, reader, taker, dropBox, keeper)) {
            w.await("ready", BOUND);
        }
        for (Worker w : List.of(nonReader, reader, taker, dropBox, keeper)) {
            w.await("book", BOUND);
        }
        long now0 = System.currentTimeMillis();
        assertThat(await(BOUND, () -> fleet.honest().stream().allMatch(m -> {
            long now = System.currentTimeMillis();
            var index = m.warrants().index();
            return List.of(w1, w2, w3, w4, w5).stream()
                    .allMatch(w -> m.runtime().membership().member(w.peerId()).isPresent())
                    && !index.peerReads(w1.peerId(), "ledger", now) && index.peerReads(w2.peerId(), "ledger", now)
                    && index.peerReads(w3.peerId(), "ledger", now) && !index.peerReads(w4.peerId(), "ledger", now)
                    && index.peerWrites(w4.peerId(), "ledger", now) && index.peerReads(w5.peerId(), "ledger", now);
        }))).as("every honest Java member admits the five %s workers and judges their reads by their hints", lang.name())
                .isTrue();
        long judgedMs = System.currentTimeMillis() - now0;

        // 2. A reader worker, and a take-only one (D29g), receive the closed ledger.
        String ids = String.join(",", javaIds);
        JsonNode readerHeld = reader.send("held ledger " + ids).await("held", BOUND);
        assertThat(texts(readerHeld.get("ids"))).as("2: the %s reader worker holds every ledger entry: %s", lang.name(),
                readerHeld).containsAll(javaIds);
        JsonNode takerHeld = taker.send("held ledger " + ids).await("held", BOUND);
        assertThat(texts(takerHeld.get("ids"))).as("2: the %s take-only worker is served the ledger (D29g): %s",
                lang.name(), takerHeld).containsAll(javaIds);

        // 5. Per-agent reads in the worker (D29h): analyst reads, helper is refused at once, counted.
        JsonNode analystRead = reader.send("read ledger analyst " + type).await("read", BOUND);
        assertThat(analystRead.get("refused").asBoolean()).as("5: the %s agent with read reads: %s", lang.name(),
                analystRead).isFalse();
        assertThat(analystRead.get("count").asInt()).as("5: the %s analyst reads the ledger's entries: %s", lang.name(),
                analystRead).isGreaterThanOrEqualTo(4);
        JsonNode helperRead = reader.send("read ledger helper " + type).await("read", BOUND);
        assertThat(helperRead.get("refused").asBoolean()).as("5: the %s agent without read is refused: %s", lang.name(),
                helperRead).isTrue();
        assertThat(helperRead.path("message").asText()).as("5: the refusal names the read it needs")
                .contains("read").contains("ledger");
        assertThat(helperRead.get("readRefusals").asLong()).as("5: the %s refusal is counted (verb read): %s",
                lang.name(), helperRead).isGreaterThan(analystRead.get("readRefusals").asLong());

        // 1. A non-reader worker gets nothing; its explicit attempts are withheld and counted at the Java holders.
        Map<String, Long> before = new LinkedHashMap<>();
        for (String kind : List.of("pull", "digest", "fetch", "payload")) {
            before.put(kind, sum(holders, kind));
        }
        JsonNode attempted = nonReader.send("attempt ledger " + cid + " " + ids).await("attempted", BOUND);
        List<String> kinds = texts(attempted.get("kinds"));
        assertThat(kinds).as("1: the %s worker sent every attempt its client can", lang.name())
                .contains("pull", "digest", "fetch", "payload");
        String fromW1 = " of " + LEDGER + " from " + w1.peerId().display();
        assertThat(await(BOUND, () -> kinds.stream().allMatch(k -> sum(holders, k) > before.get(k)
                && withheldLog.stream().anyMatch(line -> line.startsWith("withheld " + k + fromW1)))))
                .as("1: the Java holders withhold and count each %s attempt %s, by the non-reader (before %s, now %s;"
                        + " logged %s)", lang.name(), kinds, before, counts(holders), withheldLog)
                .isTrue();
        JsonNode nonReaderHeld = nonReader.send("held ledger").await("held", BOUND);
        assertThat(texts(nonReaderHeld.get("ids"))).as("1: the %s non-reader holds no ledger entry: %s", lang.name(),
                nonReaderHeld).isEmpty();

        // 3. A drop box gets its entry to the Java readers and learns only "received" (D29b, D29i).
        String d1 = dropBox.send("write ledger Drop#v1 dsecret-1 a drop for the officers").await("wrote", BOUND)
                .get("id").asText();
        assertThat(await(BOUND, () -> holders.stream().allMatch(h -> holds(h, d1))))
                .as("3: the %s drop box's entry reaches every Java reader", lang.name()).isTrue();
        JsonNode dropHeld = dropBox.send("held ledger " + d1).await("held", BOUND);
        assertThat(texts(dropHeld.get("ids"))).as("3: the %s drop box holds its own entry and nothing else: %s",
                lang.name(), dropHeld).containsExactly(d1);
        String fingerprint = dropHeld.get("fingerprints").get(d1).asText();
        Optional<TakenEntry<Object>> taken = r.space("ledger").take(Template.of(Object.class).whereType("Drop"),
                Lease.of(Duration.ofMinutes(1)), BOUND);
        assertThat(taken).as("3: the Java reader r takes the drop").isPresent();
        assertThat(taken.get().entryId().value()).isEqualTo(d1);
        r.space("ledger").complete(taken.get());
        assertThat(await(BOUND, () -> holders.stream().allMatch(h -> holds(h, d1)
                && h.space("ledger").recordOf(EntryId.of(d1)).isEmpty())))
                .as("3: the completion of the drop reaches every Java reader").isTrue();
        // From here every way the completion could reach the drop box has had its chance: a push at the completion,
        // and the answers to its pulls, which go every 250 ms. The second drop and its acknowledgement cross the link
        // after the completion, and so do several more frames from r.
        Seen dropLink = fromR.computeIfAbsent(w4.peerId().value(), p -> new Seen());
        long framesAtCompletion = dropLink.frames.get();
        String d2 = dropBox.send("write ledger Drop#v1 dsecret-2 a second drop").await("wrote", BOUND)
                .get("id").asText();
        assertThat(await(BOUND, () -> holders.stream().allMatch(h -> holds(h, d2))
                && dropLink.frames.get() >= framesAtCompletion + 4))
                .as("3: the second drop lands (f %s, r %s) and r keeps answering the %s drop box after the completion"
                        + " (%d frames at the completion; %s)", holds(f, d2), holds(r, d2), lang.name(),
                        framesAtCompletion, dropLink).isTrue();
        JsonNode dropAfter = dropBox.send("held ledger " + d1 + "," + d2).await("held", BOUND);
        assertThat(texts(dropAfter.get("ids"))).as("3: the %s drop box still holds only its own entries: %s",
                lang.name(), dropAfter).containsExactlyInAnyOrder(d1, d2);
        assertThat(dropAfter.get("fingerprints").get(d1).asText())
                .as("3: the %s drop box's state of its taken and completed entry is unchanged (D29i)", lang.name())
                .isEqualTo(fingerprint);

        // 4. The worker's own replica, a reader holder, serves nothing to the Java non-reader x.
        String k1 = keeper.send("write ledger Note#v1 wsecret-1 kept by the worker").await("wrote", BOUND)
                .get("id").asText();
        JsonNode bigNote = keeper.send("writebig ledger Note#v1 " + BIG + " wsecret-big-").await("wrote", BOUND);
        String k2 = bigNote.get("id").asText();
        String keptCid = bigNote.path("payloadRef").asText(null);
        assertThat(keptCid).as("4: the %s worker's large entry travels as a block: %s", lang.name(), bigNote)
                .isNotNull();
        JsonNode keeperHeld = keeper.send("held ledger " + k1 + "," + k2).await("held", BOUND);
        assertThat(texts(keeperHeld.get("ids"))).as("4: the %s worker holds its replica of the ledger: %s", lang.name(),
                keeperHeld).contains(k1, k2);
        PeerId keeperPeer = w5.peerId();
        x.runtime().send(keeperPeer, Envelope.Kind.DIGEST, new Bodies.Digest(Map.of(LEDGER, new byte[0])));
        x.runtime().send(keeperPeer, Envelope.Kind.DIGEST,
                new Bodies.Digest(null, Map.of(LEDGER, Digests.sha256(new byte[]{7})), null, null, null, null, null));
        x.runtime().send(keeperPeer, Envelope.Kind.DIGEST, new Bodies.Digest(null, null, null, null,
                Map.of(LEDGER, List.of(k1, k2)), 65_536L, null));
        CompletableFuture<Optional<byte[]>> fetched = CompletableFuture.supplyAsync(
                () -> x.blocks().fetch(keptCid, List.of(keeperPeer), 2_000));
        JsonNode withheld = keeper.send("withheld pull,payload").await("withheld", BOUND);
        assertThat(withheld.get("withheld").path("pull").asLong()).as("4: the %s worker withholds x's pull, counted: %s",
                lang.name(), withheld).isPositive();
        assertThat(withheld.get("withheld").path("payload").asLong())
                .as("4: the %s worker withholds x's BLOCK_WANT, counted: %s", lang.name(), withheld).isPositive();
        assertThat(await(BOUND, fetched::isDone)).isTrue();
        assertThat(fetched.get()).as("4: x gets no block from the %s worker", lang.name()).isEmpty();
        assertThat(holds(x, k1) || holds(x, k2)).as("4: x, which admits everything, holds nothing the worker wrote")
                .isFalse();
        assertThat(x.space("ledger").knownEntries()).as("4: x holds nothing of the ledger").isZero();

        // the witnesses over the whole run
        Seen nonReaderLink = fromR.getOrDefault(w1.peerId().value(), new Seen());
        assertThat(nonReaderLink.frames.get()).as("1: the tap saw the %s non-reader's link", lang.name()).isPositive();
        assertThat(nonReaderLink.namingLedger.get() + nonReaderLink.carryingSecret.get() + nonReaderLink.namingId.get())
                .as("1: nothing of the ledger crossed r's link to the %s non-reader: %s", lang.name(), nonReaderLink)
                .isZero();
        assertThat(dropLink.carryingJavaSecret.get() + dropLink.namingId.get())
                .as("3: no Java ledger entry or id crossed r's link to the %s drop box: %s", lang.name(), dropLink)
                .isZero();
        assertThat(intoX.namingLedger.get() + intoX.carryingSecret.get() + intoX.namingId.get())
                .as("4: nothing of the ledger reached x, from the Java holders or the %s worker: %s", lang.name(),
                        intoX).isZero();

        for (Worker w : List.of(nonReader, reader, taker, dropBox, keeper)) {
            w.send("exit");
        }
        for (Worker w : List.of(nonReader, reader, taker, dropBox, keeper)) {
            w.await("done", BOUND);
        }
        System.out.printf("READ-SECRECY-XLANG %s: five workers judged in %d ms. 1: the non-reader holds nothing, r's"
                        + " link to it carried nothing of the ledger (%s), its attempts %s withheld at the Java holders"
                        + " (%s); 2: reader and take-only workers hold all %d entries; 3: the drop box's entries"
                        + " reached f and r, its view unchanged after r took and completed one (%s); 4: the worker's"
                        + " replica withheld x's attempts %s, x saw %s; 5: analyst read %d, helper refused (%d read"
                        + " refusals)%n",
                lang.name(), judgedMs, nonReaderLink, kinds, counts(holders), javaIds.size(), dropLink,
                withheld.get("withheld"), intoX, analystRead.get("count").asInt(),
                helperRead.get("readRefusals").asLong());
    }

    // ------------------------------------------------------------------ the fleet

    /**
     * f the founder, r a Java reader holder ({@code reader}, {@code taker}), x a spoiler without read, on TCP; f writes
     * the book (ledger closed) and r's grant, and every member counts them.
     */
    private void startFleet() throws Exception {
        SignedGroupAdvertisement founding = GroupFounding.found(PeerIdentity.of(cast.founder), "read-secrecy-xlang",
                GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
                GroupAdvertisement.GossipParameters.defaults(), Instant.now().truncatedTo(ChronoUnit.MILLIS),
                Duration.ofDays(365));
        fleet = WarrantsTcpFleet.founded(cast, founding);
        fleet.add("f", PeerIdentity.of(cast.founder), false);
        fleet.add("r", PeerIdentity.of(cast.reader), false);
        fleet.add("x", PeerIdentity.of(cast.spoiler), true);
        assertThat(await(BOUND, fleet::formed)).as("the Java fleet forms on TCP").isTrue();
        Map<String, RoleBook.CustomRole> roles = new LinkedHashMap<>();
        roles.put("reader", new RoleBook.CustomRole("Reads the ledger", List.of(Permission.parse("read ledger"))));
        roles.put("taker", new RoleBook.CustomRole("Takes from the ledger", List.of(Permission.parse("take ledger any"))));
        roles.put("dropper", new RoleBook.CustomRole("Drops into the ledger",
                List.of(Permission.parse("write ledger own"))));
        roles.put("keeper", new RoleBook.CustomRole("Keeps the ledger",
                List.of(Permission.parse("read ledger"), Permission.parse("write ledger own"))));
        Map<String, RoleBook.SpaceRule> spaces = new LinkedHashMap<>();
        spaces.put("ledger", new RoleBook.SpaceRule("closed", null));
        Member f = fleet.get("f");
        f.warrants().writeBook("guarded", List.of(), roles, spaces);
        Member r = fleet.get("r");
        Member x = fleet.get("x");
        f.warrants().grant(WarrantRules.peerSubject(r.peer()), List.of("reader", "taker"),
                WarrantRules.DEFAULT_GRANT_LIFETIME);
        assertThat(await(BOUND, () -> fleet.honest().stream().allMatch(m -> {
            long now = System.currentTimeMillis();
            return m.warrants().index().bookVersion(now) == 1 && m.warrants().index().peerReads(r.peer(), "ledger", now)
                    && !m.warrants().index().peerReads(x.peer(), "ledger", now);
        }))).as("every honest Java member counts book v1 and r's grant").isTrue();
        assertThat(await(BOUND, () -> x.space(WarrantRules.SPACE).knownEntries() >= 2))
                .as("the spoiler holds the book and the grant, to serve the worker that dials it").isTrue();
    }

    private static String hint(Member founder, String subject, String role) {
        RoleGrant grant = founder.warrants().signGrant(subject, List.of(role), WarrantRules.DEFAULT_GRANT_LIFETIME);
        return WarrantRules.hint(List.of(grant));
    }

    private static void witness(Seen seen, byte[] frame, List<String> ids) {
        seen.frames.incrementAndGet();
        if (contains(frame, LEDGER_BYTES)) {
            seen.namingLedger.incrementAndGet();
        }
        if (contains(frame, SECRET_BYTES)) {
            seen.carryingSecret.incrementAndGet();
        }
        if (contains(frame, JAVA_SECRET_BYTES)) {
            seen.carryingJavaSecret.incrementAndGet();
        }
        for (String id : ids) {
            if (contains(frame, id.getBytes(StandardCharsets.UTF_8))) {
                seen.namingId.incrementAndGet();
                break;
            }
        }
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

    private static boolean holds(Member m, String entryId) {
        return m.space("ledger").recordOf(EntryId.of(entryId), true).isPresent();
    }

    private static long sum(List<Member> holders, String kind) {
        return holders.stream().mapToLong(h -> h.runtime().gossip().withheld().getOrDefault(kind, 0L)).sum();
    }

    private static Map<String, Long> counts(List<Member> holders) {
        Map<String, Long> out = new LinkedHashMap<>();
        for (String kind : List.of("pull", "digest", "fetch", "payload", "want", "audit")) {
            out.put(kind, sum(holders, kind));
        }
        return out;
    }

    private static byte[] seed(String name) {
        return Digests.sha256(("aspace-read-secrecy-xlang-" + name).getBytes(StandardCharsets.UTF_8));
    }

    private static PeerIdentity identity(byte[] seed) {
        return PeerIdentity.of(Ed25519.fromSeed(seed));
    }

    private static List<String> texts(JsonNode array) {
        List<String> out = new ArrayList<>();
        if (array != null) {
            array.forEach(n -> out.add(n.asText()));
        }
        return out;
    }

    /** Waits until the condition holds, re-checking it whenever a worker speaks or 25 ms pass. */
    private boolean await(Duration bound, BooleanSupplier until) throws InterruptedException {
        long end = System.nanoTime() + bound.toNanos();
        while (!until.getAsBoolean()) {
            long left = end - System.nanoTime();
            if (left <= 0) {
                return false;
            }
            synchronized (signal) {
                signal.wait(Math.max(1, Math.min(POLL_MILLIS, left / 1_000_000L)));
            }
        }
        return true;
    }

    private void signal() {
        synchronized (signal) {
            signal.notifyAll();
        }
    }

    // ------------------------------------------------------------------ the workers

    private Worker launch(Lang lang, String role, Member seedMember, byte[] seed, String hint) throws IOException {
        List<String> command = new ArrayList<>(lang.launcher());
        command.addAll(List.of("127.0.0.1", String.valueOf(seedMember.port()), fleet.groupAd.group().value(),
                WarrantsSpoilers.Cast.peer(cast.founder).value(), HexFormat.of().formatHex(seed), "honest", hint, "240"));
        Files.createDirectories(LOGS);
        Path log = LOGS.resolve(testName + "-" + lang.name() + "-" + role + ".log");
        Process process = new ProcessBuilder(command).directory(lang.cwd().toFile()).redirectErrorStream(true).start();
        Worker worker = new Worker(lang.name() + "/" + role, process, log);
        workers.add(worker);
        return worker;
    }

    /** A worker process: its JSON events, in order, and its whole output in its log. */
    private final class Worker implements AutoCloseable {
        private final String name;
        private final Process process;
        private final List<JsonNode> events = new ArrayList<>();
        private int consumed;
        private final Writer stdin;

        Worker(String name, Process process, Path log) throws IOException {
            this.name = name;
            this.process = process;
            this.stdin = new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8));
            Writer out = Files.newBufferedWriter(log, StandardCharsets.UTF_8);
            Thread reader = new Thread(() -> read(out), "read-secrecy-xlang-" + name);
            reader.setDaemon(true);
            reader.start();
        }

        private void read(Writer out) {
            try (out; BufferedReader in = new BufferedReader(new InputStreamReader(process.getInputStream(),
                    StandardCharsets.UTF_8))) {
                for (String line = in.readLine(); line != null; line = in.readLine()) {
                    out.write(line);
                    out.write('\n');
                    out.flush();
                    if (line.startsWith("{")) {
                        JsonNode event = JSON.readTree(line);
                        synchronized (events) {
                            events.add(event);
                        }
                        signal();
                    }
                }
            } catch (IOException e) {
                // the process ended; await reports what never arrived
            } finally {
                signal();
            }
        }

        Worker send(String command) throws IOException {
            stdin.write(command);
            stdin.write('\n');
            stdin.flush();
            return this;
        }

        JsonNode await(String event, Duration bound) throws InterruptedException {
            return await(e -> event.equals(e.path("event").asText()), bound);
        }

        /** The next event, after those already taken, that matches; fails when the bound passes first. */
        JsonNode await(Predicate<JsonNode> match, Duration bound) throws InterruptedException {
            JsonNode[] found = new JsonNode[1];
            boolean arrived = ReadSecrecyCrossLanguageTest.this.await(bound, () -> {
                synchronized (events) {
                    for (int i = consumed; i < events.size(); i++) {
                        if (match.test(events.get(i))) {
                            consumed = i + 1;
                            found[0] = events.get(i);
                            return true;
                        }
                    }
                    return false;
                }
            });
            assertThat(arrived).as("%s: the awaited event arrived (alive %s, events %s)", name, process.isAlive(),
                    events).isTrue();
            return found[0];
        }

        @Override
        public void close() {
            try {
                if (process.isAlive()) {
                    send("exit");
                }
            } catch (IOException e) {
                // already gone
            }
            try {
                if (!process.waitFor(10, TimeUnit.SECONDS)) {
                    process.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                process.destroyForcibly();
            }
        }
    }

    // ------------------------------------------------------------------ the clients

    private static void require(boolean condition, String why) {
        if (Boolean.getBoolean("warrants.xlang.required")) {
            assertThat(condition).as(why).isTrue();
        }
        Assumptions.assumeTrue(condition, why);
    }

    private static boolean runs(List<String> command, Path cwd) {
        try {
            Process probe = new ProcessBuilder(command).directory(cwd.toFile()).redirectErrorStream(true).start();
            probe.getInputStream().transferTo(java.io.OutputStream.nullOutputStream());
            return probe.waitFor(30, TimeUnit.SECONDS) && probe.exitValue() == 0;
        } catch (IOException | InterruptedException e) {
            return false;
        }
    }

    private static Lang python() {
        Path dir = ROOT.resolve("agentspaces-python");
        Path venv = dir.resolve(".venv/bin/python");
        String python = System.getenv().getOrDefault("PYTHON", Files.isExecutable(venv) ? venv.toString() : "python3");
        require(Files.exists(dir.resolve("demo_warrants_worker.py")), "the python worker at " + dir);
        require(runs(List.of(python, "-c", "import cryptography, agentspaces"), dir), python + " with cryptography");
        return new Lang("python", List.of(python, "demo_warrants_worker.py"), dir);
    }

    private static Lang ruby() {
        Path dir = ROOT.resolve("agentspaces-rb/examples/ruby-fleet");
        String ruby = System.getenv().getOrDefault("RUBY",
                Files.exists(Path.of("/opt/homebrew/opt/ruby/bin/ruby")) ? "/opt/homebrew/opt/ruby/bin/ruby" : "ruby");
        require(Files.exists(dir.resolve("warrants_worker.rb")), "the ruby worker at " + dir);
        require(runs(List.of(ruby, "-e", "exit(RUBY_VERSION >= '3.3' ? 0 : 1)"), dir), ruby + " 3.3 or newer");
        return new Lang("ruby", List.of(ruby, "warrants_worker.rb"), dir);
    }

    private static Lang rust() {
        Path dir = ROOT.resolve("agentspaces-rust");
        Path bin = dir.resolve("target/debug/examples/warrants_worker");
        require(Files.isExecutable(bin),
                "the rust worker built (cargo build -p agentspaces --example warrants_worker) at " + bin);
        return new Lang("rust", List.of(bin.toString()), dir);
    }

    private static Lang typescript() {
        Path dir = ROOT.resolve("agentspaces-typescript");
        Path js = dir.resolve("build/demo/warrants-worker.js");
        require(Files.exists(js), "the typescript client built (npm run build) at " + js);
        require(runs(List.of("node", "--version"), dir), "node on the PATH");
        return new Lang("typescript", List.of("node", js.toString()), dir);
    }
}
