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
import ai.badmonkey.agentspaces.api.space.EntryHandle;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.warrants.Permission;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.crypto.Digests;
import ai.badmonkey.agentspaces.common.crypto.Ed25519;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.node.GroupFounding;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.node.SignedGroupAdvertisement;
import ai.badmonkey.agentspaces.spoilers.warrants.WarrantsTcpFleet.Member;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Assumptions;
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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The cross-language warranted group (srad/authorization.md AZ-G-07, AZ-J-08; phase 2): a Java founder on real TCP
 * signs and writes role book v1, and a worker process of each client, Python, Ruby, Rust and TypeScript, joins the
 * group with {@code wire.authz=1} and its grant in the {@code aspace:roles} hint. For each language the test proves:
 *
 * <ol>
 *   <li>the worker is admitted by the Java admitters ({@code PeerNode.requireMemberHint}), and the Java replicas count
 *       its hinted grant; a worker without the hint is not admitted ({@link #aWorkerWithoutTheAuthzHintIsNotAdmitted},
 *       Python);</li>
 *   <li>a write the book allows (a {@code Receipt#v1} into the {@code closed} ledger, which only role {@code scribe}
 *       may write) lands at the Java replicas;</li>
 *   <li>a forbidden write (a {@code Note#v1} into the ledger) is refused by the worker before anything is sent: the
 *       worker reports the refusal, and the Java spoiler, which admits everything it receives, never holds it;</li>
 *   <li>a write that bypasses the worker's own check (the worker script's {@code spoiler} mode) is dropped by every
 *       honest Java replica, counted;</li>
 *   <li>the worker's own replica refuses a forbidden entry the Java spoiler writes (a {@code chat} line carrying the
 *       attested tag {@code subject}, counted {@code stamp}) and holds the allowed one (a {@code results} entry).</li>
 * </ol>
 *
 * <p>The fleet is {@link WarrantsTcpFleet#founded}: a signed founding on the system clock, because the workers run on
 * the wall clock and the Rust client joins only a signed founding, by GroupID. Members {@code f} (the founder, honest),
 * {@code m} (honest) and {@code x} (a spoiler: its replicas admit everything, as a patched peer's would). Each worker
 * dials {@code x}, so the spoiler's forbidden entry reaches the worker's replica. Since D29 (read secrecy, SPEC §7.5a)
 * the closed ledger is served only to its readers, and the scribe, which writes it without read, is a drop box that
 * pushes its receipts to readers alone (D29b) through no member without read (D29c): {@code m} and {@code x} hold role
 * {@code auditor} ({@code read ledger}), so the receipt reaches {@code x} and every honest Java replica reads it. No sleeps: the test waits on the
 * workers' output lines and on conditions, re-checked whenever a worker speaks or 25 ms pass.
 *
 * <p>Prerequisites, skipped when missing unless {@code -Dwarrants.xlang.required=true}: a Python with the
 * {@code cryptography} package ({@code PYTHON}, else {@code agentspaces-python/.venv/bin/python}, else
 * {@code python3}); a Ruby 3.3 or newer ({@code RUBY}, Homebrew's, or {@code ruby}); the Rust example built
 * ({@code cargo build -p agentspaces --example warrants_worker} in {@code agentspaces-rust}); the TypeScript client
 * built ({@code npm run build} in {@code agentspaces-typescript}). Each worker's output is kept in
 * {@code target/warrants-xlang-logs/}.
 */
@Timeout(300)
class WarrantsCrossLanguageTest {

    private static final Path ROOT = Path.of("").toAbsolutePath().getParent().getParent();
    private static final Path LOGS = Path.of("target", "warrants-xlang-logs");
    private static final Duration BOUND = Duration.ofSeconds(60);
    private static final long POLL_MILLIS = 25;
    private static final Lease LEASE = Lease.of(Duration.ofMinutes(10));
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String SCRIBE = "scribe";
    private static final String AUDITOR = "auditor";

    private final WarrantsSpoilers.Cast cast = new WarrantsSpoilers.Cast();
    private final Object signal = new Object();
    private final List<Worker> workers = new ArrayList<>();
    private WarrantsTcpFleet fleet;
    private String testName;

    /** A line the Java spoiler writes into {@code chat}. */
    public record Line(String text) {
    }

    /** A result the Java spoiler writes into {@code results}. */
    public record Result(String text) {
    }

    /** One client: the command that starts its worker, before the worker's arguments, and where it runs. */
    private record Lang(String name, List<String> launcher, Path cwd) {
    }

    @BeforeEach
    void name(TestInfo info) {
        testName = info.getTestMethod().map(java.lang.reflect.Method::getName).orElse("test");
    }

    @AfterEach
    void tearDown() {
        workers.forEach(Worker::close);
        if (fleet != null) {
            fleet.close();
        }
    }

    @Test
    void aPythonWorkerIsJudgedAndJudgesInAJavaWarrantedGroup() throws Exception {
        scenario(python());
    }

    @Test
    void aRubyWorkerIsJudgedAndJudgesInAJavaWarrantedGroup() throws Exception {
        scenario(ruby());
    }

    @Test
    void aRustWorkerIsJudgedAndJudgesInAJavaWarrantedGroup() throws Exception {
        scenario(rust());
    }

    @Test
    void aTypeScriptWorkerIsJudgedAndJudgesInAJavaWarrantedGroup() throws Exception {
        scenario(typescript());
    }

    /**
     * AZ-J-08: a worker that does not advertise {@code wire.authz=1} is refused by the Java admitter it dials, and no
     * Java member admits it or holds its write, while a hinted worker started after it is admitted and its write lands.
     */
    @Test
    void aWorkerWithoutTheAuthzHintIsNotAdmitted() throws Exception {
        Lang lang = python();
        Logger jul = Logger.getLogger(PeerNode.class.getName());
        Level level = jul.getLevel();
        List<String> refusedCandidates = new CopyOnWriteArrayList<>();
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                String message = record.getMessage();
                if (message != null && message.contains("does not advertise " + WarrantRules.AUTHZ_HINT + "="
                        + WarrantRules.AUTHZ_HINT_VALUE)) {
                    refusedCandidates.add(message);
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
        jul.setLevel(Level.FINE);
        jul.addHandler(capture);
        try {
            startFleet();
            Member f = fleet.get("f");
            Member x = fleet.get("x");
            byte[] bareSeed = seed(lang.name() + "-nohint");
            PeerId bare = identity(bareSeed).peerId();
            Worker unhinted = launch(lang, "nohint", bareSeed, "-");
            unhinted.await("ready", BOUND);
            assertThat(await(BOUND, () -> refusedCandidates.stream().anyMatch(m -> m.contains(bare.display()))))
                    .as("the Java admitter refuses the candidate without wire.authz=1 (AZ-J-08)").isTrue();
            unhinted.send("write results Result#v1 written by a peer that was never admitted");
            String unadmitted = unhinted.await("wrote", BOUND).get("id").asText();

            byte[] hintedSeed = seed(lang.name() + "-hinted");
            PeerIdentity hintedId = identity(hintedSeed);
            RoleGrant grant = f.warrants().signGrant(WarrantRules.peerSubject(hintedId.peerId()), List.of(SCRIBE),
                    WarrantRules.DEFAULT_GRANT_LIFETIME);
            Worker hinted = launch(lang, "honest", hintedSeed, WarrantRules.hint(List.of(grant)));
            hinted.await("ready", BOUND);
            assertThat(await(BOUND, () -> fleet.members.values().stream()
                    .allMatch(member -> member.runtime().membership().member(hintedId.peerId()).isPresent())))
                    .as("the hinted worker started after it is admitted by every Java member").isTrue();
            hinted.await("book", BOUND);
            hinted.send("write results Result#v1 written by an admitted member");
            String admitted = hinted.await("wrote", BOUND).get("id").asText();
            assertThat(await(BOUND, () -> fleet.honest().stream().allMatch(m -> holds(m, "results", admitted))))
                    .as("the admitted member's write lands at every honest Java replica").isTrue();
            for (Member member : fleet.members.values()) {
                assertThat(member.runtime().membership().member(bare)).as(member.name() + " never admits it").isEmpty();
            }
            for (Member member : fleet.honest()) {
                assertThat(holds(member, "results", unadmitted)).as(member.name() + " holds no write of it").isFalse();
            }
            System.out.printf("AZ-J-08 %s: the worker without wire.authz=1 was refused by the Java admitter (%s);"
                    + " the hinted worker after it was admitted and its write landed%n", lang.name(), x.name());
        } finally {
            jul.removeHandler(capture);
            jul.setLevel(level);
        }
    }

    // ------------------------------------------------------------------ the scenario

    private void scenario(Lang lang) throws Exception {
        startFleet();
        Member f = fleet.get("f");
        Member x = fleet.get("x");

        byte[] honestSeed = seed(lang.name() + "-honest");
        PeerIdentity honestId = identity(honestSeed);
        RoleGrant grant = f.warrants().signGrant(WarrantRules.peerSubject(honestId.peerId()), List.of(SCRIBE),
                WarrantRules.DEFAULT_GRANT_LIFETIME);
        byte[] spoilerSeed = seed(lang.name() + "-spoiler");
        PeerIdentity spoilerId = identity(spoilerSeed);
        Worker honest = launch(lang, "honest", honestSeed, WarrantRules.hint(List.of(grant)));
        Worker spoiler = launch(lang, "spoiler", spoilerSeed, "-");

        // 1. Admitted by every Java admitter, which counts the grant its hint carries.
        AgentId agent = AgentId.parse(honest.await("ready", BOUND).get("agent").asText());
        assertThat(agent.peer()).isEqualTo(honestId.peerId());
        long joinStart = System.nanoTime();
        assertThat(await(BOUND, () -> fleet.members.values().stream()
                .allMatch(m -> m.runtime().membership().member(honestId.peerId()).isPresent())))
                .as("1: every Java member admits the %s worker (wire.authz=1)", lang.name()).isTrue();
        assertThat(await(BOUND, () -> fleet.honest().stream()
                .allMatch(m -> m.warrants().roles(agent).contains(SCRIBE))))
                .as("1: every honest Java replica counts the grant in the %s worker's aspace:roles hint", lang.name())
                .isTrue();
        long admittedMs = (System.nanoTime() - joinStart) / 1_000_000L;
        JsonNode book = honest.await("book", BOUND);
        assertThat(book.get("version").asLong()).as("the worker counts the founder's book").isEqualTo(1);
        assertThat(texts(book.get("roles"))).as("the worker counts its own hinted grant").contains(SCRIBE);

        // 3. A forbidden write is refused by the worker itself.
        honest.send("write ledger Note#v1 a note the book does not allow");
        JsonNode refused = honest.await(e -> "refused".equals(e.path("event").asText())
                || "wrote".equals(e.path("event").asText()), BOUND);
        assertThat(refused.get("event").asText()).as("3: the %s worker refuses the forbidden write locally: %s",
                lang.name(), refused).isEqualTo("refused");
        assertThat(refused.get("space").asText()).isEqualTo("ledger");

        // 2. A write the book allows lands at the Java replicas.
        honest.send("write ledger Receipt#v1 a receipt the scribe may write");
        String receipt = honest.await("wrote", BOUND).get("id").asText();
        assertThat(await(BOUND, () -> fleet.honest().stream().allMatch(m -> holds(m, "ledger", receipt))))
                .as("2: the %s worker's allowed write lands at every honest Java replica", lang.name()).isTrue();
        assertThat(await(BOUND, () -> holds(x, "ledger", receipt))).isTrue();
        // x admits everything it receives and the worker's link is to x, ahead of the receipt on that link: had the
        // refused note been sent, x would hold it too.
        assertThat(x.space("ledger").knownEntries()).as("3: nothing of the refused write was sent").isEqualTo(1);

        // 4. A write past the worker's own check is dropped by every honest Java replica.
        spoiler.await("ready", BOUND);
        assertThat(await(BOUND, () -> fleet.members.values().stream()
                .allMatch(m -> m.runtime().membership().member(spoilerId.peerId()).isPresent())))
                .as("the %s spoiler worker advertises wire.authz=1, so it is admitted", lang.name()).isTrue();
        Map<String, Long> before = new LinkedHashMap<>();
        fleet.honest().forEach(m -> before.put(m.name(), refusedWrites(m, "ledger")));
        spoiler.send("write ledger Note#v1 a note past the worker's own check");
        String bypassed = spoiler.await("wrote", BOUND).get("id").asText();
        assertThat(await(BOUND, () -> holds(x, "ledger", bypassed))).as("4: the bypassing write was sent").isTrue();
        assertThat(await(BOUND, () -> fleet.honest().stream()
                .allMatch(m -> refusedWrites(m, "ledger") > before.get(m.name()))))
                .as("4: every honest Java replica refuses the %s worker's bypassing write, counted", lang.name())
                .isTrue();
        for (Member m : fleet.honest()) {
            assertThat(holds(m, "ledger", bypassed)).as("4: %s drops it", m.name()).isFalse();
            assertThat(m.warrants().index().refusals().count("ledger", "write", "no-grant"))
                    .as("4: %s counts it no-grant", m.name()).isPositive();
        }

        // 5. The worker's own replica refuses the Java spoiler's forbidden entry and holds its allowed one.
        EntryHandle forbidden = x.space("chat").write(new Line("a line as if a door wrote it for a person"), LEASE,
                Map.of("subject", "person:ana"));
        EntryHandle allowed = x.space("results").write(new Result("a result any member may write"), LEASE);
        honest.send("expect results " + allowed.entryId().value() + " chat " + forbidden.entryId().value());
        JsonNode held = honest.await("expect", BOUND);
        assertThat(held.get("allowedHeld").asBoolean()).as("5: the %s worker holds the allowed entry: %s",
                lang.name(), held).isTrue();
        assertThat(held.get("forbiddenHeld").asBoolean()).as("5: the %s worker does not hold the forbidden entry: %s",
                lang.name(), held).isFalse();
        assertThat(held.get("refusals").path("chat|write|stamp").asLong())
                .as("5: the %s worker's replica refused it, counting stamp: %s", lang.name(), held).isPositive();
        assertThat(await(BOUND, () -> fleet.honest().stream()
                .allMatch(m -> m.warrants().index().refusals().count("chat", "write", "stamp") > 0)))
                .as("the honest Java replicas refuse it too").isTrue();
        for (Member m : fleet.honest()) {
            assertThat(holds(m, "chat", forbidden.entryId().value())).isFalse();
        }

        honest.send("exit");
        spoiler.send("exit");
        honest.await("done", BOUND);
        spoiler.await("done", BOUND);
        System.out.printf("warrants %s: admitted and its grant counted in %d ms; local refusal; receipt landed;"
                + " bypassing write dropped by %d honest Java replicas; its replica refused the spoiler's line"
                + " (stamp)%n",
                lang.name(), admittedMs, fleet.honest().size());
    }

    // ------------------------------------------------------------------ the fleet

    /** f the founder, m an honest member, x a spoiler, on TCP; then f writes role book v1 and the members count it. */
    private void startFleet() throws Exception {
        SignedGroupAdvertisement founding = GroupFounding.found(PeerIdentity.of(cast.founder), "warrants-xlang",
                GroupAdvertisement.MembershipPolicy.OPEN, ConflictStrategyType.LEASE_RACE,
                GroupAdvertisement.GossipParameters.defaults(), Instant.now().truncatedTo(ChronoUnit.MILLIS),
                Duration.ofDays(365));
        fleet = WarrantsTcpFleet.founded(cast, founding);
        fleet.add("f", PeerIdentity.of(cast.founder), false);
        fleet.add("m", PeerIdentity.of(cast.member), false);
        fleet.add("x", PeerIdentity.of(cast.spoiler), true);
        assertThat(await(BOUND, fleet::formed)).as("the Java fleet forms on TCP").isTrue();
        Map<String, RoleBook.CustomRole> roles = Map.of(SCRIBE, new RoleBook.CustomRole(
                "Writes receipts into the ledger",
                List.of(Permission.parse("write ledger/Receipt#v1 own"))), AUDITOR, new RoleBook.CustomRole(
                "Reads the ledger", List.of(Permission.parse("read ledger"))));
        Map<String, RoleBook.SpaceRule> spaces = new LinkedHashMap<>();
        spaces.put("ledger", new RoleBook.SpaceRule("closed", null));
        spaces.put("results", new RoleBook.SpaceRule("guarded", null));
        spaces.put("chat", new RoleBook.SpaceRule("guarded", List.of("subject")));
        fleet.get("f").warrants().writeBook("guarded", List.of(), roles, spaces);
        // the spoiler's replicas admit without judging, so only the honest members' indexes count the book
        assertThat(await(BOUND, () -> fleet.honest().stream()
                .allMatch(m -> m.warrants().index().bookVersion(System.currentTimeMillis()) == 1)))
                .as("every honest Java member counts book v1").isTrue();
        assertThat(await(BOUND, () -> fleet.get("x").space(WarrantRules.SPACE).knownEntries() >= 1))
                .as("the spoiler holds the book, to serve the workers that dial it").isTrue();
        // D29 (SPEC §7.5a Read secrecy): the closed ledger is served only to its readers. The scribe worker writes
        // without read, so it is a drop box (D29b) that pushes its receipts to readers alone, and no frame of the
        // ledger crosses a member without read (D29c). Its seed x and the honest member m therefore read the ledger,
        // so the receipt reaches x, and "every honest Java replica" stays every reader.
        Member f = fleet.get("f");
        for (String reader : List.of("m", "x")) {
            f.warrants().grant(WarrantRules.peerSubject(fleet.get(reader).peer()), List.of(AUDITOR),
                    WarrantRules.DEFAULT_GRANT_LIFETIME);
        }
        assertThat(await(BOUND, () -> fleet.honest().stream().allMatch(m -> List.of("f", "m", "x").stream()
                .allMatch(r -> m.warrants().index().peerReads(fleet.get(r).peer(), "ledger",
                        System.currentTimeMillis())))))
                .as("every honest Java member counts f, m and x as readers of the ledger").isTrue();
    }

    private static boolean holds(Member m, String space, String entryId) {
        return m.space(space).recordOf(EntryId.of(entryId)).isPresent();
    }

    private static long refusedWrites(Member m, String space) {
        return m.warrants().index().refusals().counts().entrySet().stream()
                .filter(e -> e.getKey().startsWith(space + "|write|")).mapToLong(Map.Entry::getValue).sum();
    }

    private static byte[] seed(String name) {
        return Digests.sha256(("aspace-warrants-xlang-" + name).getBytes(StandardCharsets.UTF_8));
    }

    private static PeerIdentity identity(byte[] seed) {
        return PeerIdentity.of(Ed25519.fromSeed(seed));
    }

    private static List<String> texts(JsonNode array) {
        List<String> out = new ArrayList<>();
        array.forEach(n -> out.add(n.asText()));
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

    private Worker launch(Lang lang, String mode, byte[] seed, String hint) throws IOException {
        List<String> command = new ArrayList<>(lang.launcher());
        command.addAll(List.of("127.0.0.1", String.valueOf(fleet.get("x").port()), fleet.groupAd.group().value(),
                WarrantsSpoilers.Cast.peer(cast.founder).value(), HexFormat.of().formatHex(seed), mode, hint, "240"));
        Files.createDirectories(LOGS);
        Path log = LOGS.resolve(testName + "-" + lang.name() + "-" + mode + ".log");
        Process process = new ProcessBuilder(command).directory(lang.cwd().toFile()).redirectErrorStream(true).start();
        Worker worker = new Worker(lang.name() + "/" + mode, process, log);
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
            Thread reader = new Thread(() -> read(out), "warrants-xlang-" + name);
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

        void send(String command) throws IOException {
            stdin.write(command);
            stdin.write('\n');
            stdin.flush();
        }

        JsonNode await(String event, Duration bound) throws InterruptedException {
            return await(e -> event.equals(e.path("event").asText()), bound);
        }

        /** The next event, after those already taken, that matches; fails when the bound passes first. */
        JsonNode await(Predicate<JsonNode> match, Duration bound) throws InterruptedException {
            JsonNode[] found = new JsonNode[1];
            boolean arrived = WarrantsCrossLanguageTest.this.await(bound, () -> {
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
