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
import ai.badmonkey.agentspaces.connect.SchemaRenderings;
import ai.badmonkey.agentspaces.discovery.AdCache;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.GroupRuntime;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.peering.transport.TcpTransport;
import ai.badmonkey.agentspaces.space.replicated.ReplicatedSpace;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The canonical forms across languages (SPEC §6.1a, the same canonical bytes in every client): Python
 * ({@code agentspaces-python/tests/workers/schema_worker.py}) and TypeScript
 * ({@code packages/connect/build/test/workers/schema-worker.js}) hold Malli, Avro (L10), Iceberg and CSVW as canonical
 * forms beside JSON Schema, with Java's bytes:
 * <ul>
 *   <li>every fixture of this module digests, canonicalizes and maps to JSON Schema in each port exactly as
 *       {@link SchemaForms} does here; Parquet and Turtle stay Java's, so the ports report them not held;</li>
 *   <li>a Java host serves a schema card of each of the four forms and each port's reader verifies it by query, with
 *       Java's digest and Java's JSON Schema;</li>
 *   <li>a Python host and a TypeScript host serve the same four, and a Java reader verifies their cards.</li>
 * </ul>
 * Needs the Python client's virtualenv ({@code PYTHON}, else {@code agentspaces-python/.venv}, else {@code /tmp/aspace-venv4}) and Node with the built
 * connect package; skipped otherwise unless {@code -Dtsclient.required=true}. No sleeps: cards are awaited on the
 * discovery cache's change signal and the workers' lines on a condition.
 */
class SchemaFormsCrossLanguageTest {

    private static final Path ROOT = Path.of("").toAbsolutePath().getParent().getParent();
    private static final Path PYTHON_DIR = ROOT.resolve("agentspaces-python");
    private static final Path PYTHON_WORKER = PYTHON_DIR.resolve("tests/workers/schema_worker.py");
    /** PYTHON, else the Python port's own virtualenv (agentspaces-python/.venv), else /tmp/aspace-venv4 (2026-12-20). */
    private static final String PYTHON = System.getenv().getOrDefault("PYTHON",
            Files.isExecutable(PYTHON_DIR.resolve(".venv/bin/python")) ? PYTHON_DIR.resolve(".venv/bin/python").toString()
                    : "/tmp/aspace-venv4/bin/python");
    private static final Path NODE_DIR = ROOT.resolve("agentspaces-typescript");
    private static final Path NODE_WORKER = NODE_DIR.resolve("packages/connect/build/test/workers/schema-worker.js");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String ICEBERG = "application/vnd.apache.iceberg.schema+json";
    private static final String CSVW = "application/csvm+json";
    private static final String PARQUET = "application/vnd.apache.parquet.schema";
    private static final String TURTLE = "text/turtle";
    /** A Malli document as a Clojure program writes it: comments, commas and layout are not part of its digest. */
    private static final String CLAIM_MALLI = """
            ;; a claim (D24)
            [:map {:closed true}
             [:claimId [:and :string [:re "^C-[0-9]+$"]]]
             [:amount [:string {:json-schema/format "decimal"}]]
             [:qty {:optional true} [:int {:max 10, :min 0}]]
             [:score {:optional true} [number? {:min 1.0}]]
             [:status {:optional true} [:enum "Intake" "Closed"]]]
            """;

    /** The four forms the ports hold beside JSON Schema: name, IRI, form, file. */
    private static final String[][] SCHEMAS = {
            {"Claim", "urn:example:ClaimMalli", SchemaCard.MALLI, "claim.malli.edn"},
            {"Order", "urn:example:OrderAvro", SchemaCard.AVRO, "order.avsc"},
            {"Placed", "urn:example:OrderIceberg", ICEBERG, "order.iceberg.json"},
            {"Row", "urn:example:OrdersCsvw", CSVW, "orders.csvm.json"}};

    @TempDir
    Path dir;
    private PeerNode node;
    private ReplicatedSpace data;
    private DiscoveryService discovery;
    private PeerIdentity identity;
    private GroupId groupId;
    private final List<ConnectorRuntime> runtimes = new ArrayList<>();
    private final List<Process> workers = new ArrayList<>();

    @AfterEach
    void tearDown() throws InterruptedException {
        for (Process worker : workers) {
            worker.destroy();
            worker.waitFor(5, TimeUnit.SECONDS);
            worker.destroyForcibly();
        }
        runtimes.forEach(ConnectorRuntime::close);
        if (data != null) {
            data.close();
        }
        if (node != null) {
            node.close();
        }
    }

    // ------------------------------------------------------------------ the harness

    private static void require(boolean condition, String why) {
        if (Boolean.getBoolean("tsclient.required")) {
            assertThat(condition).as(why).isTrue();
        }
        Assumptions.assumeTrue(condition, why);
    }

    private static boolean runs(List<String> command, Path directory) {
        try {
            Process process = new ProcessBuilder(command).directory(directory.toFile()).redirectErrorStream(true).start();
            process.getInputStream().readAllBytes();
            return process.waitFor(30, TimeUnit.SECONDS) && process.exitValue() == 0;
        } catch (IOException | InterruptedException e) {
            return false;
        }
    }

    private static void requireWorkers() {
        require(Files.exists(PYTHON_WORKER) && runs(List.of(PYTHON, "-c", "import cryptography"), PYTHON_DIR),
                "the python schema worker and " + PYTHON + " with the cryptography package");
        require(Files.exists(NODE_WORKER), "the typescript connect package built (npm run build in packages/connect)");
    }

    /** The two ports: name, interpreter, worker, working directory. */
    private static List<Object[]> ports() {
        return List.of(new Object[]{"python", PYTHON, PYTHON_WORKER, PYTHON_DIR}, new Object[]{"node", "node", NODE_WORKER, NODE_DIR});
    }

    private int seed(String founding) throws IOException {
        groupId = GroupId.fromFounding(founding.getBytes(StandardCharsets.UTF_8));
        GroupAdvertisement group = new GroupAdvertisement("aspace://" + groupId.value(), PeerIdentity.generate().peerId(), groupId,
                Instant.EPOCH, Duration.ofDays(365), founding, GroupAdvertisement.MembershipPolicy.OPEN,
                ConflictStrategyType.LEASE_RACE, GroupAdvertisement.GossipParameters.defaults());
        identity = PeerIdentity.generate();
        int port = ai.badmonkey.agentspaces.test.Ports.free();
        node = PeerNode.builder(identity).build();
        node.listen(new TcpTransport(), "127.0.0.1:" + port);
        GroupRuntime runtime = node.joinGroup(group, new GroupMembership.Config(Duration.ofSeconds(30), Duration.ofSeconds(2), 2),
                List.of());
        CborCodec codec = CborCodec.defaultCodec();
        discovery = new DiscoveryService(runtime, new AdCache(codec, Clock.systemUTC()), codec, identity.peerId());
        data = DataSpaces.builder(runtime, DataSpaces.DEFAULT_NAME, identity, "java").settleWindow(Duration.ofMillis(150)).build();
        node.startTicking(Duration.ofMillis(250));
        return port;
    }

    /** The worker's stdout lines, kept and echoed; a waiter on a condition the reader thread signals. */
    private static final class Output {
        final List<String> lines = new ArrayList<>();
        final ReentrantLock lock = new ReentrantLock();
        final Condition changed = lock.newCondition();
        boolean ended;

        Output(Process process, String tag) {
            Thread.ofVirtual().start(() -> {
                try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        System.out.println("  [" + tag + "] " + line);
                        lock.lock();
                        try {
                            lines.add(line);
                            changed.signalAll();
                        } finally {
                            lock.unlock();
                        }
                    }
                } catch (IOException ignored) {
                    // the worker ended
                } finally {
                    lock.lock();
                    try {
                        ended = true;
                        changed.signalAll();
                    } finally {
                        lock.unlock();
                    }
                }
            });
        }

        /** Every JSON line printed before the first one {@code last} keeps, and that one. */
        List<JsonNode> awaitAll(Predicate<JsonNode> last, Duration timeout) throws InterruptedException {
            long deadline = System.nanoTime() + timeout.toNanos();
            lock.lock();
            try {
                while (true) {
                    List<JsonNode> out = new ArrayList<>();
                    for (String line : lines) {
                        JsonNode node = parse(line);
                        if (node != null) {
                            out.add(node);
                            if (last.test(node)) {
                                return out;
                            }
                        }
                    }
                    long left = deadline - System.nanoTime();
                    if (ended || left <= 0) {
                        throw new AssertionError("the worker never printed what was awaited; output:\n" + String.join("\n", lines));
                    }
                    changed.awaitNanos(left);
                }
            } finally {
                lock.unlock();
            }
        }

        JsonNode await(Predicate<JsonNode> wanted, Duration timeout) throws InterruptedException {
            List<JsonNode> all = awaitAll(wanted, timeout);
            return all.get(all.size() - 1);
        }

        private static JsonNode parse(String line) {
            try {
                return line.startsWith("{") ? JSON.readTree(line) : null;
            } catch (IOException e) {
                return null;
            }
        }
    }

    private AssetCard awaitCard(Predicate<AssetCard> wanted, Duration timeout) throws Exception {
        Semaphore changed = new Semaphore(0);
        long deadline = System.nanoTime() + timeout.toNanos();
        try (AutoCloseable ignored = discovery.onChange(changed::release)) {
            while (true) {
                Optional<AssetCard> found = discovery.find(AssetCard.class, wanted::test).stream().findFirst();
                if (found.isPresent()) {
                    return found.get();
                }
                long left = deadline - System.nanoTime();
                assertThat(left).as("a card arrived in time").isPositive();
                changed.tryAcquire(left, TimeUnit.NANOSECONDS);
            }
        }
    }

    private Process start(List<String> command, Path directory) throws IOException {
        Process process = new ProcessBuilder(command).directory(directory.toFile()).redirectErrorStream(true).start();
        workers.add(process);
        return process;
    }

    /** The documents of the four schemas, and {@code request.json} naming them and the vectors, in {@link #dir}. */
    private void writeRequest(List<Map<String, String>> vectors) throws IOException {
        Files.writeString(dir.resolve("claim.malli.edn"), CLAIM_MALLI);
        for (String file : List.of("order.avsc", "policy.avsc", "order.iceberg.json", "orders.csvm.json", "order.parquet.txt",
                "claim.ttl", "claim.schema.json")) {
            Files.writeString(dir.resolve(file), Fixtures.text(file));
        }
        List<Map<String, String>> schemas = new ArrayList<>();
        for (String[] s : SCHEMAS) {
            schemas.add(Map.of("name", s[0], "iri", s[1], "form", s[2], "file", s[3]));
        }
        Map<String, Object> request = new LinkedHashMap<>();
        request.put("vectors", vectors);
        request.put("schemas", schemas);
        Files.writeString(dir.resolve("request.json"), JSON.writeValueAsString(request));
    }

    private String document(String file) throws IOException {
        return Files.readString(dir.resolve(file));
    }

    /** The JSON Schema Java derives from a document, as canonical JSON, or null when the form maps to none. */
    private static String javaSchema(String form, String text) {
        try {
            return SchemaForms.canonical(form).jsonSchema(text).map(SchemaCards::canonicalJson).orElse(null);
        } catch (IllegalArgumentException none) {
            return null;
        }
    }

    // ------------------------------------------------------------------ the vectors

    @Test
    @Timeout(120)
    void everyFormDigestsAndMapsInPythonAndTypeScriptAsJavaDoes() throws Exception {
        requireWorkers();
        String[][] vectors = {{"claim.malli.edn", SchemaCard.MALLI}, {"order.avsc", SchemaCard.AVRO}, {"policy.avsc", SchemaCard.AVRO},
                {"order.iceberg.json", ICEBERG}, {"orders.csvm.json", CSVW}, {"claim.schema.json", SchemaCard.CANONICAL},
                {"order.parquet.txt", PARQUET}, {"claim.ttl", TURTLE}};
        List<Map<String, String>> listed = new ArrayList<>();
        for (String[] v : vectors) {
            listed.add(Map.of("file", v[0], "form", v[1]));
        }
        writeRequest(listed);
        for (Object[] port : ports()) {
            Process worker = start(List.of((String) port[1], port[2].toString(), "forms", dir.toString()), (Path) port[3]);
            List<JsonNode> lines = new Output(worker, port[0] + " forms").awaitAll(n -> "done".equals(n.path("event").asText()),
                    Duration.ofSeconds(60));
            Map<String, JsonNode> byFile = new LinkedHashMap<>();
            lines.stream().filter(n -> n.has("file")).forEach(n -> byFile.put(n.path("file").asText(), n));
            assertThat(byFile).as(port[0] + " answered every vector").hasSize(vectors.length);
            for (String[] v : vectors) {
                JsonNode line = byFile.get(v[0]);
                String why = port[0] + " " + v[0] + ": " + line;
                String text = document(v[0]);
                if (v[1].equals(PARQUET) || v[1].equals(TURTLE)) {
                    assertThat(line.path("held").asBoolean()).as("Parquet and Turtle stay Java's: " + why).isFalse();
                    continue;
                }
                assertThat(line.path("held").asBoolean()).as(why).isTrue();
                assertThat(line.path("digest").asText()).as(why).isEqualTo(SchemaForms.digest(v[1], text));
                assertThat(line.path("canonical").asText()).as(why).isEqualTo(SchemaForms.canonicalText(v[1], text));
                String mapped = javaSchema(v[1], text);
                assertThat(line.path("jsonSchema").isNull() ? null : line.path("jsonSchema").asText()).as(why).isEqualTo(mapped);
                if (v[1].equals(SchemaCard.CANONICAL)) {
                    assertThat(line.path("malli").asText()).as(why).isEqualTo(SchemaRenderings.malli(SchemaCards.parse(text)));
                }
            }
            assertThat(worker.waitFor(30, TimeUnit.SECONDS)).isTrue();
            assertThat(worker.exitValue()).isZero();
        }
    }

    // ------------------------------------------------------------------ a Java host, the ports' readers

    @Test
    @Timeout(240)
    void pythonAndTypeScriptReadersVerifyAJavaHostsCardOfEveryForm() throws Exception {
        requireWorkers();
        writeRequest(List.of());
        int port = seed("schema-forms-java-host-v1");
        List<SchemaCards.Schema> schemas = new ArrayList<>();
        for (String[] s : SCHEMAS) {
            schemas.add(SchemaCards.Schema.of(s[0], s[1], "1", s[2], document(s[3]), List.of(), ""));
        }
        ConnectorRuntime server = new ConnectorRuntime(data, discovery, identity, "java-forms-schemas",
                new SchemaCards.Server(() -> schemas, Duration.ofHours(1), SchemaForms.renderers()), groupId,
                Clock.systemUTC(), Duration.ofMinutes(1));
        runtimes.add(server);
        server.start();
        for (Object[] reader : ports()) {
            Process worker = start(List.of((String) reader[1], reader[2].toString(), "127.0.0.1", String.valueOf(port),
                    "schema-forms-java-host-v1", "read-forms", dir.toString(), "120"), (Path) reader[3]);
            JsonNode report = new Output(worker, reader[0] + " reader").await(n -> n.has("ok"), Duration.ofSeconds(150));
            String why = reader[0] + ": " + report;
            assertThat(report.path("ok").asBoolean()).as(why).isTrue();
            for (int i = 0; i < SCHEMAS.length; i++) {
                JsonNode card = report.path("cards").get(i);
                SchemaCards.Schema s = schemas.get(i);
                assertThat(card.path("iri").asText()).as(why).isEqualTo(s.ref().iri());
                assertThat(card.path("digest").asText()).as("Java's digest: " + why).isEqualTo(s.ref().digest());
                assertThat(card.path("form").asText()).as(why).isEqualTo(s.form());
                assertThat(card.path("jsonSchema").asText()).as("Java's JSON Schema: " + why)
                        .isEqualTo(SchemaCards.canonicalJson(s.document()));
                assertThat(card.path("text").asText()).as("the publisher's own text: " + why).isEqualTo(s.text());
            }
            assertThat(worker.waitFor(30, TimeUnit.SECONDS)).isTrue();
            assertThat(worker.exitValue()).as(why).isZero();
        }
        assertThat(server.executed()).as("the readers' document queries reached the Java host").isPositive();
    }

    // ------------------------------------------------------------------ the ports' hosts, a Java reader

    @Test
    @Timeout(240)
    void aJavaReaderVerifiesPythonAndTypeScriptHostsCardsOfEveryForm() throws Exception {
        requireWorkers();
        writeRequest(List.of());
        int port = seed("schema-forms-ports-host-v1");
        DataQueryClient client = new DataQueryClient(data, "java-forms-reader");
        for (Object[] host : ports()) {
            Process worker = start(List.of((String) host[1], host[2].toString(), "127.0.0.1", String.valueOf(port),
                    "schema-forms-ports-host-v1", "serve-forms", dir.toString(), "180"), (Path) host[3]);
            Output output = new Output(worker, host[0] + " host");
            JsonNode up = output.await(n -> "up".equals(n.path("event").asText()), Duration.ofSeconds(60));
            String peer = up.path("peerId").asText();
            SchemaCards resolver = new SchemaCards(SchemaCards.Cards.of(discovery, Duration.ofSeconds(5)), null,
                    SchemaCards.Querier.of(client, Duration.ofSeconds(60)), null, p -> p.value().equals(peer));
            for (String[] s : SCHEMAS) {
                String why = host[0] + " host " + peer + " " + s[1];
                String text = document(s[3]);
                String digest = SchemaForms.digest(s[2], text);
                assertThat(up.path("digests").path(s[1]).asText()).as("the port's digest is Java's: " + why).isEqualTo(digest);
                AssetCard card = awaitCard(c -> c.issuer().value().equals(peer) && ("schema:" + s[1] + "@1").equals(c.shape()),
                        Duration.ofSeconds(60));
                assertThat(card.access()).as(why).containsEntry("form", s[2]).containsEntry("digest", digest);
                Optional<SchemaCards.Resolved> resolved = resolver.verify(card);
                assertThat(resolved).as(why + " " + resolver.findings()).isPresent();
                assertThat(SchemaCards.canonicalJson(resolved.get().schema())).as(why).isEqualTo(javaSchema(s[2], text));
                assertThat(resolved.get().renderings()).as(why).containsEntry(s[2], text);
            }
            try (Writer stdin = new OutputStreamWriter(worker.getOutputStream(), StandardCharsets.UTF_8)) {
                stdin.write("stop\n");
            }
            JsonNode done = output.await(n -> "done".equals(n.path("event").asText()), Duration.ofSeconds(30));
            assertThat(done.path("schemaQueries").asInt()).as(host[0] + ": the port answered the reads").isPositive();
            assertThat(worker.waitFor(30, TimeUnit.SECONDS)).isTrue();
            assertThat(worker.exitValue()).isZero();
        }
    }
}
