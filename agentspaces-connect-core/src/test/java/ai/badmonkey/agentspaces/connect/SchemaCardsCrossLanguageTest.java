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
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.Item;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;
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

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.math.BigDecimal;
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
 * Schema cards across languages (srad/a2ui-remix.md §6.3.6 L5, §10.21): a Java connector host publishes a typed asset
 * that conforms to two schemas and, beside it, their schema cards ({@link SchemaCards.Server} in a second
 * {@link ConnectorRuntime}, as {@code ConnectorHost} runs it), and a Python reader
 * ({@code agentspaces-python/tests/workers/schema_worker.py}) and a TypeScript reader
 * ({@code packages/connect/build/test/workers/schema-worker.js}) each query typed items, resolve and verify the schema card
 * by query to its issuer, check the result clean, choose the second schema through {@code accepts}, are refused an
 * unlisted one with {@code unknown-schema}, and read the Malli and JSON-LD renderings the Java host derives. The reverse:
 * a Python host and a TypeScript host serve the same two schemas, and a Java reader verifies their cards, finds their
 * digests equal to the ones Java computes, chooses a schema, is refused an unlisted one, and reads renderings byte-equal
 * to {@link SchemaRenderings}'. And with no network, each port's canonical EDN, its Malli to JSON Schema mapping and
 * its Malli rendering of whole double bounds are Java's bytes (srad/a2ui-remix.md §6.8). Needs the Python client's virtualenv ({@code PYTHON}, else {@code agentspaces-python/.venv}, else {@code /tmp/aspace-venv4})
 * and Node with the built connect package; skipped otherwise unless {@code -Dtsclient.required=true}. No sleeps: the
 * cards are awaited on the discovery cache's change signal and the workers' lines on a condition.
 */
class SchemaCardsCrossLanguageTest {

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

    /** The two schemas, the same documents the Python and TypeScript workers type with. */
    static final Map<String, Object> ORDER = SchemaCards.parse("""
            {"$id":"urn:example:Order","type":"object","additionalProperties":false,"required":["id","amount"],
             "properties":{"id":{"type":"string"},"amount":{"type":"string","format":"decimal"},
               "region":{"enum":["eu","us"]},"qty":{"type":"integer","minimum":0}}}""");
    static final Map<String, Object> ORDER_CENTS = SchemaCards.parse("""
            {"$id":"urn:example:OrderCents","title":"Order in cents","type":"object","required":["id","cents"],
             "properties":{"id":{"type":"string"},"cents":{"type":"integer"},"placed":{"type":"string","format":"date"}}}""");
    static final SchemaRef ORDER_REF = new SchemaRef("urn:example:Order", "1", SchemaCards.digest(ORDER));
    static final SchemaRef CENTS_REF = new SchemaRef("urn:example:OrderCents", "1", SchemaCards.digest(ORDER_CENTS));

    private PeerNode node;
    private ReplicatedSpace data;
    private DiscoveryService discovery;
    private PeerIdentity identity;
    private GroupId groupId;
    private final List<ConnectorRuntime> runtimes = new ArrayList<>();
    private final List<Process> workers = new ArrayList<>();

    /** A Java provider of the orders asset in either schema, counting the schemas it was asked to answer in. */
    static final class Orders implements AssetProvider, SchemaCards.Source {
        final List<String> asked = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final List<Map<String, Object>> rows = List.of(
                Map.of("id", "1", "amount", new BigDecimal("120.00"), "region", "eu", "qty", 2L),
                Map.of("id", "2", "amount", new BigDecimal("80.00"), "region", "us", "qty", 1L),
                Map.of("id", "3", "amount", new BigDecimal("45.50"), "region", "eu", "qty", 5L));

        @Override
        public List<SchemaCards.Schema> schemas() {
            return List.of(new SchemaCards.Schema("Order", ORDER_REF, ORDER, List.of("id"), "An order"),
                    new SchemaCards.Schema("OrderCents", CENTS_REF, ORDER_CENTS, List.of("id"), ""));
        }

        @Override
        public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
            Map<String, String> access = new LinkedHashMap<>();
            access.put("mode", "read-only");
            access.put("query", "aspace:cap/data-query");
            DataCard.declare(access, new SchemaRef(ORDER_REF.iri(), "1", ""), new SchemaRef(CENTS_REF.iri(), "1", ""));
            return List.of(new AssetCard("aspace://" + group.value() + "/asset/orders-java", issuer, group, now,
                    Duration.ofMinutes(15), "orders-java", "test://orders", "Orders from Java", "table:orders", "PT1M",
                    Map.of(), access));
        }

        @Override
        public QueryResult query(String asset, Map<String, String> parameters) {
            return queryItems(asset, parameters).toRows();
        }

        @Override
        public ItemsResult queryItems(String asset, Map<String, String> parameters) {
            return queryItems(asset, parameters, new SchemaRef(ORDER_REF.iri(), "1", ""));
        }

        @Override
        public ItemsResult queryItems(String asset, Map<String, String> parameters, SchemaRef schema) {
            asked.add(schema.iri());
            String region = parameters.get("region");
            List<Map<String, Object>> matched = rows.stream().filter(r -> region == null || region.equals(r.get("region"))).toList();
            if (schema.iri().equals(ORDER_REF.iri())) {
                return ItemsResult.of(ORDER_REF, matched.stream().map(r -> Item.of((String) r.get("id"), r)).toList(), null, null);
            }
            if (schema.iri().equals(CENTS_REF.iri())) {
                return ItemsResult.of(CENTS_REF, matched.stream().map(r -> Item.of((String) r.get("id"), Map.of("id", r.get("id"),
                        "cents", ((BigDecimal) r.get("amount")).movePointRight(2).longValueExact()))).toList(), null, null);
            }
            return AssetProvider.super.queryItems(asset, parameters, schema);
        }
    }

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

    private static void require(boolean condition, String why) {
        if (Boolean.getBoolean("tsclient.required")) {
            assertThat(condition).as(why).isTrue();
        }
        if (!condition) {
            // r4 item 15: a skip is said out loud; the gate (verify-all.sh) passes -Dtsclient.required=true to fail instead
            System.err.println("[SKIPPED] SchemaCardsCrossLanguageTest: needs " + why + " (pass -Dtsclient.required=true to fail instead)");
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

        JsonNode await(Predicate<JsonNode> wanted, Duration timeout) throws InterruptedException {
            long deadline = System.nanoTime() + timeout.toNanos();
            lock.lock();
            try {
                int seen = 0;
                while (true) {
                    for (; seen < lines.size(); seen++) {
                        JsonNode node = parse(lines.get(seen));
                        if (node != null && wanted.test(node)) {
                            return node;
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

        private static JsonNode parse(String line) {
            try {
                return line.startsWith("{") ? JSON.readTree(line) : null;
            } catch (IOException e) {
                return null;
            }
        }
    }

    /** The first card a predicate keeps once the discovery cache holds it, woken by the cache's change signal. */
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

    private static List<String> texts(JsonNode array) {
        List<String> out = new ArrayList<>();
        array.forEach(n -> out.add(n.asText()));
        return out;
    }

    // ------------------------------------------------------------------ canonical EDN and Malli, no network

    /** A JSON Schema whose bounds are whole doubles, which Java's Malli writes as {@code 1.0} (§6.8, item 5). */
    static final String BOUNDS = """
            {"$id": "urn:example:Bounds", "type": "object", "required": ["n"],
             "properties": {"n": {"type": "number", "minimum": 1.0, "maximum": 2.5},
                            "i": {"type": "integer", "minimum": 0, "maximum": 10},
                            "w": {"type": "number", "minimum": 0, "maximum": 100.0},
                            "e": {"enum": [1.0, 2, "x"]}, "c": {"const": 3.0}, "big": {"type": "number", "maximum": 1e10}}}""";

    /**
     * srad/a2ui-remix.md §6.8 (release 2 deferred items): Python and TypeScript hold Malli as a canonical form, with
     * Java's canonical EDN and Java's JSON Schema mapping, and render a whole double bound in Malli as Java does
     * ({@code 1.0}). Each worker, in its {@code forms} mode, reads the documents Java writes and prints what it computes.
     */
    @Test
    @Timeout(120)
    void pythonAndTypeScriptCanonicalEdnAndMalliAreJavasBytes(@org.junit.jupiter.api.io.TempDir Path dir) throws Exception {
        boolean python = Files.exists(PYTHON_WORKER) && runs(List.of(PYTHON, "-c", "import cryptography"), PYTHON_DIR);
        require(python, "the python schema worker and " + PYTHON + " with the cryptography package");
        require(Files.exists(NODE_WORKER), "the typescript connect package built (npm run build in packages/connect)");
        Path fixtures = Path.of("src/test/resources/schema-forms");
        Map<String, String> vectors = new LinkedHashMap<>();
        vectors.put("claim.malli.edn", SchemaCard.MALLI);
        vectors.put("values.edn", SchemaCard.MALLI);
        vectors.put("bounds.schema.json", SchemaCard.CANONICAL);
        vectors.put("order.schema.json", SchemaCard.CANONICAL);
        Files.copy(fixtures.resolve("claim.malli.edn"), dir.resolve("claim.malli.edn"));
        Files.copy(fixtures.resolve("values.edn"), dir.resolve("values.edn"));
        Files.writeString(dir.resolve("bounds.schema.json"), BOUNDS);
        Files.writeString(dir.resolve("order.schema.json"), SchemaCards.canonicalJson(ORDER));
        List<Map<String, String>> listed = new ArrayList<>();
        vectors.forEach((file, form) -> listed.add(Map.of("file", file, "form", form)));
        Files.writeString(dir.resolve("request.json"), JSON.writeValueAsString(Map.of("vectors", listed)));
        String[][] ports = {{"python", PYTHON, PYTHON_WORKER.toString()}, {"node", "node", NODE_WORKER.toString()}};
        for (String[] port : ports) {
            Process worker = start(List.of(port[1], port[2], "forms", dir.toString()), port[0].equals("python") ? PYTHON_DIR : NODE_DIR);
            Output output = new Output(worker, port[0] + " forms");
            output.await(n -> "done".equals(n.path("event").asText()), Duration.ofSeconds(60));
            for (Map.Entry<String, String> v : vectors.entrySet()) {
                JsonNode line = output.await(n -> v.getKey().equals(n.path("file").asText()), Duration.ofSeconds(5));
                String text = Files.readString(dir.resolve(v.getKey()));
                String why = port[0] + " " + v.getKey() + ": " + line;
                assertThat(line.path("digest").asText()).as(why).isEqualTo(SchemaForms.digest(v.getValue(), text));
                assertThat(line.path("canonical").asText()).as(why).isEqualTo(SchemaForms.canonicalText(v.getValue(), text));
                String mapped;
                try {
                    mapped = SchemaCards.canonicalJson(SchemaForms.canonical(v.getValue()).jsonSchema(text).orElseThrow());
                } catch (IllegalArgumentException none) {
                    mapped = null;   // values.edn is EDN, not a Malli schema
                }
                assertThat(line.path("jsonSchema").isNull() ? null : line.path("jsonSchema").asText()).as(why).isEqualTo(mapped);
                if (v.getValue().equals(SchemaCard.CANONICAL)) {
                    assertThat(line.path("malli").asText()).as("Java's Malli bytes: " + why)
                            .isEqualTo(SchemaRenderings.malli(SchemaCards.parse(text)));
                }
            }
            assertThat(worker.waitFor(30, TimeUnit.SECONDS)).isTrue();
            assertThat(worker.exitValue()).isZero();
        }
        assertThat(SchemaRenderings.malli(SchemaCards.parse(BOUNDS))).as("the vector holds whole doubles")
                .contains("{:min 1.0, :max 2.5}").contains(":max 100.0").contains("[:= 3.0]");
    }

    // ------------------------------------------------------------------ Java host, Python and TypeScript readers

    @Test
    @Timeout(240)
    void pythonAndTypeScriptReadersVerifyAJavaHostsSchemaCards() throws Exception {
        boolean python = Files.exists(PYTHON_WORKER) && runs(List.of(PYTHON, "-c", "import cryptography"), PYTHON_DIR);
        boolean typescript = Files.exists(NODE_WORKER);
        require(python, "the python schema worker and " + PYTHON + " with the cryptography package");
        require(typescript, "the typescript connect package built (npm run build in packages/connect)");
        int port = seed("schema-cards-java-host-v1");
        Orders orders = new Orders();
        ConnectorRuntime provider = new ConnectorRuntime(data, discovery, identity, "java-orders", orders, groupId,
                Clock.systemUTC(), Duration.ofMinutes(1));
        ConnectorRuntime schemas = new ConnectorRuntime(data, discovery, identity, "java-orders-schemas",
                SchemaCards.Server.of(orders, Duration.ofHours(1)), groupId, Clock.systemUTC(), Duration.ofMinutes(1));
        runtimes.add(provider);
        runtimes.add(schemas);
        provider.start();
        schemas.start();

        String[][] readers = {{"python", PYTHON, PYTHON_WORKER.toString()}, {"node", "node", NODE_WORKER.toString()}};
        for (String[] reader : readers) {
            Path directory = reader[0].equals("python") ? PYTHON_DIR : NODE_DIR;
            Process worker = start(List.of(reader[1], reader[2], "127.0.0.1", String.valueOf(port),
                    "schema-cards-java-host-v1", "read", "orders-java", "120"), directory);
            Output output = new Output(worker, reader[0] + " reader");
            JsonNode report = output.await(n -> n.has("ok"), Duration.ofSeconds(150));
            String why = reader[0] + ": " + report;
            assertThat(report.path("ok").asBoolean()).as(why).isTrue();
            assertThat(texts(report.path("conformsTo"))).as(why).containsExactly("urn:example:Order@1", "urn:example:OrderCents@1");
            assertThat(report.path("schema").asText()).as(why).isEqualTo(ORDER_REF.iri());
            assertThat(texts(report.path("keys"))).as(why).containsExactly("1", "3");
            assertThat(report.path("values").get(0).path("amount").asText()).as(why).isEqualTo("120.00");
            assertThat(report.path("values").get(0).path("qty").asLong()).as(why).isEqualTo(2L);
            // the schema card resolved by query to the Java host, its digest the one Java computes
            assertThat(report.path("digest").asText()).as(why).isEqualTo(ORDER_REF.digest());
            assertThat(report.path("cardIssuer").asText()).as(why).isEqualTo(identity.peerId().value());
            assertThat(JSON.convertValue(report.path("schemaDocument"), Map.class)).as(why).isEqualTo(JSON.convertValue(
                    JSON.readTree(SchemaCards.canonicalJson(ORDER)), Map.class));
            assertThat(texts(report.path("findings"))).as("the result checks clean: " + why).isEmpty();
            // accepts named the second schema: the Java provider answered in it
            assertThat(report.path("chosenSchema").asText()).as(why).isEqualTo(CENTS_REF.iri());
            assertThat(report.path("chosenValues").get(0).path("cents").asLong()).as(why).isEqualTo(12000L);
            assertThat(report.path("chosenDigest").asText()).as(why).isEqualTo(CENTS_REF.digest());
            assertThat(texts(report.path("chosenFindings"))).as(why).isEmpty();
            // an unlisted schema was refused by the Java runtime before the provider ran
            assertThat(report.path("refused").asText()).as(why).isEqualTo(DataQueryEntries.UNKNOWN_SCHEMA);
            assertThat(orders.asked).as(why).doesNotContain("urn:example:Nobody");
            // the renderings the Java host derived, read by query
            assertThat(report.path("malli").asText()).as(why).isEqualTo(SchemaRenderings.malli(ORDER));
            assertThat(report.path("jsonLd").asText()).as(why).isEqualTo(SchemaRenderings.jsonLd(ORDER));
            assertThat(worker.waitFor(30, TimeUnit.SECONDS)).isTrue();
            assertThat(worker.exitValue()).as(why).isZero();
        }
        assertThat(schemas.executed()).as("the schema runtime answered the readers' document queries").isPositive();
        assertThat(provider.typedAnswers()).isPositive();
    }

    // ------------------------------------------------------------------ Python and TypeScript hosts, a Java reader

    @Test
    @Timeout(240)
    void aJavaReaderVerifiesPythonAndTypeScriptHostsSchemaCards() throws Exception {
        boolean python = Files.exists(PYTHON_WORKER) && runs(List.of(PYTHON, "-c", "import cryptography"), PYTHON_DIR);
        boolean typescript = Files.exists(NODE_WORKER);
        require(python, "the python schema worker and " + PYTHON + " with the cryptography package");
        require(typescript, "the typescript connect package built (npm run build in packages/connect)");
        int port = seed("schema-cards-ports-host-v1");
        DataQueryClient client = new DataQueryClient(data, "java-reader");
        String[][] hosts = {{"python", PYTHON, PYTHON_WORKER.toString(), "orders-py"},
                {"node", "node", NODE_WORKER.toString(), "orders-ts"}};
        for (String[] host : hosts) {
            Path directory = host[0].equals("python") ? PYTHON_DIR : NODE_DIR;
            Process worker = start(List.of(host[1], host[2], "127.0.0.1", String.valueOf(port),
                    "schema-cards-ports-host-v1", "serve", host[3], "180"), directory);
            Output output = new Output(worker, host[0] + " host");
            JsonNode up = output.await(n -> "up".equals(n.path("event").asText()), Duration.ofSeconds(60));
            String peer = up.path("peerId").asText();
            String why = host[0] + " host " + peer;
            // the digests the port computes are the ones Java computes over the same documents
            assertThat(up.path("orderDigest").asText()).as(why).isEqualTo(ORDER_REF.digest());
            assertThat(up.path("centsDigest").asText()).as(why).isEqualTo(CENTS_REF.digest());

            AssetCard card = awaitCard(c -> c.asset().equals(host[3]), Duration.ofSeconds(60));
            assertThat(card.issuer().value()).as(why).isEqualTo(peer);
            DataCard dataCard = DataCard.of(card);
            assertThat(dataCard.typed()).as(why).isTrue();
            assertThat(dataCard.conformsTo()).extracting(SchemaRef::iri).as(why).containsExactly(ORDER_REF.iri(), CENTS_REF.iri());
            AssetCard schemaCard = awaitCard(c -> c.issuer().value().equals(peer) && ORDER_REF.shape().equals(c.shape()),
                    Duration.ofSeconds(60));
            assertThat(schemaCard.asset()).as(why).isEqualTo("schema.Order@1~" + peer);
            assertThat(schemaCard.access()).as(why).containsEntry("digest", ORDER_REF.digest())
                    .containsEntry("renderings", SchemaCard.CANONICAL + "," + SchemaCard.JSON_LD + "," + SchemaCard.MALLI);

            Optional<DataQueryClient.Fetched> typed = client.items(card, Map.of("region", "eu"), Duration.ofSeconds(60));
            assertThat(typed).as(why + "\n" + String.join("\n", output.lines)).isPresent();
            assertThat(typed.get().result().schema()).as(why).isEqualTo(ORDER_REF);
            assertThat(typed.get().items()).extracting(Item::key).as(why).containsExactly("1", "3");
            assertThat(typed.get().items().get(0).value()).as(why).containsEntry("qty", 2L).containsEntry("amount", "120.00");

            // cards of one IRI, version and digest are interchangeable (the earlier host's still are), so this reader
            // counts this host's cards only, to prove its own card verifies
            SchemaCards resolver = new SchemaCards(SchemaCards.Cards.of(discovery, Duration.ofSeconds(5)), null,
                    SchemaCards.Querier.of(client, Duration.ofSeconds(60)), null, p -> p.value().equals(peer));
            Optional<SchemaCards.Resolved> resolved = resolver.resolve(typed.get().result().schema());
            assertThat(resolved).as(why + " " + resolver.findings()).isPresent();
            assertThat(resolved.get().card().card().issuer().value()).as(why).isEqualTo(peer);
            assertThat(resolved.get().schema()).as(why).isEqualTo(SchemaCards.parse(SchemaCards.canonicalJson(ORDER)));
            assertThat(resolver.check(typed.get().result(), dataCard, card.issuer())).as(why).isEmpty();
            // the renderings the port derived are the bytes Java derives
            assertThat(resolver.rendering(resolved.get(), SchemaCard.MALLI)).as(why).contains(SchemaRenderings.malli(ORDER));
            assertThat(resolver.rendering(resolved.get(), SchemaCard.JSON_LD)).as(why).contains(SchemaRenderings.jsonLd(ORDER));

            // accepts names the second schema: the port answers in it, and the result checks clean
            Optional<DataQueryClient.Fetched> cents = client.items(card, Map.of("region", "eu"),
                    new SchemaRef(CENTS_REF.iri(), "1", ""), Duration.ofSeconds(60));
            assertThat(cents).as(why).isPresent();
            assertThat(cents.get().result().schema()).as(why).isEqualTo(CENTS_REF);
            assertThat(cents.get().items().get(0).value()).as(why).containsEntry("cents", 12000L);
            assertThat(resolver.check(cents.get().result(), dataCard, card.issuer())).as(why).isEmpty();
            // an unlisted schema is refused with unknown-schema
            Optional<DataQueryClient.Fetched> refused = client.items(card, Map.of("region", "eu"),
                    new SchemaRef("urn:example:Nobody", "1", ""), Duration.ofSeconds(60));
            assertThat(refused).as(why).isPresent();
            assertThat(refused.get().result().errorCode()).as(why).isEqualTo(DataQueryEntries.UNKNOWN_SCHEMA);
            assertThat(refused.get().items()).as(why).isEmpty();

            try (Writer stdin = new OutputStreamWriter(worker.getOutputStream(), StandardCharsets.UTF_8)) {
                stdin.write("stop\n");
            }
            JsonNode done = output.await(n -> "done".equals(n.path("event").asText()), Duration.ofSeconds(30));
            assertThat(done.path("schemaQueries").asInt()).as(why + ": the port's schema runtime answered the reads").isPositive();
            assertThat(worker.waitFor(30, TimeUnit.SECONDS)).isTrue();
            assertThat(worker.exitValue()).as(why).isZero();
        }
    }
}
