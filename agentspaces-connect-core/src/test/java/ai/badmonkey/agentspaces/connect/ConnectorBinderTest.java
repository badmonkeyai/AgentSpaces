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
import ai.badmonkey.agentspaces.connect.annotation.AssetDescriptor;
import ai.badmonkey.agentspaces.connect.annotation.AssetOperation;
import ai.badmonkey.agentspaces.connect.annotation.AssetQuery;
import ai.badmonkey.agentspaces.connect.annotation.AssetSource;
import ai.badmonkey.agentspaces.connect.annotation.Assets;
import ai.badmonkey.agentspaces.connect.annotation.Changes;
import ai.badmonkey.agentspaces.connect.annotation.InvocationId;
import ai.badmonkey.agentspaces.connect.annotation.Limit;
import ai.badmonkey.agentspaces.connect.annotation.Param;
import ai.badmonkey.agentspaces.connect.annotation.Params;
import ai.badmonkey.agentspaces.connect.annotation.Requester;
import ai.badmonkey.agentspaces.connect.spi.AssetDeclaration;
import ai.badmonkey.agentspaces.connect.spi.AssetDeclarationReader;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * srad/connector-binder.md phase 1: the annotations (CB-A-*), the binder (CB-B-*), parity with the hand-written
 * reference provider (CB-A-02, CB-B-08), refusals that never echo a value (CB-Q-SEC-02), and the dispatch cost
 * (CB-Q-PRF-01, one run).
 */
class ConnectorBinderTest {

    private static final GroupId GROUP = GroupId.fromFounding("binder".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    private static final PeerId PEER = PeerId.of("12D3KooWBinderPeer");
    private static final Instant NOW = Instant.parse("2026-12-02T12:00:00Z");

    public enum Status { OPEN, FROZEN }

    public record Account(String id, String owner, BigDecimal balance, Status status, Instant opened, String note) {
    }

    /** A bean row: getters only. */
    public static final class Holder {
        public String getName() { return "ana"; }
        public boolean isActive() { return true; }
        public int getAccounts() { return 2; }
    }

    /** The ledger of §3.1. */
    @AssetSource(name = "ledger", description = "The finance ledger", freshness = "PT5M")
    static class LedgerConnector {
        final List<Account> accounts = new ArrayList<>(List.of(
                new Account("a-1", "ana", new BigDecimal("10.50"), Status.OPEN, Instant.parse("2026-01-01T00:00:00Z"), null),
                new Account("a-2", "ana", new BigDecimal("1E+3"), Status.OPEN, Instant.parse("2026-02-01T00:00:00Z"), "joint"),
                new Account("a-3", "olly", new BigDecimal("0"), Status.FROZEN, Instant.parse("2026-03-01T00:00:00Z"), null)));
        final List<String> calls = new CopyOnWriteArrayList<>();

        @AssetQuery(name = "finance.accounts.by_owner", description = "Accounts of one owner")
        List<Account> byOwner(@Param("owner") String owner, @Param(value = "status", required = false) Optional<Status> status, @Limit int limit) {
            calls.add("byOwner " + owner + " " + status + " " + limit);
            return accounts.stream().filter(a -> a.owner().equals(owner)).filter(a -> status.map(s -> s == a.status()).orElse(true)).toList();
        }

        @AssetQuery(name = "finance.accounts", description = "Every account", maxRows = 2)
        Stream<Map<String, Object>> all(@Params Map<String, String> where, @Limit long limit) {
            calls.add("all " + where + " " + limit);
            return accounts.stream().filter(a -> !where.containsKey("owner") || a.owner().equals(where.get("owner")))
                    .map(a -> Map.<String, Object>of("id", a.id(), "owner", a.owner()));
        }

        @AssetQuery(name = "finance.holders", shape = "table:holders")
        Holder holder() {
            return new Holder();
        }

        @AssetQuery(name = "finance.balance")
        Map<String, Object> balance(@Param("minimum") BigDecimal minimum, @Param(value = "since", required = false) Instant since) {
            if (minimum.signum() < 0) {
                throw new IllegalArgumentException("the minimum is never negative");
            }
            if (minimum.compareTo(new BigDecimal("999999")) > 0) {
                throw new IllegalStateException("the ledger is down");
            }
            return Map.of("over", String.valueOf(accounts.stream().filter(a -> a.balance().compareTo(minimum) > 0).count()), "since", since == null ? "-" : since.toString());
        }

        @AssetOperation(asset = "finance.accounts", name = "freeze", effects = "write", hitl = "#treasury")
        Map<String, String> freeze(@Param("account") String account, @InvocationId String id, @Requester PeerId who) {
            calls.add("freeze " + account + " " + id + " " + who);
            return Map.of("account", account, "status", "FROZEN");
        }

        @AssetOperation(asset = "finance.accounts", name = "note")
        void note(@Param("account") String account, @Param("text") String text) {
            calls.add("note " + account);
        }
    }

    private static Map<String, AssetCard> cards(AssetProvider p) {
        Map<String, AssetCard> out = new java.util.LinkedHashMap<>();
        for (AssetCard c : p.describeAssets(GROUP, PEER, NOW)) {
            out.put(c.asset(), c);
        }
        return out;
    }

    @Test
    void theLedgerIsOneCardPerQueryWithTheAccessKeysAHandWrittenProviderSets() {
        AssetProvider p = ConnectorBinder.bind(new LedgerConnector());
        Map<String, AssetCard> cards = cards(p);
        assertThat(cards.keySet()).containsExactlyInAnyOrder("finance.accounts.by_owner", "finance.accounts", "finance.holders", "finance.balance");

        AssetCard byOwner = cards.get("finance.accounts.by_owner");
        assertThat(byOwner.id()).isEqualTo("aspace://" + GROUP.value() + "/asset/" + PEER.value() + "/finance.accounts.by_owner");
        assertThat(byOwner.access()).isEqualTo(Map.of("mode", "read-only", "query", "aspace:cap/data-query",
                "parameters", "owner,status,limit", "required", "owner"));
        assertThat(byOwner.shape()).isEqualTo("query:byOwner");
        assertThat(byOwner.uri()).isEqualTo("ledger#finance.accounts.by_owner");
        assertThat(byOwner.freshness()).isEqualTo("PT5M");
        assertThat(byOwner.ttl()).isEqualTo(Duration.ofMinutes(15));
        assertThat(byOwner.costHints()).isEqualTo(Map.of("source", "ledger"));
        assertThat(byOwner.description()).isEqualTo("Accounts of one owner");

        // a filter on any column lists no parameters; its operations make it read-invoke, with their hitl and effects
        assertThat(cards.get("finance.accounts").access()).isEqualTo(Map.of("mode", "read-invoke", "query", "aspace:cap/data-query",
                "invoke-ops", "freeze,note", "hitl.freeze", "#treasury", "effects.freeze", "write"));
        assertThat(cards.get("finance.holders").access()).containsEntry("parameters", "limit").containsEntry("required", "");
        assertThat(cards.get("finance.holders").shape()).isEqualTo("table:holders");
    }

    @Test
    void aQueryIsCheckedConvertedAndAnsweredAsText() {
        LedgerConnector ledger = new LedgerConnector();
        AssetProvider p = ConnectorBinder.bind(ledger);

        AssetProvider.QueryResult anas = p.query("finance.accounts.by_owner", Map.of("OWNER", "ana", "limit", "5"));
        assertThat(anas.error()).isNull();
        assertThat(anas.rows()).containsExactly(
                Map.of("id", "a-1", "owner", "ana", "balance", "10.50", "status", "OPEN", "opened", "2026-01-01T00:00:00Z"),
                Map.of("id", "a-2", "owner", "ana", "balance", "1000", "status", "OPEN", "opened", "2026-02-01T00:00:00Z", "note", "joint"));
        assertThat(ledger.calls).containsExactly("byOwner ana Optional.empty 5");
        assertThat(p.query("finance.accounts.by_owner", Map.of("owner", "ana", "status", "frozen")).rows()).isEmpty();
        assertThat(ledger.calls.getLast()).isEqualTo("byOwner ana Optional[FROZEN] 1000");

        // the cap: a larger limit is capped, a smaller one passes, a limit under 1 is 1, and the rows never exceed it
        assertThat(p.query("finance.accounts", Map.of("limit", "50")).rows()).hasSize(2);
        assertThat(ledger.calls.getLast()).isEqualTo("all {} 2");
        assertThat(p.query("finance.accounts", Map.of("limit", "0")).rows()).hasSize(1);
        assertThat(p.query("finance.accounts", Map.of("owner", "olly")).rows()).containsExactly(Map.of("id", "a-3", "owner", "olly"));

        assertThat(p.query("finance.holders", Map.of()).rows()).containsExactly(Map.of("accounts", "2", "active", "true", "name", "ana"));
        assertThat(p.query("finance.balance", Map.of("minimum", "5", "since", "2026-01-01T00:00:00Z")).rows())
                .containsExactly(Map.of("over", "2", "since", "2026-01-01T00:00:00Z"));
    }

    @Test
    void refusalsNameTheAssetAndTheParameterButNeverAValue() {
        LedgerConnector ledger = new LedgerConnector();
        AssetProvider p = ConnectorBinder.bind(ledger);
        String secret = "s3cr3t-value";

        assertThat(p.query("finance.accounts.by_owner", Map.of()).error())
                .isEqualTo("the asset finance.accounts.by_owner needs the parameter owner (it takes owner, status)");
        assertThat(p.query("finance.accounts.by_owner", Map.of("owner", "ana", "pin", secret)).error())
                .isEqualTo("the asset finance.accounts.by_owner takes no parameter pin (it takes owner, status)");
        assertThat(p.query("finance.balance", Map.of("minimum", secret)).error()).isEqualTo("the parameter minimum is not a BigDecimal").doesNotContain(secret);
        assertThat(p.query("finance.balance", Map.of("minimum", "1", "since", secret)).error()).isEqualTo("the parameter since is not an Instant");
        assertThat(p.query("finance.accounts.by_owner", Map.of("owner", "ana", "status", secret)).error()).isEqualTo("the parameter status is not one of [OPEN, FROZEN]");
        assertThat(p.query("finance.accounts", Map.of("limit", secret)).error()).isEqualTo("limit must be a number");
        assertThat(p.query("finance.nope", Map.of()).error()).isEqualTo("unknown asset finance.nope");
        assertThat(ledger.calls).as("no method ran for a refused request").isEmpty();

        // the method's own refusal, and a failure naming the asset
        assertThat(p.query("finance.balance", Map.of("minimum", "-1")).error()).isEqualTo("the minimum is never negative");
        assertThat(p.query("finance.balance", Map.of("minimum", "10000000")).error()).isEqualTo("the asset finance.balance failed: the ledger is down");
    }

    @Test
    void anOperationIsListedCheckedAndRunWithItsIdAndRequester() {
        LedgerConnector ledger = new LedgerConnector();
        AssetProvider p = ConnectorBinder.bind(ledger);
        PeerId who = PeerId.of("12D3KooWRequester");

        AssetProvider.InvokeResult frozen = p.invoke("finance.accounts", "freeze", Map.of("account", "a-1"), "inv-1", who);
        assertThat(frozen.ok()).isTrue();
        assertThat(frozen.result()).isEqualTo(Map.of("account", "a-1", "status", "FROZEN"));
        assertThat(ledger.calls).containsExactly("freeze a-1 inv-1 " + who);
        assertThat(p.invoke("finance.accounts", "note", Map.of("account", "a-1", "text", "hi"), "inv-2").result()).isEmpty();

        AssetProvider.InvokeResult unknown = p.invoke("finance.accounts", "delete", Map.of(), "inv-3");
        assertThat(unknown.error()).isEqualTo("unknown-operation");
        assertThat(p.invoke("finance.balance", "freeze", Map.of("account", "a-1"), "inv-4").error()).as("an operation of another asset").isEqualTo("unknown-operation");
        AssetProvider.InvokeResult missing = p.invoke("finance.accounts", "freeze", Map.of(), "inv-5");
        assertThat(missing.error()).isEqualTo("bad-params");
        assertThat(missing.result().get("detail")).isEqualTo("the operation freeze of finance.accounts needs the parameter account (it takes account)");
        assertThat(ledger.calls).hasSize(2);
    }

    /** CB-A-02, CB-B-08: the reference provider, declared; the same cards' access keys and the same rows. */
    @AssetSource(name = "orders-table", ttl = "PT15M")
    static final class DeclaredTable {
        final List<Map<String, String>> rows;
        int executions;

        DeclaredTable(List<Map<String, String>> rows) {
            this.rows = rows;
        }

        @Assets
        List<AssetDescriptor> assets() {
            return List.of(AssetDescriptor.named("orders").uri("mem://orders").description("open orders").shape("table:orders")
                    .freshness(Duration.ofMinutes(5)).cost("rows", String.valueOf(rows.size())).anyParameter().maxRows(Integer.MAX_VALUE)
                    .query((where, limit) -> {
                        executions++;
                        return rows.stream().filter(r -> where.entrySet().stream().allMatch(e -> e.getValue().equals(r.get(e.getKey())))).limit(limit).toList();
                    }).build());
        }
    }

    @Test
    void aDeclaredTableMatchesTheHandWrittenReferenceProvider() {
        List<Map<String, String>> rows = List.of(Map.of("id", "1", "state", "open"), Map.of("id", "2", "state", "open"), Map.of("id", "3", "state", "shipped"));
        TableAssetProvider reference = new TableAssetProvider("orders", "mem://orders", "open orders", "table:orders", Duration.ofMinutes(5), rows);
        DeclaredTable table = new DeclaredTable(rows);
        AssetProvider declared = ConnectorBinder.bind(table);

        AssetCard r = reference.describeAssets(GROUP, PEER, NOW).getFirst();
        AssetCard d = declared.describeAssets(GROUP, PEER, NOW).getFirst();
        assertThat(d.access()).as("access, key for key").isEqualTo(r.access());
        assertThat(List.of(d.asset(), d.uri(), d.description(), d.shape(), d.freshness(), d.ttl()))
                .isEqualTo(List.of(r.asset(), r.uri(), r.description(), r.shape(), r.freshness(), r.ttl()));
        assertThat(d.costHints()).containsAllEntriesOf(r.costHints());
        for (Map<String, String> q : List.of(Map.<String, String>of(), Map.of("state", "open"), Map.of("state", "open", "limit", "1"), Map.of("id", "9"))) {
            assertThat(declared.query("orders", q)).as(q.toString()).isEqualTo(reference.query("orders", q));
        }
        assertThat(table.executions).isEqualTo(reference.executions());
    }

    @AssetSource(name = "catalog")
    static final class Dynamic {
        final List<String> tables = new CopyOnWriteArrayList<>(List.of("public.a"));
        final List<String> frozen = new CopyOnWriteArrayList<>();

        @AssetQuery(name = "catalog.tables")
        List<Map<String, String>> list() {
            return tables.stream().map(t -> Map.of("table", t)).toList();
        }

        @Assets
        Collection<AssetDescriptor> assets() {
            List<AssetDescriptor> out = new ArrayList<>();
            for (String t : tables) {
                out.add(AssetDescriptor.named(t).parameter("id").query((p, limit) -> List.of(Map.of("table", t, "id", p.get("id")))).build());
            }
            out.add(AssetDescriptor.named("catalog.tables").query((p, l) -> List.of()).build());   // repeats a static: dropped
            return out;
        }

        @AssetOperation(asset = "public.b", name = "freeze")
        String freeze(@Param("id") String id) {
            frozen.add(id);
            return "frozen";
        }
    }

    @Test
    void dynamicAssetsAreDescribedAtEveryRefreshAndCannotRepeatAStaticName() {
        Dynamic source = new Dynamic();
        AssetProvider p = ConnectorBinder.bind(source);
        assertThat(cards(p).keySet()).containsExactly("catalog.tables", "public.a");
        assertThat(cards(p).get("catalog.tables").access()).doesNotContainKey("invoke-ops");
        assertThat(p.query("public.a", Map.of("id", "7")).rows()).containsExactly(Map.of("table", "public.a", "id", "7"));

        source.tables.add("public.b");   // a new table: the next refresh describes it, with the operation that waited for it
        Map<String, AssetCard> after = cards(p);
        assertThat(after.keySet()).containsExactly("catalog.tables", "public.a", "public.b");
        assertThat(after.get("public.b").access()).containsEntry("invoke-ops", "freeze").containsEntry("mode", "read-invoke");
        assertThat(p.invoke("public.b", "freeze", Map.of("id", "4"), "i-1").result()).isEqualTo(Map.of("result", "frozen"));
        assertThat(source.frozen).containsExactly("4");

        source.tables.add("public.c");   // a query before any refresh reads the assets again once
        assertThat(p.query("public.c", Map.of("id", "1")).rows()).containsExactly(Map.of("table", "public.c", "id", "1"));
    }

    @AssetSource(name = "events")
    static final class Feed {
        @AssetQuery(name = "events.recent")
        List<Map<String, String>> recent() {
            return List.of();
        }

        @Changes
        AutoCloseable changes(Consumer<MaterializingAssetProvider.Change> sink) {
            sink.accept(new MaterializingAssetProvider.Change("events.recent", "e-1", Map.of("kind", "opened")));
            return () -> sink.accept(new MaterializingAssetProvider.Change("events.recent", "e-2", Map.of("kind", "closed")));
        }
    }

    @Test
    void aChangeFeedMakesTheProviderMaterializing() throws Exception {
        assertThat(ConnectorBinder.bind(new LedgerConnector())).isNotInstanceOf(MaterializingAssetProvider.class);
        AssetProvider p = ConnectorBinder.bind(new Feed());
        assertThat(p).isInstanceOf(MaterializingAssetProvider.class);
        List<String> seen = new ArrayList<>();
        AutoCloseable handle = ((MaterializingAssetProvider) p).materialize(c -> seen.add(c.key() + "=" + c.row().get("kind")));
        handle.close();
        assertThat(seen).containsExactly("e-1=opened", "e-2=closed");
    }

    @AssetSource(name = "twice")
    static final class Twice {
        @AssetQuery(name = "x")
        List<Map<String, String>> a() { return List.of(); }

        @AssetQuery(name = "x")
        List<Map<String, String>> b() { return List.of(); }
    }

    @AssetSource(name = "bare")
    static final class Bare {
        @AssetQuery(name = "y")
        List<Map<String, String>> a(String unmarked) { return List.of(); }
    }

    @AssetSource(name = "orphan")
    static final class Orphan {
        @AssetQuery(name = "z")
        List<Map<String, String>> a() { return List.of(); }

        @AssetOperation(asset = "elsewhere", name = "go")
        void go() { }
    }

    @AssetSource(name = "badtype")
    static final class BadType {
        @AssetQuery(name = "w")
        List<Map<String, String>> a(@Param("when") java.util.Date when) { return List.of(); }
    }

    @AssetSource(name = "reserved")
    static final class Reserved {
        @AssetQuery(name = "v")
        List<Map<String, String>> a(@Param("limit") String limit) { return List.of(); }
    }

    static final class NotAConnector {
    }

    @Test
    void aWrongDeclarationIsRefusedAtBindNamingTheMethod() {
        assertThatThrownBy(() -> ConnectorBinder.bind(new Twice())).hasMessageContaining("the asset x is declared twice");
        assertThatThrownBy(() -> ConnectorBinder.bind(new Bare())).hasMessage("Bare.a: argument 1 needs exactly one of @Param, @Params, @Limit, @InvocationId, @Requester");
        assertThatThrownBy(() -> ConnectorBinder.bind(new Orphan())).hasMessage("Orphan.go: the operation go names the asset elsewhere, which the source does not declare");
        assertThatThrownBy(() -> ConnectorBinder.bind(new BadType())).hasMessage("BadType.a: the parameter when is a Date, which a request's text does not convert to");
        assertThatThrownBy(() -> ConnectorBinder.bind(new Reserved())).hasMessageContaining("'limit' is not a parameter name");
        assertThatThrownBy(() -> ConnectorBinder.bind(new NotAConnector())).hasMessageContaining("declares no connector");
    }

    /** A framework's own declaration, through a reader (CB-B-07). */
    static final class Framework {
        public List<Map<String, String>> hello(Map<String, String> p, int limit) {
            return List.of(Map.of("hello", "world"));
        }
    }

    public static final class FrameworkReader implements AssetDeclarationReader {
        @Override
        public Optional<AssetDeclaration> read(Class<?> type) {
            if (type != Framework.class) {
                return Optional.empty();
            }
            try {
                java.lang.reflect.Method m = Framework.class.getMethod("hello", Map.class, int.class);
                return Optional.of(new AssetDeclaration(new AssetDeclaration.Source("framework", "", Duration.ofMinutes(1), Duration.ofMinutes(10)),
                        List.of(new AssetDeclaration.Query(m, "framework.hello", "", "", "", null, 10, List.of(
                                new AssetDeclaration.Parameter(AssetDeclaration.Kind.PARAMS, "", false, Map.class),
                                new AssetDeclaration.Parameter(AssetDeclaration.Kind.LIMIT, "", false, int.class)))), List.of(), null, null));
            } catch (NoSuchMethodException e) {
                throw new IllegalStateException(e);
            }
        }

        @Override
        public int order() {
            return -1;
        }
    }

    @Test
    void aRegisteredReaderDeclaresAFrameworksOwnSource() {
        assertThat(ConnectorBinder.declarationOf(Framework.class)).isEmpty();
        ConnectorBinder.registerDeclarationReader(new FrameworkReader());
        try {
            AssetProvider p = ConnectorBinder.bind(new Framework());
            assertThat(cards(p).get("framework.hello").freshness()).isEqualTo("PT1M");
            assertThat(p.query("framework.hello", Map.of("any", "x")).rows()).containsExactly(Map.of("hello", "world"));
            assertThat(ConnectorBinder.declarationOf(LedgerConnector.class)).as("the annotations still read").isPresent();
        } finally {
            ConnectorBinder.unregisterDeclarationReader(FrameworkReader.class);
        }
    }

    /** CB-Q-PRF-01, one run: a declared query's dispatch over the hand-written reference's, per call. */
    @Test
    void aDeclaredQueryAddsLittleOverAHandWrittenOne() {
        List<Map<String, String>> rows = List.of(Map.of("id", "1", "state", "open"), Map.of("id", "2", "state", "shipped"));
        TableAssetProvider reference = new TableAssetProvider("orders", "mem://orders", "open orders", "table:orders", Duration.ofMinutes(5), rows);
        AssetProvider declared = ConnectorBinder.bind(new DeclaredTable(rows));
        Map<String, String> q = Map.of("state", "open", "limit", "5");
        int n = 50_000;
        for (int i = 0; i < n; i++) {   // warm both
            reference.query("orders", q);
            declared.query("orders", q);
        }
        long t0 = System.nanoTime();
        for (int i = 0; i < n; i++) {
            reference.query("orders", q);
        }
        long t1 = System.nanoTime();
        for (int i = 0; i < n; i++) {
            declared.query("orders", q);
        }
        long t2 = System.nanoTime();
        double referenceMicros = (t1 - t0) / 1000.0 / n;
        double declaredMicros = (t2 - t1) / 1000.0 / n;
        System.out.printf("CB-Q-PRF-01: hand-written %.2f us, declared %.2f us, overhead %.2f us per query (goal < 50)%n",
                referenceMicros, declaredMicros, declaredMicros - referenceMicros);
        assertThat(declaredMicros - referenceMicros).isLessThan(50.0);
    }
}
