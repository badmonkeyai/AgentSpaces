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

import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.connect.AssetInvocations.AssetInvocationResult;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.AssetChange;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataQuery;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.DataResult;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.Item;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.Page;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The typed-result records (srad/a2ui-remix.md §6.3.4, RMX-T-01 to T-04, T-09): the hash rule, the
 * previous release's bytes decoding into the new records, an old reader of the new bytes, and the
 * value rules.
 */
class TypedResultsRecordsTest {

    private final CborCodec codec = CborCodec.defaultCodec();
    private final HexFormat hex = HexFormat.of();

    // The connector vectors of release 0.7.0 (agentspaces-spec golden.json at tag 0.7.0).
    static final String HASH_0_7_0 = "zGXq7LoXWJCoosFAGjcfAh9JxV7eHzKXNahV5UK6Kf5hD";
    static final String DATA_QUERY_0_7_0 = "bf69717565727948617368782d7a475871374c6f58574a436f6f734641476a63664168394a78563765487a4b584e61685635554b364b66356844656173736574666f72646572736a706172616d6574657273bf656c696d697462313066726567696f6e626575ff697265717565737465726d7a506565722f616e616c797374ff";
    static final String DATA_RESULT_0_7_0 = "bf69717565727948617368782d7a475871374c6f58574a436f6f734641476a63664168394a78563765487a4b584e61685635554b364b66356844656173736574666f726465727364726f777382bf626964613166616d6f756e74663132302e303066726567696f6e626575ffbf626964613366616d6f756e746534352e353066726567696f6e626575ff656572726f72f66873657276656442796c70672d636f6e6e6563746f72ff";
    static final String ASSET_CHANGE_0_7_0 = "bf656173736574666f7264657273636b6579613163726f77bf626964613166616d6f756e74663132352e303066726567696f6e626575ff6873657276656442796c70672d636f6e6e6563746f72ff";
    static final String ASSET_INVOCATION_RESULT_0_7_0 = "bf6176016c696e766f636174696f6e4964782436663164326333622d346135392d346538662d396237612d3063316432653366346135626561737365746c646f2f496e76656e746f7279696f7065726174696f6e6c7265736572766553746f636b626f6bf566726573756c74bf6872657365727665646132ff656572726f72f6ff";

    /** What a 0.7.0 reader holds: the records as they were. */
    record V1DataQuery(String queryHash, String asset, Map<String, String> parameters, String requester) {
    }

    record V1DataResult(String queryHash, String asset, List<Map<String, String>> rows, String error, String servedBy) {
    }

    record V1AssetChange(String asset, String key, Map<String, String> row, String servedBy) {
    }

    record V1AssetInvocationResult(int v, String invocationId, String asset, String operation, boolean ok,
                                   Map<String, String> result, String error) {
    }

    @Test
    void anEmptyAcceptsKeepsTodaysHashAndAcceptsSplitsIt() {
        Map<String, String> parameters = Map.of("region", "eu", "limit", "10");
        assertThat(DataQueryEntries.canonicalHash("orders", parameters)).isEqualTo(HASH_0_7_0);
        assertThat(DataQueryEntries.canonicalHash("orders", parameters, List.of())).isEqualTo(HASH_0_7_0);
        assertThat(DataQueryEntries.canonicalHash("orders", parameters, null)).isEqualTo(HASH_0_7_0);
        assertThat(DataQueryEntries.canonicalHash(new DataQuery(HASH_0_7_0, "orders", parameters, "a")))
                .isEqualTo(HASH_0_7_0);
        String typed = DataQueryEntries.canonicalHash("orders", parameters, List.of("items"));
        assertThat(typed).isNotEqualTo(HASH_0_7_0);
        // order, repeats and blanks never split the cache
        assertThat(DataQueryEntries.canonicalHash("orders", Map.of("limit", "10", "region", "eu"),
                List.of("items", " items", "", "items"))).isEqualTo(typed);
        assertThat(DataQueryEntries.canonicalHash("orders", parameters, List.of("items", "csv")))
                .isEqualTo(DataQueryEntries.canonicalHash("orders", parameters, List.of("csv", "items")))
                .isNotEqualTo(typed);
    }

    @Test
    void thePreviousReleasesBytesDecodeIntoTheNewRecords() {
        DataQuery query = codec.fromDocument(hex.parseHex(DATA_QUERY_0_7_0), DataQuery.class);
        assertThat(query.queryHash()).isEqualTo(HASH_0_7_0);
        assertThat(query.parameters()).containsEntry("region", "eu").containsEntry("limit", "10");
        assertThat(query.accepts()).isEmpty();
        assertThat(query.acceptsItems()).isFalse();

        DataResult result = codec.fromDocument(hex.parseHex(DATA_RESULT_0_7_0), DataResult.class);
        assertThat(result.rows()).hasSize(2);
        assertThat(result.rows().get(0)).containsEntry("amount", "120.00");
        assertThat(result.error()).isNull();
        assertThat(result.servedBy()).isEqualTo("pg-connector");
        assertThat(result.schema()).isNull();
        assertThat(result.items()).isEmpty();
        assertThat(result.page()).isNull();
        assertThat(result.asOf()).isNull();
        assertThat(result.errorCode()).isEmpty();
        assertThat(result.typed()).isFalse();
        assertThat(result).isEqualTo(new DataResult(HASH_0_7_0, "orders", result.rows(), null, "pg-connector"));

        AssetChange change = codec.fromDocument(hex.parseHex(ASSET_CHANGE_0_7_0), AssetChange.class);
        assertThat(change.row()).containsEntry("amount", "125.00");
        assertThat(change.schema()).isNull();
        assertThat(change.item()).isNull();
        assertThat(change.op()).isEmpty();

        AssetInvocationResult invoked = codec.fromDocument(hex.parseHex(ASSET_INVOCATION_RESULT_0_7_0),
                AssetInvocationResult.class);
        assertThat(invoked.ok()).isTrue();
        assertThat(invoked.result()).containsEntry("reserved", "2");
        assertThat(invoked.schema()).isNull();
        assertThat(invoked.item()).isNull();
    }

    @Test
    void aPreviousReleaseReaderReadsTheNewRecordsAndIgnoresTheNewFields() {
        DataQuery query = new DataQuery("h", "orders", Map.of("region", "eu"), "a", List.of("items"));
        V1DataQuery oldQuery = codec.fromDocument(codec.toBytes(query), V1DataQuery.class);
        assertThat(oldQuery).isEqualTo(new V1DataQuery("h", "orders", Map.of("region", "eu"), "a"));

        DataResult typed = typedResult();
        V1DataResult oldResult = codec.fromDocument(codec.toBytes(typed), V1DataResult.class);
        assertThat(oldResult.rows()).isEmpty();
        assertThat(oldResult.servedBy()).isEqualTo("pg-connector");

        AssetChange change = new AssetChange("orders", "1", Map.of("id", "1"), "pg", TypedOrders.REF,
                Item.of("1", Map.of("id", "1")), DataQueryEntries.UPSERT);
        assertThat(codec.fromDocument(codec.toBytes(change), V1AssetChange.class))
                .isEqualTo(new V1AssetChange("orders", "1", Map.of("id", "1"), "pg"));

        AssetInvocationResult written = new AssetInvocationResult(1, "i", "orders", "create", true, Map.of("rev", "r2"),
                null, TypedOrders.REF, new Item("1", "r2", null, false, Map.of("id", "1")));
        assertThat(codec.fromDocument(codec.toBytes(written), V1AssetInvocationResult.class))
                .isEqualTo(new V1AssetInvocationResult(1, "i", "orders", "create", true, Map.of("rev", "r2"), null));
    }

    @Test
    void aTypedResultRoundTripsWithItsValuesKeepingTheirTypes() {
        DataResult typed = typedResult();
        DataResult back = codec.fromDocument(codec.toBytes(typed), DataResult.class);
        assertThat(back).isEqualTo(typed);
        Item first = back.items().get(0);
        assertThat(first.value().get("qty")).isEqualTo(2L);
        assertThat(first.value().get("paid")).isEqualTo(true);
        assertThat(first.value().get("amount")).as("a decimal travels as text").isEqualTo("120.00");
        assertThat(first.value().get("placed")).as("a date travels as RFC 3339 text").isEqualTo("2026-12-01");
        assertThat(back.page()).isEqualTo(new Page("3", false, 2L));
        assertThat(back.asOf()).isEqualTo(Instant.parse("2026-12-14T00:00:00Z"));
        assertThat(back.typed()).isTrue();
    }

    @Test
    void anItemReadsAsARecord() {
        TypedOrders.Order order = TypedOrders.item(new TypedOrders.Order("1", "eu", new BigDecimal("120.00"),
                LocalDate.parse("2026-12-01"), 2, true)).as(TypedOrders.Order.class);
        assertThat(order.amount()).isEqualByComparingTo("120.00");
        assertThat(order.placed()).isEqualTo(LocalDate.parse("2026-12-01"));
        assertThat(order.qty()).isEqualTo(2);
        assertThat(order.paid()).isTrue();
        // after a trip through the codec as well
        Item travelled = codec.fromDocument(codec.toBytes(typedResult()), DataResult.class).items().get(1);
        assertThat(travelled.as(TypedOrders.Order.class).amount()).isEqualByComparingTo("45.50");
    }

    @Test
    void theValueRulesNormalizeJavaValues() {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("amount", new BigDecimal("1E+3"));
        value.put("day", LocalDate.parse("2026-01-02"));
        value.put("at", Instant.parse("2026-01-02T03:04:05Z"));
        value.put("local", LocalDateTime.parse("2026-01-02T03:04:05"));
        value.put("count", 7);
        value.put("ratio", 0.5f);
        value.put("missing", null);
        value.put("file", TypedValues.file("zRoot", "a.pdf", "application/pdf", 12));
        value.put("where", TypedValues.point(-77.0, 38.9));
        value.put("tags", List.of("a", "b"));
        Map<String, Object> normal = TypedValues.normalize(value);
        assertThat(normal).doesNotContainKey("missing");
        assertThat(normal.get("amount")).isEqualTo("1000");
        assertThat(normal.get("day")).isEqualTo("2026-01-02");
        assertThat(normal.get("at")).isEqualTo("2026-01-02T03:04:05Z");
        assertThat(normal.get("local")).isEqualTo("2026-01-02T03:04:05");
        assertThat(normal.get("count")).isEqualTo(7L);
        assertThat(normal.get("ratio")).isEqualTo(0.5d);
        assertThat(normal.get("file")).isEqualTo(Map.of("root", "zRoot", "name", "a.pdf", "mime", "application/pdf", "size", 12L));
        assertThat(normal.get("where")).isEqualTo(Map.of("type", "Point", "coordinates", List.of(-77.0, 38.9)));
        assertThat(TypedValues.dateTimeUtc(LocalDateTime.parse("2026-01-02T03:04:05"))).isEqualTo("2026-01-02T03:04:05Z");
        Map<String, String> row = TypedValues.toRow(normal);
        assertThat(row).containsEntry("count", "7").containsEntry("amount", "1000").containsEntry("tags", "[\"a\",\"b\"]");
    }

    @Test
    void theNewTextFieldsNormalizeNullToEmpty() {
        DataResult result = new DataResult("h", "a", List.of(), null, "s", null, null, null, null, null);
        assertThat(result.items()).isEmpty();
        assertThat(result.errorCode()).isEmpty();
        assertThat(new SchemaRef(null, null, null)).isEqualTo(new SchemaRef("", "", ""));
        assertThat(new Item(null, null, null, false, null)).isEqualTo(new Item("", "", null, false, Map.of()));
        assertThat(new Page(null, false, null).after()).isEmpty();
        assertThat(new AssetChange("a", "k", Map.of(), "s", null, null, null).op()).isEmpty();
        assertThat(new DataQuery("h", "a", Map.of(), "r", null).accepts()).isEmpty();
    }

    static DataResult typedResult() {
        TypedOrders provider = new TypedOrders(true);
        AssetProvider.ItemsResult answer = provider.queryItems("orders", Map.of("where.region", "eu"));
        return new DataResult("h", "orders", List.of(), null, "pg-connector", answer.schema(), answer.items(),
                answer.page(), answer.asOf(), "");
    }
}
