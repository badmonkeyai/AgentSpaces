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
import ai.badmonkey.agentspaces.connect.DataQueryEntries.Item;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.Page;
import ai.badmonkey.agentspaces.connect.DataQueryEntries.SchemaRef;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * An {@code orders} asset that answers typed (SPEC §6.1a): a decimal amount, a date,
 * an integer quantity and a boolean, under a data card's schema; text rows for askers that accept
 * nothing else. Shared by the typed-result tests and the cross-language tests.
 */
final class TypedOrders implements AssetProvider {

    static final String IRI = "https://example.com/schemas/Order";
    static final String VERSION = "1";

    /** The canonical JSON Schema 2020-12 document of an order. */
    static final Map<String, Object> SCHEMA = SchemaCards.parse("""
            {"$schema":"https://json-schema.org/draft/2020-12/schema","$id":"https://example.com/schemas/Order",
             "title":"Order","type":"object","required":["id","region","amount"],
             "properties":{"id":{"type":"string"},"region":{"type":"string"},
               "amount":{"type":"string","format":"decimal"},"placed":{"type":"string","format":"date"},
               "qty":{"type":"integer"},"paid":{"type":"boolean"}}}""");

    static final SchemaRef REF = new SchemaRef(IRI, VERSION, SchemaCards.digest(SCHEMA));

    record Order(String id, String region, BigDecimal amount, LocalDate placed, long qty, boolean paid) {
    }

    private final List<Order> orders = List.of(
            new Order("1", "eu", new BigDecimal("120.00"), LocalDate.parse("2026-12-01"), 2, true),
            new Order("2", "us", new BigDecimal("80.00"), LocalDate.parse("2026-12-02"), 1, false),
            new Order("3", "eu", new BigDecimal("45.50"), LocalDate.parse("2026-12-03"), 5, true));
    private final boolean typed;
    final AtomicInteger textAnswers = new AtomicInteger();
    final AtomicInteger typedAnswers = new AtomicInteger();

    /** @param typed whether it answers typed and says so on its card */
    TypedOrders(boolean typed) {
        this.typed = typed;
    }

    @Override
    public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
        Map<String, String> access = new LinkedHashMap<>();
        access.put("mode", "read-only");
        access.put("query", "aspace:cap/data-query");
        access.put("parameters", "where.region,limit");
        if (typed) {
            // the data card (D23): it answers items conforming to the order schema, named without a digest pin
            DataCard.declare(access, new SchemaRef(IRI, VERSION, ""));
        }
        return List.of(new AssetCard("aspace://" + group.value() + "/asset/orders", issuer, group, now,
                Duration.ofMinutes(15), "orders", "postgres://ops/public.orders", "Customer orders",
                typed ? IRI + "@" + VERSION : "com.example.OrderRow#v1", "PT5M", Map.of(), access));
    }

    private List<Order> matching(Map<String, String> parameters) {
        String region = parameters.getOrDefault("where.region", parameters.get("region"));
        int limit = Integer.parseInt(parameters.getOrDefault("limit", "100"));
        List<Order> out = new ArrayList<>();
        for (Order order : orders) {
            if ((region == null || region.equals(order.region())) && out.size() < limit) {
                out.add(order);
            }
        }
        return out;
    }

    static Item item(Order order) {
        Map<String, Object> value = new HashMap<>();
        value.put("id", order.id());
        value.put("region", order.region());
        value.put("amount", order.amount());
        value.put("placed", order.placed());
        value.put("qty", order.qty());
        value.put("paid", order.paid());
        return new Item(order.id(), "r1", Instant.parse("2026-12-14T00:00:00Z"), false, value);
    }

    @Override
    public QueryResult query(String asset, Map<String, String> parameters) {
        textAnswers.incrementAndGet();
        return QueryResult.of(matching(parameters).stream().map(o -> item(o).row()).toList());
    }

    @Override
    public ItemsResult queryItems(String asset, Map<String, String> parameters) {
        if (!typed) {
            return null;
        }
        typedAnswers.incrementAndGet();
        List<Order> matched = matching(parameters);
        return ItemsResult.of(REF, matched.stream().map(TypedOrders::item).toList(),
                new Page(matched.isEmpty() ? "" : matched.get(matched.size() - 1).id(), false, (long) matched.size()),
                Instant.parse("2026-12-14T00:00:00Z"));
    }
}
