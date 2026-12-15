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
package ai.badmonkey.agentspaces.it;

import ai.badmonkey.agentspaces.agent.AgentSpaces;
import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.connect.DataQueryClient;
import ai.badmonkey.agentspaces.connect.DataSpaces;
import ai.badmonkey.agentspaces.connect.annotation.AssetOperation;
import ai.badmonkey.agentspaces.connect.annotation.AssetQuery;
import ai.badmonkey.agentspaces.connect.annotation.AssetSource;
import ai.badmonkey.agentspaces.connect.annotation.InvocationId;
import ai.badmonkey.agentspaces.connect.annotation.Limit;
import ai.badmonkey.agentspaces.connect.annotation.Param;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.spring.AgentSpacesConnectorsAutoConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * srad/connector-binder.md phase 2 (CB-S-01, CB-S-02): the ledger of §3.1 as a Spring bean, served by the starter with
 * {@code agentspaces.connectors.bind=true}, and answered to another peer of the group through the data space; with
 * the property off, nothing is bound.
 */
class ConnectorBindingIntegrationTest {

    public record Account(String id, String owner, String balance) {
    }

    /** A typed row (SPEC §6.1a): its values keep their types for an asker that accepts items. */
    public record Position(String id, java.math.BigDecimal amount, int lots, Instant asOf) {
    }

    /** The ledger: one query and one operation, declared. */
    @AssetSource(name = "ledger", description = "The finance ledger")
    public static class Ledger {
        private final List<Account> accounts = List.of(new Account("a-1", "ana", "10.50"), new Account("a-2", "olly", "3.00"));

        @AssetQuery(name = "finance.accounts.by_owner", description = "Accounts of one owner")
        public List<Account> byOwner(@Param("owner") String owner, @Limit int limit) {
            return accounts.stream().filter(a -> a.owner().equals(owner)).limit(limit).toList();
        }

        @AssetQuery(name = "finance.positions", description = "Open positions, typed", typed = true)
        public List<Position> positions() {
            return List.of(new Position("p-1", new java.math.BigDecimal("12.50"), 3, Instant.parse("2026-12-14T09:00:00Z")));
        }

        @AssetOperation(asset = "finance.accounts.by_owner", name = "freeze", effects = "write")
        public Map<String, String> freeze(@Param("account") String account, @InvocationId String id) {
            return Map.of("account", account, "status", "frozen");
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class LedgerApp {
        @Bean
        Ledger ledger() {
            return new Ledger();
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class ClientApp {
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }

    private static ConfigurableApplicationContext boot(Class<?> app, int port, int seedPort, boolean bind) {
        Map<String, Object> p = new HashMap<>(Map.of(
                "spring.main.web-application-type", "none",
                "agentspaces.bind", "127.0.0.1:" + port,
                "agentspaces.tick-millis", "100",
                "agentspaces.groups[0].name", "it-ledger",
                "agentspaces.groups[0].founding", "spring-it-ledger-v1",
                "agentspaces.connectors.bind", Boolean.toString(bind)));
        if (seedPort > 0) {
            p.put("agentspaces.groups[0].seeds[0]", "127.0.0.1:" + seedPort);
        }
        return new SpringApplicationBuilder(app).properties(p).run();
    }

    @Test
    @Timeout(120)
    void aDeclaredSourceBeanIsServedToTheGroupWhenBindingIsOn() throws Exception {
        int ledgerPort = freePort();
        try (ConfigurableApplicationContext ledger = boot(LedgerApp.class, ledgerPort, 0, true);
             ConfigurableApplicationContext client = boot(ClientApp.class, freePort(), ledgerPort, false)) {
            assertThat(ledger.getBean(AgentSpacesConnectorsAutoConfiguration.DeclaredConnectors.class).runtimes()).hasSize(1);
            assertThat(ledger.getBean(AgentSpacesConnectorsAutoConfiguration.DeclaredConnectors.class).schemaCards())
                    .as("a source with a typed asset gets a schema runtime beside it (D23)").hasSize(1);
            assertThat(client.getBeanNamesForType(AgentSpacesConnectorsAutoConfiguration.DeclaredConnectors.class)).as("off unless asked").isEmpty();

            AgentSpaces.GroupContext group = client.getBean(AgentSpaces.class).group("it-ledger");
            PeerIdentity identity = client.getBean(PeerIdentity.class);
            group.space(DataSpaces.DEFAULT_NAME, DataSpaces.builder(group.runtime(), DataSpaces.DEFAULT_NAME, identity, "analyst").build(), identity.agent("analyst"));
            Space data = group.space(DataSpaces.DEFAULT_NAME);

            Instant until = Instant.now().plusSeconds(60);
            Optional<AssetCard> card = Optional.empty();
            while (card.isEmpty() && Instant.now().isBefore(until)) {
                card = group.discovery().find(AssetCard.class, c -> c.asset().equals("finance.accounts.by_owner")).stream().findFirst();
                Thread.sleep(200);
            }
            assertThat(card).as("the declared card reached the other peer").isPresent();
            assertThat(card.get().access()).containsEntry("parameters", "owner,limit").containsEntry("required", "owner")
                    .containsEntry("invoke-ops", "freeze").containsEntry("effects.freeze", "write").containsEntry("mode", "read-invoke");

            DataQueryClient queries = new DataQueryClient(data, "analyst");
            Optional<DataQueryClient.Fetched> anas = queries.fetch("finance.accounts.by_owner", Map.of("owner", "ana"), Duration.ofSeconds(30));
            assertThat(anas).isPresent();
            assertThat(anas.get().result().error()).isNull();
            assertThat(anas.get().result().servedBy()).isEqualTo("ledger");
            assertThat(anas.get().result().rows()).containsExactly(Map.of("id", "a-1", "owner", "ana", "balance", "10.50"));
            assertThat(card.get().access()).as("a text query lists no typed results").doesNotContainKey("results");

            // review drift D2 (srad/a2ui-remix.md §10.11): the starter carries the typed path of a declared source
            Optional<AssetCard> typed = Optional.empty();
            while (typed.isEmpty() && Instant.now().isBefore(until)) {
                typed = group.discovery().find(AssetCard.class, c -> c.asset().equals("finance.positions")).stream().findFirst();
                Thread.sleep(200);
            }
            assertThat(typed).isPresent();
            assertThat(typed.get().access()).containsEntry("results", "items").containsKey("conformsTo");
            Optional<DataQueryClient.Fetched> positions = queries.items(typed.get(), Map.of(), Duration.ofSeconds(30));
            assertThat(positions).isPresent();
            assertThat(positions.get().result().typed()).isTrue();
            assertThat(positions.get().result().items()).singleElement().satisfies(item -> {
                assertThat(item.key()).isEqualTo("p-1");
                assertThat(item.value()).containsEntry("amount", "12.50").containsEntry("lots", 3L)
                        .containsEntry("asOf", "2026-12-14T09:00:00Z");
            });
            assertThat(positions.get().as(Position.class)).extracting(Position::lots).containsExactly(3);

            // srad/a2ui-remix.md D23 (§10.17, owner-approved for the starters): the data card names the schema, and the
            // ledger's peer publishes its schema card, issuer in the id, and answers it by query with no content swarm
            ai.badmonkey.agentspaces.connect.DataCard dataCard = ai.badmonkey.agentspaces.connect.DataCard.of(typed.get());
            assertThat(dataCard.declared(positions.get().result().schema())).isPresent();
            ai.badmonkey.agentspaces.connect.SchemaCards schemas = new ai.badmonkey.agentspaces.connect.SchemaCards(group.discovery(),
                    ai.badmonkey.agentspaces.connect.SchemaCards.Fetcher.none(),
                    ai.badmonkey.agentspaces.connect.SchemaCards.Querier.of(new DataQueryClient(data, "schema-reader"), Duration.ofSeconds(30)));
            Optional<ai.badmonkey.agentspaces.connect.SchemaCards.Resolved> resolved = Optional.empty();
            while (resolved.isEmpty() && Instant.now().isBefore(until)) {
                resolved = schemas.resolve(positions.get().result().schema());   // the schema card reaches this peer's cache
                if (resolved.isEmpty()) {
                    schemas = new ai.badmonkey.agentspaces.connect.SchemaCards(group.discovery(), ai.badmonkey.agentspaces.connect.SchemaCards.Fetcher.none(),
                            ai.badmonkey.agentspaces.connect.SchemaCards.Querier.of(new DataQueryClient(data, "schema-reader"), Duration.ofSeconds(30)));
                    Thread.sleep(200);
                }
            }
            assertThat(resolved).as("the schema card of finance.positions resolves by query").isPresent();
            assertThat(resolved.get().card().servedByQuery()).isTrue();
            assertThat(resolved.get().card().card().id()).endsWith("~" + typed.get().issuer().value());
            assertThat(schemas.check(positions.get().result(), dataCard, typed.get().issuer())).as("the items hold against it").isEmpty();
            assertThat(schemas.rendering(resolved.get(), ai.badmonkey.agentspaces.connect.SchemaCard.MALLI))
                    .hasValueSatisfying(m -> assertThat(m).startsWith("[:map").contains(":lots"));
        }
    }
}
