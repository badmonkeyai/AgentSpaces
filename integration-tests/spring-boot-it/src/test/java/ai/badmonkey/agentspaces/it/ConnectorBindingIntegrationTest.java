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

    /** The ledger: one query and one operation, declared. */
    @AssetSource(name = "ledger", description = "The finance ledger")
    public static class Ledger {
        private final List<Account> accounts = List.of(new Account("a-1", "ana", "10.50"), new Account("a-2", "olly", "3.00"));

        @AssetQuery(name = "finance.accounts.by_owner", description = "Accounts of one owner")
        public List<Account> byOwner(@Param("owner") String owner, @Limit int limit) {
            return accounts.stream().filter(a -> a.owner().equals(owner)).limit(limit).toList();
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
        }
    }
}
