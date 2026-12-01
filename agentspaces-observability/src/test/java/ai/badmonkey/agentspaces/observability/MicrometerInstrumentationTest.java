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
package ai.badmonkey.agentspaces.observability;

import ai.badmonkey.agentspaces.api.observation.SpaceProcessContext;
import ai.badmonkey.agentspaces.api.observation.SpaceWriteContext;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.test.Fixtures.FindingEntry;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import io.micrometer.common.KeyValue;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.tck.TestObservationRegistry;
import io.micrometer.observation.tck.TestObservationRegistryAssert;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** OT-O-02, OT-O-03, OT-Q-SEC-01: the names, contextual names and the exact key sets, with no payload. */
class MicrometerInstrumentationTest {

    private final Fleet fleet = new Fleet("otel-names-v1");

    @AfterEach
    void tearDown() {
        fleet.close();
    }

    @Test
    @Timeout(60)
    void writesAndTakesAreObservedWithTheDocumentedKeysOnly() throws Exception {
        TestObservationRegistry registry = TestObservationRegistry.create();
        List<Observation.Context> stopped = new CopyOnWriteArrayList<>();
        registry.observationConfig().observationHandler(new ObservationHandler<>() {
            @Override
            public boolean supportsContext(Observation.Context context) {
                return true;
            }

            @Override
            public void onStop(Observation.Context context) {
                stopped.add(context);
            }
        });
        Fleet.Peer peer = fleet.peer("solo", null,
                new MicrometerAgentSpacesInstrumentation(registry, AgentSpacesObservabilityProperties.defaults()));
        peer.binder().bind(new Workers.Worker());

        peer.work().write(new TaskEntry("secret payload text", 7), Lease.of(Duration.ofMinutes(5)),
                Map.of("correlationId", "CLM-42"));
        assertThat(peer.work().read(Template.of(FindingEntry.class), Duration.ofSeconds(20))).isPresent();
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (stopped.stream().noneMatch(c -> c instanceof SpaceProcessContext) && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }

        TestObservationRegistryAssert.assertThat(registry)
                .hasObservationWithNameEqualTo("agentspaces.space.write").that()
                .hasContextualNameEqualTo("send work")
                .hasLowCardinalityKeyValue("messaging.system", "agentspaces")
                .hasLowCardinalityKeyValue("messaging.operation.type", "send")
                .hasLowCardinalityKeyValue("messaging.destination.name", "work")
                .hasBeenStarted().hasBeenStopped();
        TestObservationRegistryAssert.assertThat(registry)
                .hasObservationWithNameEqualTo("agentspaces.agent.process").that()
                .hasContextualNameEqualTo("process work")
                .hasLowCardinalityKeyValue("messaging.operation.type", "process")
                .hasLowCardinalityKeyValue("agentspaces.outcome", "ok")
                .hasHighCardinalityKeyValue("agentspaces.correlation.key", "CLM-42")
                .hasBeenStarted().hasBeenStopped();

        SpaceWriteContext write = stopped.stream().filter(SpaceWriteContext.class::isInstance)
                .map(SpaceWriteContext.class::cast).filter(c -> c.entryType().contains("TaskEntry")).findFirst()
                .orElseThrow();
        SpaceProcessContext process = stopped.stream().filter(SpaceProcessContext.class::isInstance)
                .map(SpaceProcessContext.class::cast).findFirst().orElseThrow();
        assertThat(keys(write)).containsExactlyInAnyOrder("messaging.system", "messaging.operation.type",
                "messaging.destination.name", "agentspaces.group", "agentspaces.entry.type",
                "agentspaces.entry.id", "agentspaces.correlation.key");
        assertThat(keys(process)).containsExactlyInAnyOrder("messaging.system", "messaging.operation.type",
                "messaging.destination.name", "agentspaces.group", "agentspaces.entry.type", "agentspaces.agent.name",
                "agentspaces.outcome", "agentspaces.entry.id", "agentspaces.correlation.key");
        assertThat(process.agent()).isNotBlank();
        for (Observation.Context context : List.of(write, process)) {
            assertThat(context.getAllKeyValues().stream().map(KeyValue::getValue).collect(Collectors.joining("|")))
                    .as("no payload in any key value").doesNotContain("secret payload text");
        }
    }

    private static Set<String> keys(Observation.Context context) {
        return context.getAllKeyValues().stream().map(KeyValue::getKey).collect(Collectors.toSet());
    }
}
