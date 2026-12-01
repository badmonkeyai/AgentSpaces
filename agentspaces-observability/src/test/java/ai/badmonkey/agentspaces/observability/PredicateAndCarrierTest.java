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

import ai.badmonkey.agentspaces.api.observation.AgentSpacesInstrumentation;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.test.Fixtures.FindingEntry;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.opentelemetry.api.trace.SpanId;
import io.opentelemetry.sdk.trace.data.SpanData;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** OT-B-03, OT-W-02, OT-P-03, OT-Q-SEC-02: the trace flags, the carry flag, and a hostile carrier. */
class PredicateAndCarrierTest {

    private final Fleet fleet = new Fleet("otel-flags-v1");
    private final Tracing tracing = new Tracing();

    @AfterEach
    void tearDown() {
        fleet.close();
        tracing.close();
    }

    private Optional<? extends TakenEntry<TaskEntry>> writeInRequestAndTake(Fleet.Peer peer, ObservationRegistry registry) {
        Observation.createNotStarted("test.request", registry).observe(() ->
                peer.work().write(new TaskEntry("flagged", 1), Lease.of(Duration.ofMinutes(5))));
        return peer.work().take(Template.of(TaskEntry.class), Lease.of(Duration.ofMinutes(1)), Duration.ofSeconds(5));
    }

    @Test
    @Timeout(60)
    void withDefaultsAWriteCarriesTraceparentAndNoBaggage() throws Exception {
        ObservationRegistry registry = tracing.registry();
        Fleet.Peer peer = fleet.peer("defaults", null,
                new MicrometerAgentSpacesInstrumentation(registry, AgentSpacesObservabilityProperties.defaults()));
        Optional<? extends TakenEntry<TaskEntry>> taken = writeInRequestAndTake(peer, registry);
        assertThat(taken).isPresent();
        assertThat(taken.get().tags()).containsOnlyKeys("traceparent");
    }

    @Test
    @Timeout(60)
    void traceSpaceWritesOffDropsTheSpanAndTheCarrier() throws Exception {
        ObservationRegistry registry = tracing.registry();
        AgentSpacesObservabilityProperties properties = AgentSpacesObservabilityProperties.defaults();
        properties.setTraceSpaceWrites(false);
        registry.observationConfig().observationPredicate(new AgentSpacesObservationPredicate(properties));
        Fleet.Peer peer = fleet.peer("writes-off", null, new MicrometerAgentSpacesInstrumentation(registry, properties));
        Optional<? extends TakenEntry<TaskEntry>> taken = writeInRequestAndTake(peer, registry);
        assertThat(taken).isPresent();
        assertThat(taken.get().tags()).isEmpty();
        List<SpanData> spans = tracing.await(all -> all.stream().anyMatch(s -> s.getName().equals("test.request")));
        assertThat(spans).extracting(SpanData::getName).doesNotContain("send work");
    }

    @Test
    @Timeout(60)
    void carryTraceContextOffKeepsTheSpanAndWritesNoTag() throws Exception {
        ObservationRegistry registry = tracing.registry();
        AgentSpacesObservabilityProperties properties = AgentSpacesObservabilityProperties.defaults();
        properties.setCarryTraceContext(false);
        Fleet.Peer peer = fleet.peer("carry-off", null, new MicrometerAgentSpacesInstrumentation(registry, properties));
        Optional<? extends TakenEntry<TaskEntry>> taken = writeInRequestAndTake(peer, registry);
        assertThat(taken).isPresent();
        assertThat(taken.get().tags()).isEmpty();
        List<SpanData> spans = tracing.await(all -> all.stream().anyMatch(s -> s.getName().equals("send work")));
        assertThat(spans).extracting(SpanData::getName).contains("send work");
    }

    @Test
    @Timeout(60)
    void aHostileCarrierStartsARootSpanAndTheHandlerRuns() throws Exception {
        // the writer is on the no-op, so its application tags are signed as given, hostile values included
        Fleet.Peer writer = fleet.peer("hostile", null, AgentSpacesInstrumentation.NOOP);
        Fleet.Peer taker = fleet.peer("taker", "hostile",
                new MicrometerAgentSpacesInstrumentation(tracing.registry(), AgentSpacesObservabilityProperties.defaults()));
        fleet.awaitMembers();
        Workers.Worker worker = new Workers.Worker();
        taker.binder().bind(worker);
        writer.work().write(new TaskEntry("hostile", 1), Lease.of(Duration.ofMinutes(5)),
                Map.of("traceparent", "garbage", "tracestate", "z".repeat(10_240)));

        assertThat(writer.work().read(Template.of(FindingEntry.class), Duration.ofSeconds(40))).isPresent();
        List<SpanData> spans = tracing.await(all -> all.stream().anyMatch(s -> s.getName().equals("process work")));
        SpanData process = Tracing.named(spans, "process work");
        assertThat(process.getParentSpanId()).as("a malformed traceparent reads as absent").isEqualTo(SpanId.getInvalid());
        assertThat(worker.handled.get()).isEqualTo(1);
    }
}
