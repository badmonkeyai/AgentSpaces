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

import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.test.Fixtures.FindingEntry;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.trace.data.SpanData;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * OT-W-01, OT-P-02, OT-Q-INT-01: one request is one trace across peers. Peer A writes a task inside a request
 * span; peer B's {@code @SpaceTake} worker processes it and writes a finding. The W3C context crosses in the
 * entry's signed tags, so B's process span is a child of A's send span, and the finding's send span a child of
 * B's process span, all in one trace.
 */
class TraceAcrossPeersTest {

    private final Fleet fleet = new Fleet("otel-trace-v1");
    private final Tracing tracing = new Tracing();

    @AfterEach
    void tearDown() {
        fleet.close();
        tracing.close();
    }

    @Test
    @Timeout(90)
    void aTakeOnAnotherPeerJoinsTheWritersTrace() throws Exception {
        ObservationRegistry registryA = tracing.registry();
        ObservationRegistry registryB = tracing.registry();
        Fleet.Peer a = fleet.peer("a", null,
                new MicrometerAgentSpacesInstrumentation(registryA, AgentSpacesObservabilityProperties.defaults()));
        Fleet.Peer b = fleet.peer("b", "a",
                new MicrometerAgentSpacesInstrumentation(registryB, AgentSpacesObservabilityProperties.defaults()));
        fleet.awaitMembers();
        Workers.Worker worker = new Workers.Worker();
        b.binder().bind(worker);

        Observation.createNotStarted("test.request", registryA).observe(() ->
                a.work().write(new TaskEntry("traced", 1), Lease.of(Duration.ofMinutes(5))));

        assertThat(a.work().read(Template.of(FindingEntry.class), Duration.ofSeconds(40)))
                .hasValueSatisfying(finding -> assertThat(finding.summary()).isEqualTo("done: traced"));
        List<SpanData> spans = tracing.await(all -> all.stream().filter(s -> s.getName().equals("send work")).count() >= 2
                && all.stream().anyMatch(s -> s.getName().equals("process work")));

        SpanData request = Tracing.named(spans, "test.request");
        SpanData process = Tracing.named(spans, "process work");
        SpanData taskSend = spans.stream().filter(s -> s.getName().equals("send work")
                        && s.getParentSpanId().equals(request.getSpanId())).findFirst().orElseThrow();
        SpanData findingSend = spans.stream().filter(s -> s.getName().equals("send work")
                        && s.getParentSpanId().equals(process.getSpanId())).findFirst().orElseThrow();

        assertThat(taskSend.getKind()).isEqualTo(SpanKind.PRODUCER);
        assertThat(process.getKind()).isEqualTo(SpanKind.CONSUMER);
        assertThat(process.getParentSpanId()).as("the take joins the writer's span").isEqualTo(taskSend.getSpanId());
        assertThat(List.of(taskSend.getTraceId(), process.getTraceId(), findingSend.getTraceId()))
                .containsOnly(request.getTraceId());
        assertThat(process.getAttributes().asMap().toString())
                .contains("agentspaces.agent.name", "agentspaces.outcome=ok", "messaging.destination.name=work");
        assertThat(worker.handled.get()).isEqualTo(1);
    }
}
