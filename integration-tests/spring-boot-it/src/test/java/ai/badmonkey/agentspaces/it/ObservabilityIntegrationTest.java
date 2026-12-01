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
import ai.badmonkey.agentspaces.api.observation.AgentSpacesInstrumentation;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.it.FleetItApp.ItFinding;
import ai.badmonkey.agentspaces.it.FleetItApp.ItTask;
import ai.badmonkey.agentspaces.observability.MicrometerAgentSpacesInstrumentation;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * srad/otel.md OT-B-01, OT-B-02, OT-B-04, OT-Q-AVL-01, OT-Q-SEC-03: real Spring Boot with
 * {@code spring-boot-starter-opentelemetry} and {@code agentspaces-observability}, configuration only. Spans go to
 * an in-memory exporter bean in place of an OTLP collector.
 */
class ObservabilityIntegrationTest {

    /** Captures spans; a plain source class, so the application's component scan never picks it up. */
    static class SpanCapture {
        @Bean
        InMemorySpanExporter inMemorySpanExporter() {
            return InMemorySpanExporter.create();
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }

    private static ConfigurableApplicationContext boot(Map<String, Object> extra) throws IOException {
        Map<String, Object> properties = new HashMap<>(Map.of(
                "spring.main.web-application-type", "none",
                "spring.application.name", "otel-it",
                "agentspaces.bind", "127.0.0.1:" + freePort(),
                "agentspaces.tick-millis", "200",
                "agentspaces.groups[0].name", "it-fleet",
                "agentspaces.groups[0].founding", "spring-it-otel-v1",
                "agentspaces.groups[0].spaces[0].name", "tasks",
                "agentspaces.groups[0].spaces[0].settle-window-millis", "100",
                "agentspaces.groups[0].spaces[1].name", "findings",
                "agentspaces.groups[0].spaces[1].settle-window-millis", "100"));
        properties.put("management.tracing.sampling.probability", "1.0");
        properties.put("management.opentelemetry.tracing.export.schedule-delay", "100ms");
        properties.put("management.otlp.metrics.export.enabled", "false");
        properties.putAll(extra);
        return new SpringApplicationBuilder(FleetItApp.class, SpanCapture.class).properties(properties).run();
    }

    private static void workOneTask(AgentSpaces spaces, String topic) {
        spaces.group("it-fleet").space("tasks").write(new ItTask(topic, 1), Lease.of(Duration.ofMinutes(10)));
        assertThat(spaces.group("it-fleet").space("findings").read(Template.of(ItFinding.class), Duration.ofSeconds(20)))
                .hasValueSatisfying(finding -> assertThat(finding.summary()).isEqualTo("done: " + topic));
    }

    private static List<SpanData> await(InMemorySpanExporter exporter, int processSpans) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        List<SpanData> spans = exporter.getFinishedSpanItems();
        while (spans.stream().filter(s -> s.getName().equals("process tasks")).count() < processSpans
                && System.nanoTime() < deadline) {
            Thread.sleep(50);
            spans = exporter.getFinishedSpanItems();
        }
        return spans;
    }

    @Test
    @Timeout(120)
    void withTheStarterAndTheModuleATakeIsTracedWithNoCode() throws Exception {
        try (ConfigurableApplicationContext context = boot(Map.of())) {
            AgentSpaces spaces = context.getBean(AgentSpaces.class);
            AgentSpacesInstrumentation instrumentation = context.getBean(AgentSpacesInstrumentation.class);
            assertThat(instrumentation).isInstanceOf(MicrometerAgentSpacesInstrumentation.class);
            assertThat(spaces.instrumentation()).isSameAs(instrumentation);

            workOneTask(spaces, "zero code");

            List<SpanData> spans = await(context.getBean(InMemorySpanExporter.class), 1);
            SpanData process = spans.stream().filter(s -> s.getName().equals("process tasks")).findFirst().orElseThrow();
            SpanData taskSend = spans.stream().filter(s -> s.getName().equals("send tasks")).findFirst().orElseThrow();
            SpanData findingSend = spans.stream().filter(s -> s.getName().equals("send findings")).findFirst()
                    .orElseThrow();
            assertThat(process.getKind()).isEqualTo(SpanKind.CONSUMER);
            assertThat(process.getParentSpanId()).isEqualTo(taskSend.getSpanId());
            assertThat(findingSend.getParentSpanId()).isEqualTo(process.getSpanId());
            assertThat(List.of(process.getTraceId(), findingSend.getTraceId())).containsOnly(taskSend.getTraceId());
            assertThat(process.getAttributes().asMap().toString())
                    .contains("agentspaces.agent.name=it-researcher", "agentspaces.outcome=ok");
        }
    }

    @Test
    @Timeout(120)
    void oneSwitchTurnsItAllOff() throws Exception {
        try (ConfigurableApplicationContext context = boot(Map.of("agentspaces.observability.enabled", "false"))) {
            AgentSpaces spaces = context.getBean(AgentSpaces.class);
            assertThat(context.getBeanNamesForType(AgentSpacesInstrumentation.class)).isEmpty();
            assertThat(spaces.instrumentation()).isSameAs(AgentSpacesInstrumentation.NOOP);

            workOneTask(spaces, "switched off");

            Thread.sleep(500); // past the 100 ms export delay
            assertThat(context.getBean(InMemorySpanExporter.class).getFinishedSpanItems())
                    .extracting(SpanData::getName)
                    .noneMatch(name -> name.startsWith("send ") || name.startsWith("process "));
        }
    }
}
