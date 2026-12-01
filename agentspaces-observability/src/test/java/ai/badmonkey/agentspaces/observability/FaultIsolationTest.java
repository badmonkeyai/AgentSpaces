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

import ai.badmonkey.agentspaces.api.observation.SpaceWriteContext;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.test.Fixtures.FindingEntry;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** OT-O-04, OT-Q-REL-01: a broken handler never fails a write or a take; the work's own failures pass through. */
class FaultIsolationTest {

    private final Fleet fleet = new Fleet("otel-fault-v1");

    @AfterEach
    void tearDown() {
        fleet.close();
    }

    /** A handler that throws in one phase. */
    private static ObservationHandler<Observation.Context> throwingOn(String phase) {
        return new ObservationHandler<>() {
            @Override
            public boolean supportsContext(Observation.Context context) {
                return true;
            }

            @Override
            public void onStart(Observation.Context context) {
                fail("start");
            }

            @Override
            public void onScopeOpened(Observation.Context context) {
                fail("scope");
            }

            @Override
            public void onStop(Observation.Context context) {
                fail("stop");
            }

            private void fail(String now) {
                if (now.equals(phase)) {
                    throw new IllegalStateException("noisy handler fails on " + phase);
                }
            }
        };
    }

    @Test
    @Timeout(60)
    void writesAndTakesSurviveAHandlerThatThrowsInEveryPhase() throws Exception {
        for (String phase : new String[] {"start", "scope", "stop"}) {
            ObservationRegistry registry = ObservationRegistry.create();
            registry.observationConfig().observationHandler(throwingOn(phase));
            Fleet fresh = new Fleet("otel-fault-" + phase);
            try {
                Fleet.Peer peer = fresh.peer("solo-" + phase, null,
                        new MicrometerAgentSpacesInstrumentation(registry, AgentSpacesObservabilityProperties.defaults()));
                peer.binder().bind(new Workers.Worker());
                peer.work().write(new TaskEntry(phase, 1), Lease.of(Duration.ofMinutes(5)));
                assertThat(peer.work().read(Template.of(FindingEntry.class), Duration.ofSeconds(20)))
                        .as("a handler throwing on " + phase + " must not stop the work")
                        .hasValueSatisfying(finding -> assertThat(finding.summary()).isEqualTo("done: " + phase));
            } finally {
                fresh.close();
            }
        }
    }

    @Test
    void aFaultBuildingTheContextRunsTheWorkUnobserved() {
        MicrometerAgentSpacesInstrumentation instrumentation = new MicrometerAgentSpacesInstrumentation(
                ObservationRegistry.create(), AgentSpacesObservabilityProperties.defaults());
        String result = instrumentation.<SpaceWriteContext, String>observe(() -> {
            throw new IllegalStateException("broken context");
        }, context -> context == null ? "unobserved" : "observed");
        assertThat(result).isEqualTo("unobserved");
    }

    @Test
    void theWorksOwnFailurePropagatesUnchanged() {
        ObservationRegistry registry = ObservationRegistry.create();
        registry.observationConfig().observationHandler(context -> true);
        MicrometerAgentSpacesInstrumentation instrumentation =
                new MicrometerAgentSpacesInstrumentation(registry, AgentSpacesObservabilityProperties.defaults());
        IllegalArgumentException failure = new IllegalArgumentException("the handler's own failure");
        assertThatThrownBy(() -> instrumentation.observe(
                () -> new SpaceWriteContext("work", "", "T", "e", java.util.Map.of()), context -> {
                    throw failure;
                })).isSameAs(failure);
    }
}
