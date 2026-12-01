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
import ai.badmonkey.agentspaces.api.observation.SpaceWriteContext;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.TakenEntry;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** OT-I-02, OT-W-03, OT-Q-PRF-01, OT-Q-REL-03: the default observes nothing and changes nothing. */
class NoOpInstrumentationTest {

    private final Fleet fleet = new Fleet("otel-noop-v1");

    @AfterEach
    void tearDown() {
        fleet.close();
    }

    @Test
    void theNoOpNeverCallsTheContextSupplier() {
        Supplier<SpaceWriteContext> refuses = () -> {
            throw new AssertionError("the no-op must not build a context");
        };
        String result = AgentSpacesInstrumentation.NOOP.observe(refuses, context -> context == null ? "ran" : "observed");
        assertThat(result).isEqualTo("ran");
        Supplier<String> work = () -> "w";
        assertThat(AgentSpacesInstrumentation.NOOP.wrap(work)).isSameAs(work);
    }

    @Test
    @Timeout(60)
    void aSpaceStartsOnTheNoOpAndSignsTheCallersTagsUnchanged() throws Exception {
        Fleet.Peer peer = fleet.peer("solo", null, AgentSpacesInstrumentation.NOOP);
        assertThat(peer.work().instrumentation()).isSameAs(AgentSpacesInstrumentation.NOOP);
        peer.work().write(new TaskEntry("plain", 1), Lease.of(Duration.ofMinutes(5)), Map.of("correlationId", "CLM-1"));

        Optional<? extends TakenEntry<TaskEntry>> taken = peer.work().take(Template.of(TaskEntry.class),
                Lease.of(Duration.ofMinutes(1)), Duration.ofSeconds(5));
        assertThat(taken).isPresent();
        assertThat(taken.get().tags()).containsExactly(Map.entry("correlationId", "CLM-1"));
    }
}
