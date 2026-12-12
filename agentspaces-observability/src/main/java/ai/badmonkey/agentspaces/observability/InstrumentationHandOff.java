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

import ai.badmonkey.agentspaces.agent.AgentSpaces;
import ai.badmonkey.agentspaces.api.observation.AgentSpacesInstrumentation;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.SmartLifecycle;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * Hands the instrumentation to the {@link AgentSpaces} facade once every singleton exists (srad/otel.md OT-B-01;
 * srad/springai-callback-updates.md §10.15). The facade passes it to every group's binder and spaces, and to groups
 * registered later.
 *
 * <p>It is a lifecycle at the earliest phase, not a post-processor on the facade: resolving the instrumentation builds
 * the observation registry and with it every observation handler, and a handler that needs the fleet (the fleet usage
 * meter, or an application's own) would then need the facade while the facade is still being created, a bean cycle.
 * At the earliest phase it still runs before any other lifecycle starts: served agents, take loops and rule gates are
 * observed from their first entry. Work done while the context is being built, before this phase, is not observed.
 */
final class InstrumentationHandOff implements SmartLifecycle {

    private final ObjectProvider<AgentSpaces> spaces;
    private final Supplier<AgentSpacesInstrumentation> instrumentation;
    private volatile boolean running;

    InstrumentationHandOff(ObjectProvider<AgentSpaces> spaces, Supplier<AgentSpacesInstrumentation> instrumentation) {
        this.spaces = Objects.requireNonNull(spaces, "spaces");
        this.instrumentation = Objects.requireNonNull(instrumentation, "instrumentation");
    }

    @Override
    public void start() {
        AgentSpacesInstrumentation bound = instrumentation.get();
        if (bound != null && bound != AgentSpacesInstrumentation.NOOP) {
            spaces.orderedStream().forEach(facade -> facade.instrumentation(bound));
        }
        running = true;
    }

    @Override
    public void stop() {
        running = false; // the facade keeps its instrumentation until it closes
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** The earliest phase: before every other lifecycle, so their work is observed from the start. */
    @Override
    public int getPhase() {
        return Integer.MIN_VALUE;
    }
}
