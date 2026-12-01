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
package ai.badmonkey.agentspaces.api.observation;

/**
 * A space that observes its writes through an {@link AgentSpacesInstrumentation} (srad/otel.md OT-I-03). The
 * binder hands every space it registers its current instrumentation.
 */
public interface InstrumentedSpace {

    /**
     * Sets the instrumentation this space observes its writes with.
     *
     * @param instrumentation the instrumentation; {@link AgentSpacesInstrumentation#NOOP} turns observing off
     */
    void instrumentation(AgentSpacesInstrumentation instrumentation);

    /**
     * The instrumentation in use.
     *
     * @return the current instrumentation, {@link AgentSpacesInstrumentation#NOOP} by default
     */
    AgentSpacesInstrumentation instrumentation();
}
