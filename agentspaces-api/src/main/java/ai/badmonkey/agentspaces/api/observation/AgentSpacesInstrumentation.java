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

import io.micrometer.observation.Observation;

import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The core's only instrumentation call (srad/otel.md OT-I-01), after Embabel's {@code AgentInstrumentation}.
 * Every space, binder and facade starts with {@link #NOOP}, which runs the work and nothing else; an
 * implementation bound by the host (for example {@code MicrometerAgentSpacesInstrumentation}) observes it.
 */
public interface AgentSpacesInstrumentation {

    /** Runs the work and nothing else: never calls the context supplier, allocates nothing. */
    AgentSpacesInstrumentation NOOP = NoOpAgentSpacesInstrumentation.INSTANCE;

    /**
     * Observes one unit of work.
     *
     * @param context supplies the context the observation runs with; never called by the no-op
     * @param work    the work; it receives the context when an observation runs with it, and {@code null} when
     *                nothing observes it (the no-op, a predicate that declined, or a fault in the observation
     *                machinery), in which case the work proceeds exactly as it would without instrumentation
     * @param <C>     the context type
     * @param <T>     the work's result
     * @return the work's result
     */
    <C extends Observation.Context, T> T observe(Supplier<C> context, Function<? super C, T> work);

    /**
     * Carries the observation current on this thread to work that will run on another thread.
     *
     * @param work the work to run elsewhere
     * @param <T>  its result
     * @return work that runs with the captured observation in scope; the no-op returns {@code work} unchanged
     */
    default <T> Supplier<T> wrap(Supplier<T> work) {
        return work;
    }
}
