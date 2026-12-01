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

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationPredicate;

import java.util.Objects;

/**
 * Applies {@code trace-space-writes} and {@code trace-agent-process} (srad/otel.md OT-B-03), as Embabel's
 * predicates apply its {@code trace-*} flags. A declined observation is a no-op: no span, no timer, no trace tag.
 */
public final class AgentSpacesObservationPredicate implements ObservationPredicate {

    private final AgentSpacesObservabilityProperties properties;

    /**
     * Creates the predicate.
     *
     * @param properties the properties, read on every test so a refresh takes effect
     */
    public AgentSpacesObservationPredicate(AgentSpacesObservabilityProperties properties) {
        this.properties = Objects.requireNonNull(properties, "properties");
    }

    @Override
    public boolean test(String name, Observation.Context context) {
        if (AgentSpacesObservationDocumentation.WRITE.getName().equals(name)) {
            return properties.isTraceSpaceWrites();
        }
        if (AgentSpacesObservationDocumentation.PROCESS.getName().equals(name)) {
            return properties.isTraceAgentProcess();
        }
        return true;
    }
}
