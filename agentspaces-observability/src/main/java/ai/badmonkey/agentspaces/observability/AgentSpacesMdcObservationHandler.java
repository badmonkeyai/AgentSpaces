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
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import org.slf4j.MDC;

/**
 * Puts the agent, space and entry id into the SLF4J MDC while a take is processed (srad/otel.md OT-O-06), as
 * Embabel puts its run, agent and action. Registered only when SLF4J is present and
 * {@code agentspaces.observability.mdc-propagation} is true.
 */
public final class AgentSpacesMdcObservationHandler implements ObservationHandler<SpaceProcessContext> {

    /** The agent's local name. */
    public static final String AGENT = "agentspaces.agent.name";
    /** The space name. */
    public static final String SPACE = "agentspaces.space";
    /** The entry id. */
    public static final String ENTRY = "agentspaces.entry.id";

    @Override
    public boolean supportsContext(Observation.Context context) {
        return context instanceof SpaceProcessContext;
    }

    @Override
    public void onScopeOpened(SpaceProcessContext context) {
        MDC.put(AGENT, context.agent());
        MDC.put(SPACE, context.space());
        MDC.put(ENTRY, context.entryId());
    }

    @Override
    public void onScopeClosed(SpaceProcessContext context) {
        MDC.remove(AGENT);
        MDC.remove(SPACE);
        MDC.remove(ENTRY);
    }
}
