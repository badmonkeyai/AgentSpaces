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
import ai.badmonkey.agentspaces.observability.AgentSpacesObservationDocumentation.HighCardinalityKeys;
import ai.badmonkey.agentspaces.observability.AgentSpacesObservationDocumentation.LowCardinalityKeys;
import io.micrometer.common.KeyValues;

/** The default names and keys of {@code agentspaces.agent.process} (srad/otel.md §3.3). */
public class DefaultSpaceProcessObservationConvention implements SpaceProcessObservationConvention {

    /** The shared instance. */
    public static final DefaultSpaceProcessObservationConvention INSTANCE = new DefaultSpaceProcessObservationConvention();

    @Override
    public String getName() {
        return AgentSpacesObservationDocumentation.PROCESS.getName();
    }

    @Override
    public String getContextualName(SpaceProcessContext context) {
        return "process " + context.space();
    }

    @Override
    public KeyValues getLowCardinalityKeyValues(SpaceProcessContext context) {
        return KeyValues.of(
                LowCardinalityKeys.MESSAGING_SYSTEM.withValue("agentspaces"),
                LowCardinalityKeys.MESSAGING_OPERATION.withValue("process"),
                LowCardinalityKeys.DESTINATION.withValue(context.space()),
                LowCardinalityKeys.GROUP.withValue(context.group()),
                LowCardinalityKeys.ENTRY_TYPE.withValue(context.entryType()),
                LowCardinalityKeys.AGENT.withValue(context.agent()),
                LowCardinalityKeys.OUTCOME.withValue(context.getError() == null ? "ok" : "error"));
    }

    @Override
    public KeyValues getHighCardinalityKeyValues(SpaceProcessContext context) {
        KeyValues values = KeyValues.of(HighCardinalityKeys.ENTRY_ID.withValue(context.entryId()));
        String correlation = context.getCarrier() == null ? null : context.getCarrier().get("correlationId");
        return correlation == null ? values : values.and(HighCardinalityKeys.CORRELATION_KEY.withValue(correlation));
    }
}
