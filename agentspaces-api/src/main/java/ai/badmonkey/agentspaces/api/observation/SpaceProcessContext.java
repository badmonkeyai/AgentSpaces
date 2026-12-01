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

import io.micrometer.observation.transport.Kind;
import io.micrometer.observation.transport.ReceiverContext;

import java.util.Map;
import java.util.Objects;

/**
 * The context of one taken entry's processing by an agent (srad/otel.md §3.2): a Micrometer
 * {@link ReceiverContext} whose carrier is the taken entry's signed tags. A tracing handler reads W3C trace
 * context from it under the {@link TraceTags} rules, so the processing joins the writer's trace.
 */
public final class SpaceProcessContext extends ReceiverContext<Map<String, String>> {

    private final String space;
    private final String group;
    private final String agent;
    private final String entryType;
    private final String entryId;

    /**
     * Creates the context.
     *
     * @param space     the space name
     * @param group     the group's name, or an empty string
     * @param agent     the processing agent's local name
     * @param entryType the entry's schema name
     * @param entryId   the entry id
     * @param tags      the taken entry's tags, read only
     */
    public SpaceProcessContext(String space, String group, String agent, String entryType, String entryId,
                               Map<String, String> tags) {
        super(TraceTags::get, Kind.CONSUMER);
        this.space = Objects.requireNonNull(space, "space");
        this.group = group == null ? "" : group;
        this.agent = agent == null ? "" : agent;
        this.entryType = entryType == null ? "" : entryType;
        this.entryId = entryId == null ? "" : entryId;
        setCarrier(tags == null ? Map.of() : tags);
        setRemoteServiceName("agentspaces");
        setContextualName("process " + space);
    }

    /** @return the space name */
    public String space() {
        return space;
    }

    /** @return the group name, or an empty string */
    public String group() {
        return group;
    }

    /** @return the agent's local name */
    public String agent() {
        return agent;
    }

    /** @return the entry's schema name */
    public String entryType() {
        return entryType;
    }

    /** @return the entry id */
    public String entryId() {
        return entryId;
    }
}
