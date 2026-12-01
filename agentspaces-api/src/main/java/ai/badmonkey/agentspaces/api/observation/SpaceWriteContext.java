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
import io.micrometer.observation.transport.SenderContext;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * The context of one entry write (srad/otel.md §3.2): a Micrometer {@link SenderContext} whose carrier is a copy
 * of the caller's tags, in arrival order. A tracing handler writes W3C trace context into the carrier when the
 * observation starts, under the {@link TraceTags} rules, and the space then signs the carrier's tags.
 */
public final class SpaceWriteContext extends SenderContext<Map<String, String>> {

    private final String space;
    private final String group;
    private final String entryType;
    private final String entryId;
    private volatile boolean carry = true;

    /**
     * Creates the context.
     *
     * @param space     the space name
     * @param group     the group's name, or an empty string when the space does not know it
     * @param entryType the entry's schema name
     * @param entryId   the entry id
     * @param tags      the caller's tags; copied, so the caller's map is never changed
     */
    public SpaceWriteContext(String space, String group, String entryType, String entryId, Map<String, String> tags) {
        super(SpaceWriteContext::put, Kind.PRODUCER);
        this.space = Objects.requireNonNull(space, "space");
        this.group = group == null ? "" : group;
        this.entryType = entryType == null ? "" : entryType;
        this.entryId = entryId == null ? "" : entryId;
        setCarrier(new LinkedHashMap<>(tags == null ? Map.of() : tags));
        setRemoteServiceName("agentspaces");
        setContextualName("send " + space);
    }

    private static void put(Map<String, String> carrier, String key, String value) {
        TraceTags.put(carrier, key, value);
    }

    @Override
    public io.micrometer.observation.transport.Propagator.Setter<Map<String, String>> getSetter() {
        return carry ? super.getSetter() : (carrier, key, value) -> { };
    }

    /** @return the space name */
    public String space() {
        return space;
    }

    /** @return the group name, or an empty string */
    public String group() {
        return group;
    }

    /** @return the entry's schema name */
    public String entryType() {
        return entryType;
    }

    /** @return the entry id */
    public String entryId() {
        return entryId;
    }

    /** @return whether trace context is written into the carrier */
    public boolean carry() {
        return carry;
    }

    /**
     * Sets whether trace context is written into the carrier ({@code agentspaces.observability.carry-trace-context}).
     *
     * @param carry false to write nothing
     */
    public void carry(boolean carry) {
        this.carry = carry;
    }
}
