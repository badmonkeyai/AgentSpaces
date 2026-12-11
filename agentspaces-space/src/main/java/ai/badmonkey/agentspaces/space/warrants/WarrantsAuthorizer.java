/*
 * Copyright 2026 Bad Monkey, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ai.badmonkey.agentspaces.space.warrants;

import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.api.warrants.Permission;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.PeerId;

import java.time.InstantSource;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * The {@link Authorizer} of a warranted group (srad/authorization.md D3, AZ-E-05, E-06): every operation is answered
 * from the group's {@link WarrantsIndex}. {@code SPACE_WRITE}, {@code SPACE_TAKE} and {@code SPACE_READ} in the scope
 * of a space name are the agent's rights there (a peer is asked as its own peer subject); {@code KEY_HOLDER} with a
 * space name for its scope is {@code read} on that space; any other operation is answered from the role book's
 * {@code op} permissions when the book names the operation, and otherwise by the group's other authorizer, today's
 * default. An officer holds every operation.
 */
public final class WarrantsAuthorizer implements Authorizer {

    private final WarrantsIndex index;
    private final Authorizer fallback;
    private final InstantSource clock;

    /**
     * The authorizer of one warranted group.
     *
     * @param index    the group's index
     * @param fallback the group's other authorizer, asked for operations the book does not name
     * @param clock    the space clock the index judges on
     */
    public WarrantsAuthorizer(WarrantsIndex index, Authorizer fallback, InstantSource clock) {
        this.index = Objects.requireNonNull(index, "index");
        this.fallback = Objects.requireNonNull(fallback, "fallback");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** The group's index this authorizer reads. */
    public WarrantsIndex index() {
        return index;
    }

    @Override
    public boolean permits(PeerId peer, Operation operation, String scope) {
        Objects.requireNonNull(peer, "peer");
        return permits(new AgentId(peer, WarrantsIndex.PEER_ASKS), operation, scope, true);
    }

    @Override
    public boolean permits(AgentId agent, Operation operation, String scope) {
        Objects.requireNonNull(agent, "agent");
        return permits(agent, operation, scope, false);
    }

    private boolean permits(AgentId agent, Operation operation, String scope, boolean asPeer) {
        Objects.requireNonNull(operation, "operation");
        long now = clock.millis();
        String s = scope == null ? "" : scope;
        if (index.isOfficer(agent, now)) {
            return true;
        }
        switch (operation) {
            case SPACE_WRITE, SPACE_TAKE, SPACE_READ -> {
                if (s.isEmpty()) {
                    return fallback.permits(agent.peer(), operation, s);
                }
                String verb = operation == Operation.SPACE_WRITE ? Permission.WRITE
                        : operation == Operation.SPACE_TAKE ? Permission.TAKE : Permission.READ;
                return index.judge(agent, verb, s, null, false, Map.of(), now).permitted()
                        || (!Permission.READ.equals(verb)
                        && index.judge(agent, verb, s, null, true, Map.of(), now).permitted());
            }
            case KEY_HOLDER -> {
                if (!s.isEmpty() && index.book(now).map(b -> b.spaces().containsKey(s)).orElse(false)) {
                    return index.judge(agent, Permission.READ, s, null, false, Map.of(), now).permitted();
                }
            }
            default -> {
                // the book's op permissions below
            }
        }
        Optional<Boolean> named = index.judgeOperation(agent, operation.name(), s, now);
        if (named.isPresent()) {
            return named.get();
        }
        return asPeer ? fallback.permits(agent.peer(), operation, s) : fallback.permits(agent, operation, s);
    }

    @Override
    public Granularity granularity(Operation operation, String scope) {
        // grants may name agents, so the space questions are per agent; the rest follow the book or the fallback
        return switch (operation) {
            case SPACE_WRITE, SPACE_TAKE, SPACE_READ -> Granularity.AGENT;
            default -> fallback.granularity(operation, scope);
        };
    }

    @Override
    public String toString() {
        return "WarrantsAuthorizer[" + index.group().value() + ", fallback=" + fallback + "]";
    }
}
