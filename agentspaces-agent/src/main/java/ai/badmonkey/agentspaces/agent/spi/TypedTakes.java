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
package ai.badmonkey.agentspaces.agent.spi;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * An agent made of {@link TypedTake}s: the one card they publish (its name, description, goals and meta) and the takes.
 * It is a bindable value: {@code GroupContext.bindTakes} binds it directly, and {@code AgentBinder.bind(Object, ...)}
 * accepts it, so a flow manifest (AS-053) can place it from the catalogue like an annotated bean. A flow places its
 * takes as stages in the manifest's lane ({@link #asStages()}), because the previous stage's results there carry no
 * {@code aspace.action} tag.
 *
 * @param name        the agent's local name, used when the binder is given none
 * @param description the card's description
 * @param goals       the card's goals
 * @param meta        the card's cost hints (a framework name, versions), never null
 * @param takes       the takes, at least one, with distinct names
 */
public record TypedTakes(String name, String description, List<String> goals, Map<String, String> meta,
                         List<TypedTake> takes) {

    public TypedTakes {
        Objects.requireNonNull(name, "name");
        description = description == null ? "" : description;
        goals = goals == null ? List.of() : List.copyOf(goals);
        meta = meta == null ? Map.of() : Map.copyOf(meta);
        takes = List.copyOf(Objects.requireNonNull(takes, "takes"));
        if (takes.isEmpty()) {
            throw new IllegalArgumentException("an agent of typed takes binds at least one take: " + name);
        }
        if (takes.stream().map(TypedTake::name).distinct().count() != takes.size()) {
            throw new IllegalArgumentException("typed takes of one agent need distinct names: " + name);
        }
    }

    /**
     * An agent of the given takes, with no description, goals or meta.
     *
     * @param name  the agent's local name
     * @param takes the takes
     * @return the agent
     */
    public static TypedTakes of(String name, TypedTake... takes) {
        return new TypedTakes(name, "", List.of(), Map.of(), List.of(takes));
    }

    public TypedTakes withDescription(String description) {
        return new TypedTakes(name, description, goals, meta, takes);
    }

    public TypedTakes withGoals(List<String> goals) {
        return new TypedTakes(name, description, goals, meta, takes);
    }

    public TypedTakes withMeta(Map<String, String> meta) {
        return new TypedTakes(name, description, goals, meta, takes);
    }

    /** The same agent with every take unscoped: how a flow places it in a lane. */
    public TypedTakes asStages() {
        return new TypedTakes(name, description, goals, meta, takes.stream().map(TypedTake::asStage).toList());
    }
}
