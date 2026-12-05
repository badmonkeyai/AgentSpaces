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
package ai.badmonkey.agentspaces.a2a;

import java.util.Optional;

/**
 * What the gateway asks of a task binding: one turns A2A messages into space entries for the agents it serves, and
 * reads each task's state back out of the space. The text binding ({@link A2aTaskBinding}) serves every agent with
 * one text entry type; the action binding ({@link A2aActionBinding}) serves card actions with their own records. The
 * gateway asks the action binding first.
 *
 * <p>A binding scopes tasks to the caller that created them: {@link #get} and {@link #cancel} answer empty, as for an
 * unknown task, when another caller asks (a binding that does not authenticate callers ignores it).
 */
public interface A2aTasks {

    /** Whether this binding serves messages for an agent. */
    boolean serves(String agentName);

    /**
     * A new task for the agent, or, when the message names a task, a follow-up on it.
     *
     * @param agentName the agent the message is for
     * @param message   the message
     * @param caller    the authenticated subject, or empty when the gateway authenticates none
     * @return the task as it stands after the message
     * @throws A2aRequestException when the message cannot be taken (a part that fits no record, a task that is not
     *                             waiting for input)
     */
    A2aMessages.Task send(String agentName, A2aMessages.Incoming message, String caller);

    /** A task as it stands, when this binding holds it for this caller. */
    Optional<A2aMessages.Task> get(String taskId, String caller);

    /** Cancels a task, when this binding holds it for this caller. */
    Optional<A2aMessages.Task> cancel(String taskId, String caller);
}
