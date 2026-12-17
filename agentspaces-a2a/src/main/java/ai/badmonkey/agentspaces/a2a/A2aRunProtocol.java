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

import ai.badmonkey.agentspaces.api.space.Space;

import java.util.Map;
import java.util.Optional;

/**
 * How a runtime that serves agents with runs (a run that can fail with a reason, stop for an answer, or be
 * cancelled) tells the action binding about them. The binding reads typed results and space semantics itself; a
 * runtime adds the rest through this interface, keyed by the task's {@code a2a.task} tag, so the gateway names no
 * runtime's records. Spring AI Agent's served agents implement it in {@code agentspaces-springai-agent}.
 */
public interface A2aRunProtocol {

    /**
     * What a run says about a task, besides a typed result.
     *
     * @param state    {@code failed}, {@code rejected} (a rule declined the run before any work), {@code canceled},
     *                 {@code input-required}, {@code auth-required} (the run waits for the caller's sign-in or consent),
     *                 or {@code working} with a message (the run waits for someone else's answer, such as a desk's)
     * @param message  the status message: the failure's reason, the question
     * @param metadata the status message's metadata: for {@code input-required}, the type the answer must decode to
     *                 ({@code agentspaces.answerType}) and the value the run proposes ({@code agentspaces.payload})
     */
    record Outcome(String state, String message, Map<String, String> metadata) {

        /** Normalizes absent metadata. */
        public Outcome {
            metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
        }
    }

    /**
     * The run's outcome for a task, read from the space the task's entry went to.
     *
     * @param space  the action's space
     * @param taskId the task
     * @return the outcome, or empty while the run has none to tell
     */
    Optional<Outcome> outcome(Space space, String taskId);

    /**
     * Answers a task's run that waits for its caller.
     *
     * @param space     the action's space
     * @param taskId    the task
     * @param valueJson the caller's answer as JSON
     * @param tags      tags the answer carries, the task's own among them
     */
    void answer(Space space, String taskId, String valueJson, Map<String, String> tags);

    /**
     * Cancels a task's run that a worker holds, or that waits for an answer.
     *
     * @param space  the action's space
     * @param taskId the task
     * @param caller who cancels
     * @return whether a run was found to cancel
     */
    boolean cancel(Space space, String taskId, String caller);
}
