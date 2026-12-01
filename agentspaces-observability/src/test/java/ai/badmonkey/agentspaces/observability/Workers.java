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

import ai.badmonkey.agentspaces.agent.annotation.AgentSpec;
import ai.badmonkey.agentspaces.agent.annotation.SpaceTake;
import ai.badmonkey.agentspaces.test.Fixtures.FindingEntry;
import ai.badmonkey.agentspaces.test.Fixtures.TaskEntry;

import java.util.concurrent.atomic.AtomicInteger;

/** The agents the tests bind. */
final class Workers {

    private Workers() {
    }

    /** Takes a task and writes a finding into the same space. */
    @AgentSpec(name = "worker")
    public static class Worker {
        final AtomicInteger handled = new AtomicInteger();

        @SpaceTake(space = "work", lease = "PT1M", pollTimeout = "PT0.1S")
        public FindingEntry work(TaskEntry task) {
            handled.incrementAndGet();
            return new FindingEntry(task.topic(), "done: " + task.topic());
        }
    }
}
