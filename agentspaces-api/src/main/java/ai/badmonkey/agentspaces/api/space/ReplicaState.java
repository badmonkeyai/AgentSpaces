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
package ai.badmonkey.agentspaces.api.space;

/**
 * Whether a replica holds what the members it can reach held when it opened (SPEC §7.3, <em>The caught-up state</em>;
 * srad/replica-caught-up.md). A local space, and a space that is not replicated, is always {@link #CAUGHT_UP}.
 */
public enum ReplicaState {
    /** The replica opened, or re-armed, and has not yet earned the rule's evidence. */
    CATCHING_UP,
    /** The rule held: covered by enough holders, alone for the bound, past the ceiling, or local. Sticky. */
    CAUGHT_UP
}
