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

import ai.badmonkey.agentspaces.agent.TakeContext;

/**
 * Runs one taken entry of a {@link TypedTake}: the untyped form the binder stores. The crash semantics are the
 * binder's, as for a {@code @SpaceTake} method and a {@link TakeInvoker}: a returned value is written and the take
 * completed, an exception lets the take lease lapse so another worker takes the entry, {@code null} completes the
 * take with nothing written. The handler runs with its {@link TakeContext} bound, so {@code TakeContext.current()}
 * works inside it.
 */
@FunctionalInterface
public interface TakeHandler {

    /**
     * Runs one taken entry.
     *
     * @param entry   the taken entry, an instance of the take's entry type
     * @param context the take context: the taken entry, its lease (renew it for long work), the agent id
     * @return the result to write, or null for none
     * @throws Exception to let the lease lapse
     */
    Object handle(Object entry, TakeContext context) throws Exception;
}
