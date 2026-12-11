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

/**
 * The warrants of a group (SPEC §7.5a, v0.1.39 draft): the four built-in roles, the three space postures, the
 * permission and its grammar, and the two reserved records a warranted group keeps in its {@code warrants} space,
 * the role book and the role grant, with their bounds, signatures and signer rules. This package holds the model
 * only; the index, the per-delta judgement and the join hook build on it. Stability: API, draft.
 */
package ai.badmonkey.agentspaces.api.warrants;
