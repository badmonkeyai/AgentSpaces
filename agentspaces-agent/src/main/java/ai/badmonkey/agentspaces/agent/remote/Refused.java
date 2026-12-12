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
package ai.badmonkey.agentspaces.agent.remote;

/**
 * The answer to a call whose result the rule gate refused where it would be written (SPEC §10.6; srad/springai-callback-
 * updates.md §10.12). The worker's binder finishes the take, so the call is not retried (the same work would be refused
 * again), and writes this in the result's place, carrying the call's {@code aspace.reply} and step tags. An invoker that
 * knows it reads the refusal at once; one that does not times out as before.
 *
 * @param v      the record version, {@value #VERSION}
 * @param unit   the rule unit that refused, or empty for the gate itself (a missing book, a rule error)
 * @param key    the key the rule judged
 * @param kind   why, one of the gate's decision kinds ({@code rule}, {@code approval-required}, {@code approval-mismatch},
 *               {@code approval-used}, {@code rule-book-missing}, {@code rule-error}, ...)
 * @param reason the gate's reason, for people
 */
public record Refused(int v, String unit, String key, String kind, String reason) {

    public static final int VERSION = 1;

    /** Normalizes absent text to empty. */
    public Refused {
        unit = unit == null ? "" : unit;
        key = key == null ? "" : key;
        kind = kind == null ? "" : kind;
        reason = reason == null ? "" : reason;
    }
}
