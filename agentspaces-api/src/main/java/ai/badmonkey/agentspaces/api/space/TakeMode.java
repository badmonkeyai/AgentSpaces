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
 * How a take on a {@code LEASE_RACE} space waits for its race (SPEC §7.4; srad/provisional-take.md).
 *
 * <p>{@link #GUARDED}, the default, publishes its claim, waits the space's settle window, and returns the entry only
 * if its claim won: the taker acts at most once. {@link #PROVISIONAL} returns the entry as soon as its claim is
 * published and judges the same race after the same window, off the taker's path: the work may run on a loser as well
 * as on the winner, and a losing taker's result is withdrawn. Use it only for work that may run twice, such as a read;
 * never for work with effects. {@code AUCTION} and {@code ORDERED} spaces always take guarded.
 */
public enum TakeMode {
    /** Claim, wait the settle window, act only on a won claim. */
    GUARDED,
    /** Claim, act at once; the claim settles after the window, and a lost take's result is withdrawn. */
    PROVISIONAL
}
