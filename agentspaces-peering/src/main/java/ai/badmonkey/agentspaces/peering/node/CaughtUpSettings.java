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
package ai.badmonkey.agentspaces.peering.node;

import java.time.Duration;
import java.util.Objects;

/**
 * The bounds of the caught-up rule (SPEC §7.3, srad/replica-caught-up.md §2.5, §3.3), the node's defaults for every
 * space it opens ({@code agentspaces.space.caught-up.*}); a space's builder may set its own.
 *
 * @param peers        the distinct holders whose covers it takes, from 1 to 8; 1 by default
 * @param alone        how long no holder may be in view, after the later of opening and the last admission, before
 *                     the replica counts as the group's only one; from 1 s to 10 min, 30 s by default
 * @param ceiling      how long a catch-up may last at most, logged as a warning when it ends one; 0 for none, up to
 *                     1 h, 5 min by default
 * @param rearmAfter   how long the view must have been empty for the next member to re-arm a caught-up replica; 0
 *                     never re-arms, up to 1 h, 2 min by default
 * @param preferKeeper whether a keeper ({@code space.keeper=1}) holding the space must be among the covers while one
 *                     is in view; true by default
 */
public record CaughtUpSettings(int peers, Duration alone, Duration ceiling, Duration rearmAfter,
                               boolean preferKeeper) {

    /** The fewest and the most holders a space may ask covers from. */
    public static final int PEERS_FLOOR = 1;
    public static final int PEERS_CEILING = 8;
    /** The bounds of the lone bound. */
    public static final Duration ALONE_FLOOR = Duration.ofSeconds(1);
    public static final Duration ALONE_CEILING = Duration.ofMinutes(10);
    /** The longest ceiling and re-arm wait. */
    public static final Duration CEILING_CEILING = Duration.ofHours(1);
    public static final Duration REARM_CEILING = Duration.ofHours(1);

    /** The defaults of srad/replica-caught-up.md §3.3 (owner decision RC2). */
    public static final CaughtUpSettings DEFAULTS = new CaughtUpSettings(1, Duration.ofSeconds(30),
            Duration.ofMinutes(5), Duration.ofMinutes(2), true);

    /** Checks each bound, naming the one out of range. */
    public CaughtUpSettings {
        Objects.requireNonNull(alone, "alone");
        Objects.requireNonNull(ceiling, "ceiling");
        Objects.requireNonNull(rearmAfter, "rearmAfter");
        if (peers < PEERS_FLOOR || peers > PEERS_CEILING) {
            throw new IllegalArgumentException("caught-up peers must be from " + PEERS_FLOOR + " to "
                    + PEERS_CEILING + ", not " + peers);
        }
        if (alone.compareTo(ALONE_FLOOR) < 0 || alone.compareTo(ALONE_CEILING) > 0) {
            throw new IllegalArgumentException("caught-up alone must be from 1 s to 10 min, not " + alone);
        }
        if (ceiling.isNegative() || ceiling.compareTo(CEILING_CEILING) > 0) {
            throw new IllegalArgumentException("caught-up ceiling must be from 0 (none) to 1 h, not " + ceiling);
        }
        if (rearmAfter.isNegative() || rearmAfter.compareTo(REARM_CEILING) > 0) {
            throw new IllegalArgumentException("caught-up rearm-after must be from 0 (never) to 1 h, not "
                    + rearmAfter);
        }
    }

    /** @param value the holders; a copy with it */
    public CaughtUpSettings withPeers(int value) {
        return new CaughtUpSettings(value, alone, ceiling, rearmAfter, preferKeeper);
    }

    /** @param value the lone bound; a copy with it */
    public CaughtUpSettings withAlone(Duration value) {
        return new CaughtUpSettings(peers, value, ceiling, rearmAfter, preferKeeper);
    }

    /** @param value the ceiling; a copy with it */
    public CaughtUpSettings withCeiling(Duration value) {
        return new CaughtUpSettings(peers, alone, value, rearmAfter, preferKeeper);
    }

    /** @param value the re-arm wait; a copy with it */
    public CaughtUpSettings withRearmAfter(Duration value) {
        return new CaughtUpSettings(peers, alone, ceiling, value, preferKeeper);
    }

    /** @param value whether a keeper holder must cover; a copy with it */
    public CaughtUpSettings withPreferKeeper(boolean value) {
        return new CaughtUpSettings(peers, alone, ceiling, rearmAfter, value);
    }
}
