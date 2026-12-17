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

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.TreeSet;

/**
 * The catch-up standing hints of SPEC §7.3 (step 2 of srad/replica-caught-up.md §3.5): two keys in a member's signed
 * resource hints, as {@code space.keeper} is one. Pure functions, so every port encodes and reads them the same way.
 *
 * <ul>
 *   <li>{@value #STANDING_HINT}{@code =1}: the member's hints report its catch-up state. A member without it has
 *       unknown standing, and its covers count as before the hints existed.</li>
 *   <li>{@value #CATCHING_HINT}: the spaces of the group the member still has catching up, sorted and comma-separated,
 *       or {@value #ALL} when every space it has open catches up (none open counts as every), when the list would pass
 *       {@value #MAX_BYTES} bytes, or when a name could not be listed (it holds a comma or is {@value #ALL}). Absent
 *       when none catches up. {@value #ALL} only ever overstates: a space it does not name truly is caught up. A
 *       space that turned caught up only by the fallback stays listed (srad/replica-caught-up.md §22.1), so a reader
 *       that knows only these two keys already treats it as catching.</li>
 *   <li>{@value #FALLBACK_HINT}: the companion of {@value #CATCHING_HINT}. Among the spaces that list names, those that
 *       are caught up, but only by the fallback (the whole group restarted, or the member saw only restarted members),
 *       in the same form: sorted, comma-separated, or {@value #ALL} when every open space turned so, when the list
 *       would pass {@value #MAX_BYTES} bytes, or when a name could not be listed. Absent when none did. It is read only
 *       for a space {@value #CATCHING_HINT} lists, so it never makes a member more trusted; it says why the member
 *       lists the space.</li>
 * </ul>
 */
public final class StandingHints {

    /** The hint that says a member's hints report its catch-up state. */
    public static final String STANDING_HINT = "space.standing";
    /** The hint that names the spaces a member still has catching up. */
    public static final String CATCHING_HINT = "space.catching";
    /** The hint that names, among the listed spaces, those caught up only by the fallback (§22.1). */
    public static final String FALLBACK_HINT = "space.fallback";
    /** The value of {@link #CATCHING_HINT} that names every space. */
    public static final String ALL = "*";
    /** The longest list of names, in UTF-8 bytes, before {@link #ALL} replaces it. */
    public static final int MAX_BYTES = 512;

    /** A member's standing for one space, as its newest admitted advertisement says it. */
    public enum Standing {
        /** No {@link #STANDING_HINT}: an older node or a port without the hints. Counts as before them. */
        UNKNOWN,
        /** It reports its standing and does not list the space: caught up there. */
        CAUGHT_UP,
        /** It reports its standing and lists the space, or {@link #ALL}: still catching up there. */
        CATCHING,
        /**
         * It lists the space in {@link #CATCHING_HINT} and names it in {@link #FALLBACK_HINT}: caught up, but only by
         * the fallback, so its covers count only in a fallback of the reader's own, as a catching member's do.
         */
        FALLBACK;

        /** Whether the member reports its standing at all. */
        public boolean reports() {
            return this != UNKNOWN;
        }

        /** Whether the member says it is still catching up the space. */
        public boolean catching() {
            return this == CATCHING;
        }

        /** Whether the member says it is caught up only by the fallback. */
        public boolean fallback() {
            return this == FALLBACK;
        }

        /**
         * Whether its covers count outside a fallback: a member with unknown standing (as before the hints) or one that
         * is properly caught up. A catching member and one caught up only by the fallback are not trusted.
         */
        public boolean trusted() {
            return this == UNKNOWN || this == CAUGHT_UP;
        }
    }

    private StandingHints() {
    }

    /**
     * Whether a {@link #CATCHING_HINT} value names a space.
     *
     * @param value the hint's value, null when the card has none
     * @param space the space name
     * @return true when the value is {@link #ALL} or one of its comma-separated names is exactly the space
     */
    public static boolean lists(String value, String space) {
        if (value == null || value.isEmpty()) {
            return false;
        }
        if (ALL.equals(value)) {
            return true;
        }
        int start = 0;
        while (start <= value.length()) {
            int comma = value.indexOf(',', start);
            int end = comma < 0 ? value.length() : comma;
            if (value.regionMatches(start, space, 0, space.length()) && end - start == space.length()) {
                return true;
            }
            if (comma < 0) {
                return false;
            }
            start = comma + 1;
        }
        return false;
    }

    /**
     * A member's standing for one space, from its card's two hints.
     *
     * @param standing the {@link #STANDING_HINT} value, null when absent
     * @param catching the {@link #CATCHING_HINT} value, null when absent
     * @param space    the space name
     * @return the standing
     */
    public static Standing standing(String standing, String catching, String space) {
        return standing(standing, catching, null, space);
    }

    /**
     * A member's standing for one space, from its card's three hints. {@link #FALLBACK_HINT} is read only for a space
     * {@link #CATCHING_HINT} lists: a name in it alone leaves the member caught up there.
     *
     * @param standing the {@link #STANDING_HINT} value, null when absent
     * @param catching the {@link #CATCHING_HINT} value, null when absent
     * @param fallback the {@link #FALLBACK_HINT} value, null when absent
     * @param space    the space name
     * @return the standing
     */
    public static Standing standing(String standing, String catching, String fallback, String space) {
        if (!"1".equals(standing)) {
            return Standing.UNKNOWN;
        }
        if (!lists(catching, space)) {
            return Standing.CAUGHT_UP;
        }
        return lists(fallback, space) ? Standing.FALLBACK : Standing.CATCHING;
    }

    /**
     * A member's standing for one space, from its card's hints.
     *
     * @param hints the card's resource hints, null when none were admitted
     * @param space the space name
     * @return the standing
     */
    public static Standing standing(Map<String, String> hints, String space) {
        if (hints == null) {
            return Standing.UNKNOWN;
        }
        return standing(hints.get(STANDING_HINT), hints.get(CATCHING_HINT), hints.get(FALLBACK_HINT), space);
    }

    /**
     * The {@link #CATCHING_HINT} value for a node's spaces in one group.
     *
     * @param open     the names of the spaces the node has open there
     * @param catching the names among them still catching up, and those caught up only by the fallback
     * @return the value, or null when no open space catches up (the hint is then absent)
     */
    public static String catchingValue(Collection<String> open, Collection<String> catching) {
        if (open.isEmpty()) {
            return ALL; // nothing open yet: whatever opens first starts catching up
        }
        if (catching.isEmpty()) {
            return null;
        }
        TreeSet<String> sorted = new TreeSet<>(catching);
        if (sorted.size() >= open.size() && sorted.containsAll(open)) {
            return ALL;
        }
        StringBuilder sb = new StringBuilder();
        for (String name : sorted) {
            if (name.isEmpty() || name.indexOf(',') >= 0 || ALL.equals(name)) {
                return ALL; // a name a list cannot carry: overstate, never understate
            }
            if (!sb.isEmpty()) {
                sb.append(',');
            }
            sb.append(name);
        }
        String value = sb.toString();
        return value.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES ? ALL : value;
    }

    /**
     * The {@link #FALLBACK_HINT} value for a node's spaces in one group: those caught up only by the fallback, which
     * {@link #catchingValue} also lists.
     *
     * @param open     the names of the spaces the node has open there
     * @param fallback the names among them caught up only by the fallback
     * @return the value, or null when none is (the hint is then absent)
     */
    public static String fallbackValue(Collection<String> open, Collection<String> fallback) {
        if (fallback.isEmpty()) {
            return null;
        }
        TreeSet<String> sorted = new TreeSet<>(fallback);
        if (!open.isEmpty() && sorted.containsAll(new HashSet<>(open))) {
            return ALL;
        }
        StringBuilder sb = new StringBuilder();
        for (String name : sorted) {
            if (name.isEmpty() || name.indexOf(',') >= 0 || ALL.equals(name)) {
                return ALL; // a name a list cannot carry: overstate, as space.catching does
            }
            if (!sb.isEmpty()) {
                sb.append(',');
            }
            sb.append(name);
        }
        String value = sb.toString();
        return value.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES ? ALL : value;
    }
}
