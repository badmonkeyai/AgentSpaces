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
package ai.badmonkey.agentspaces.api.observation;

import java.util.Map;
import java.util.regex.Pattern;

/**
 * The rules for W3C trace context carried in an entry's signed tags (srad/otel.md §3.2, SPEC §7.1 v0.1.39 note).
 * Only {@code traceparent} and {@code tracestate} are written or read; anything malformed or oversized reads as
 * absent and is never written; a tag the application set is never overwritten. Nothing here throws on a
 * peer's input.
 */
public final class TraceTags {

    /** The W3C {@code traceparent} tag. */
    public static final String TRACEPARENT = "traceparent";
    /** The W3C {@code tracestate} tag. */
    public static final String TRACESTATE = "tracestate";
    /** The longest {@code tracestate} a peer writes or reads. */
    public static final int TRACESTATE_MAX = 256;

    private static final Pattern TRACEPARENT_FORMAT = Pattern.compile("[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}");

    private TraceTags() {
    }

    /**
     * Writes one propagated value into a carrier when the rules allow it.
     *
     * @param carrier the tags being prepared for signing; ignored when null
     * @param key     the propagator's key
     * @param value   its value
     */
    public static void put(Map<String, String> carrier, String key, String value) {
        if (carrier == null || key == null || carrier.containsKey(key) || !valid(key, value)) {
            return;
        }
        carrier.put(key, value);
    }

    /**
     * Reads one propagated value from an entry's tags.
     *
     * @param carrier the taken entry's tags; may be null
     * @param key     the propagator's key
     * @return the value when it is a trace tag that passes the rules, else {@code null}
     */
    public static String get(Map<String, String> carrier, String key) {
        if (carrier == null || key == null) {
            return null;
        }
        String value = carrier.get(key);
        return valid(key, value) ? value : null;
    }

    /**
     * Whether a key and value pass the rules.
     *
     * @param key   the key
     * @param value the value
     * @return true for a well-formed {@code traceparent} or a {@code tracestate} within its limit
     */
    public static boolean valid(String key, String value) {
        if (value == null) {
            return false;
        }
        return switch (key) {
            case TRACEPARENT -> value.length() == 55 && TRACEPARENT_FORMAT.matcher(value).matches();
            case TRACESTATE -> !value.isEmpty() && value.length() <= TRACESTATE_MAX;
            default -> false;
        };
    }
}
