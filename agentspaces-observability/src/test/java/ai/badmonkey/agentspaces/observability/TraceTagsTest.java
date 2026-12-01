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

import ai.badmonkey.agentspaces.api.observation.SpaceWriteContext;
import ai.badmonkey.agentspaces.api.observation.TraceTags;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** OT-W-02, OT-P-03, OT-Q-SEC-02: only well-formed trace tags are written or read. */
class TraceTagsTest {

    private static final String PARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    @Test
    void onlyWellFormedTraceTagsAreWritten() {
        Map<String, String> carrier = new LinkedHashMap<>();
        TraceTags.put(carrier, "baggage", "user=alice");
        TraceTags.put(carrier, "traceparent", "garbage");
        TraceTags.put(carrier, "tracestate", "x".repeat(TraceTags.TRACESTATE_MAX + 1));
        assertThat(carrier).isEmpty();

        TraceTags.put(carrier, "traceparent", PARENT);
        TraceTags.put(carrier, "tracestate", "vendor=1");
        assertThat(carrier).containsExactly(Map.entry("traceparent", PARENT), Map.entry("tracestate", "vendor=1"));
    }

    @Test
    void anApplicationTagIsNeverOverwritten() {
        Map<String, String> carrier = new LinkedHashMap<>(Map.of("traceparent", PARENT));
        TraceTags.put(carrier, "traceparent", "00-11111111111111111111111111111111-2222222222222222-01");
        assertThat(carrier).containsEntry("traceparent", PARENT);
    }

    @Test
    void malformedOrOversizedValuesReadAsAbsent() {
        Map<String, String> tags = Map.of("traceparent", "garbage", "tracestate", "y".repeat(10_240),
                "baggage", "user=alice");
        assertThat(TraceTags.get(tags, "traceparent")).isNull();
        assertThat(TraceTags.get(tags, "tracestate")).isNull();
        assertThat(TraceTags.get(tags, "baggage")).isNull();
        assertThat(TraceTags.get(Map.of("traceparent", PARENT), "traceparent")).isEqualTo(PARENT);
        assertThat(TraceTags.get(null, "traceparent")).isNull();
    }

    @Test
    void aWriteContextCopiesTheCallersTagsAndCarriesNothingWhenToldNot() {
        Map<String, String> callers = Map.of("correlationId", "CLM-1");
        SpaceWriteContext context = new SpaceWriteContext("work", "g", "T", "e1", callers);
        context.carry(false);
        context.getSetter().set(context.getCarrier(), "traceparent", PARENT);
        assertThat(context.getCarrier()).containsOnlyKeys("correlationId");
        context.carry(true);
        context.getSetter().set(context.getCarrier(), "traceparent", PARENT);
        assertThat(context.getCarrier()).containsKeys("correlationId", "traceparent");
        assertThat(callers).containsOnlyKeys("correlationId");
    }
}
