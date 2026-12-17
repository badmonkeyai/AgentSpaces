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

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The encoding and reading of the catch-up standing hints (SPEC §7.3, srad/replica-caught-up.md §3.5). */
class StandingHintsTest {

    @Test
    void theCatchingValueListsTheCatchingSpacesSortedOrSaysAll() {
        assertThat(StandingHints.catchingValue(List.of(), List.of())).as("nothing open yet").isEqualTo("*");
        assertThat(StandingHints.catchingValue(List.of("a", "b"), List.of())).as("none catching").isNull();
        assertThat(StandingHints.catchingValue(List.of("a", "b"), List.of("b", "a"))).as("all catching").isEqualTo("*");
        assertThat(StandingHints.catchingValue(List.of("tasks", "notes", "b"), List.of("tasks", "notes")))
                .isEqualTo("notes,tasks");
        assertThat(StandingHints.catchingValue(List.of("a,b", "c"), List.of("a,b"))).as("a comma in a name").isEqualTo("*");
        assertThat(StandingHints.catchingValue(List.of("*", "c"), List.of("*"))).isEqualTo("*");
        List<String> open = new ArrayList<>();
        List<String> catching = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            open.add("space-" + i);
            if (i < 99) {
                catching.add("space-" + i);
            }
        }
        assertThat(StandingHints.catchingValue(open, catching)).as("past 512 bytes").isEqualTo("*");
    }

    @Test
    void aListNamesOnlyWholeNames() {
        assertThat(StandingHints.lists("notes,tasks", "tasks")).isTrue();
        assertThat(StandingHints.lists("notes,tasks", "notes")).isTrue();
        assertThat(StandingHints.lists("notes,task,tasks2", "tasks")).isFalse();
        assertThat(StandingHints.lists("*", "anything")).isTrue();
        assertThat(StandingHints.lists(null, "tasks")).isFalse();
        assertThat(StandingHints.lists("", "tasks")).isFalse();
    }

    @Test
    void standingNeedsTheStandingHint() {
        assertThat(StandingHints.standing(null, "tasks", "tasks")).isEqualTo(StandingHints.Standing.UNKNOWN);
        assertThat(StandingHints.standing("1", null, "tasks")).isEqualTo(StandingHints.Standing.CAUGHT_UP);
        assertThat(StandingHints.standing("1", "tasks", "tasks")).isEqualTo(StandingHints.Standing.CATCHING);
        assertThat(StandingHints.standing(Map.of(StandingHints.STANDING_HINT, "1", StandingHints.CATCHING_HINT, "*"),
                "x")).isEqualTo(StandingHints.Standing.CATCHING);
        assertThat(StandingHints.standing((Map<String, String>) null, "x")).isEqualTo(StandingHints.Standing.UNKNOWN);
    }

    @Test
    void theFallbackValueNamesTheSpacesCaughtUpOnlyByTheFallback() {
        assertThat(StandingHints.fallbackValue(List.of("a", "b"), List.of())).as("none").isNull();
        assertThat(StandingHints.fallbackValue(List.of("a", "b", "c"), List.of("c", "a"))).isEqualTo("a,c");
        assertThat(StandingHints.fallbackValue(List.of("a", "b"), List.of("b", "a"))).as("every open space").isEqualTo("*");
        assertThat(StandingHints.fallbackValue(List.of("a,b", "c"), List.of("a,b"))).as("a comma in a name").isEqualTo("*");
        List<String> open = new ArrayList<>();
        List<String> fallback = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            open.add("space-" + i);
            if (i < 99) {
                fallback.add("space-" + i);
            }
        }
        assertThat(StandingHints.fallbackValue(open, fallback)).as("past 512 bytes").isEqualTo("*");
    }

    @Test
    void theFallbackHintIsReadOnlyForAListedSpace() {
        assertThat(StandingHints.standing("1", "notes,tasks", "tasks", "tasks")).isEqualTo(StandingHints.Standing.FALLBACK);
        assertThat(StandingHints.standing("1", "*", "*", "tasks")).isEqualTo(StandingHints.Standing.FALLBACK);
        assertThat(StandingHints.standing("1", "tasks", "notes", "tasks")).as("listed, not by the fallback")
                .isEqualTo(StandingHints.Standing.CATCHING);
        assertThat(StandingHints.standing("1", null, "tasks", "tasks")).as("the companion alone")
                .isEqualTo(StandingHints.Standing.CAUGHT_UP);
        assertThat(StandingHints.standing(null, "tasks", "tasks", "tasks")).isEqualTo(StandingHints.Standing.UNKNOWN);
        assertThat(StandingHints.standing(Map.of(StandingHints.STANDING_HINT, "1", StandingHints.CATCHING_HINT, "tasks",
                StandingHints.FALLBACK_HINT, "tasks"), "tasks")).isEqualTo(StandingHints.Standing.FALLBACK);
        assertThat(StandingHints.Standing.FALLBACK.trusted()).isFalse();
        assertThat(StandingHints.Standing.CATCHING.trusted()).isFalse();
        assertThat(StandingHints.Standing.CAUGHT_UP.trusted()).isTrue();
        assertThat(StandingHints.Standing.UNKNOWN.trusted()).as("an older node counts as before").isTrue();
    }
}
