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


package ai.badmonkey.agentspaces.constraints;

import java.util.List;
import java.util.Map;

/**
 * One unit of a published version (ISSUE-Constraints FR-2, FR-4): a template over the types {@code a} and
 * {@code b} (wire or simple names) narrowed by guards (field filter clauses), with {@code n} for cardinality,
 * {@code within} (an ISO duration) for response, the {@code key} ({@code field:<name>} or {@code tag:<name>})
 * that groups entries, and the enforcement list ({@code gate}, {@code monitor}, {@code jury}, {@code approval},
 * {@code planner}), and for a unit whose enforcement includes {@code approval}, its approver in {@code desk}: a desk
 * ({@code #name} or a desk card's id) whose bound approval admits its B (srad/springai-callback-updates.md D3), or a
 * role, {@code role:<name>}, whose holders approve, edit or perform the B themselves (§10.16, SCU-R-07, D12); empty when
 * none, and readers that predate it ignore it. A reader that predates roles looks for a desk named {@code role:...},
 * finds none and refuses, so a role approver fails closed there.
 * Reserved entry type {@code ...constraints.Constraint#v1}; tagged {@code charter}, {@code charterVersion}, and
 * {@code unit}.
 */
public record Constraint(int v, String book, long version, String unit, String template, String a,
                         List<String> aGuard, String b, List<String> bGuard, int n, String within, String key,
                         List<String> enforcement, Map<String, Object> jury, String desk) {

    public static final int VERSION = 1;
    public static final String PRECEDENCE = "precedence";
    public static final String NOT_COEXISTENCE = "notCoexistence";
    public static final String RESPONSE = "response";
    public static final String CARDINALITY = "cardinality";
    public static final List<String> TEMPLATES = List.of(PRECEDENCE, NOT_COEXISTENCE, RESPONSE, CARDINALITY);
    public static final String GATE = "gate";
    public static final String MONITOR = "monitor";
    public static final String JURY = "jury";
    /** A refusal of the unit's B is one a person's approval lifts (srad/springai-callback-updates.md SCU-R-03, R-04). */
    public static final String APPROVAL = "approval";
    /** How a unit names a role as its approver, in {@code desk} (srad/springai-callback-updates.md SCU-R-07). */
    public static final String ROLE_PREFIX = "role:";

    /** Whether an approver names a role ({@code role:<name>}) rather than a desk. */
    public static boolean namesRole(String approver) {
        return approver != null && approver.startsWith(ROLE_PREFIX) && !approver.substring(ROLE_PREFIX.length()).isBlank();
    }

    /** The role an approver names, or empty when it names a desk. */
    public static String roleOf(String approver) {
        return namesRole(approver) ? approver.substring(ROLE_PREFIX.length()).strip() : "";
    }

    public Constraint {
        aGuard = aGuard == null ? List.of() : List.copyOf(aGuard);
        bGuard = bGuard == null ? List.of() : List.copyOf(bGuard);
        enforcement = enforcement == null ? List.of(GATE, MONITOR) : List.copyOf(enforcement);
        jury = jury == null ? Map.of() : Map.copyOf(jury);
        b = b == null ? "" : b;
        within = within == null ? "" : within;
        key = key == null ? "" : key;
        desk = desk == null ? "" : desk.strip();
    }

    /** A unit with no desk: the shape before srad/springai-callback-updates.md D3. */
    public Constraint(int v, String book, long version, String unit, String template, String a, List<String> aGuard, String b,
                      List<String> bGuard, int n, String within, String key, List<String> enforcement, Map<String, Object> jury) {
        this(v, book, version, unit, template, a, aGuard, b, bGuard, n, within, key, enforcement, jury, "");
    }

    /**
     * Whether a person's bound approval decides this unit's B (srad/springai-callback-updates.md SCU-R-04, R-05): the
     * enforcement includes {@code approval} and the unit names its {@code desk} ({@code #name} or a desk card's id). Such a
     * B is admitted only with an approval the desk gave for that very entry, whatever A entries the key holds.
     */
    public boolean bound() {
        return approvable() && !desk.isBlank();
    }

    public Map<String, String> tags(String hash) {
        return Map.of(RuleTags.CHARTER, book, RuleTags.CHARTER_VERSION, hash, RuleTags.UNIT, RuleTags.unit(unit, hash));
    }

    public boolean gated() {
        return enforcement.contains(GATE) || enforcement.contains(JURY);
    }

    public boolean juried() {
        return enforcement.contains(JURY);
    }

    /** Whether a person's approval lifts a refusal of this unit's B. */
    public boolean approvable() {
        return enforcement.contains(APPROVAL);
    }
}
