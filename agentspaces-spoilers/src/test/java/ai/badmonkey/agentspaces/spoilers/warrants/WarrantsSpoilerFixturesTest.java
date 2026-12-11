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

package ai.badmonkey.agentspaces.spoilers.warrants;

import ai.badmonkey.agentspaces.api.warrants.Permission;
import ai.badmonkey.agentspaces.api.warrants.Role;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.spoilers.warrants.WarrantsSpoilers.Cast;
import ai.badmonkey.agentspaces.spoilers.warrants.WarrantsSpoilers.Outcome;
import ai.badmonkey.agentspaces.spoilers.warrants.WarrantsSpoilers.Scenario;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * srad/authorization.md phase 0: the warrants spoilers are well formed before phase 1 runs them against a judge. Each
 * hostile record decodes and verifies under its own key (so a phase 1 refusal is a refusal by rule, never a decode
 * failure), the signer rules of the model already name the refusal each PREVENTED scenario promises, and each script
 * builds. Nothing here runs a fleet or an enforcing replica.
 */
class WarrantsSpoilerFixturesTest {

    private final Cast cast = new Cast();

    @Test
    void everyScenarioIsBuiltAndEveryHostileRecordDecodesAndVerifies() {
        List<Scenario> all = WarrantsSpoilers.all(cast);
        assertThat(all).extracting(Scenario::id).containsExactly("WS-1", "WS-2", "WS-3", "WS-4", "WS-5", "WS-6",
                "WS-7", "WS-8", "WS-9", "WS-10", "WS-11", "WS-12", "WS-13");
        for (Scenario s : all) {
            for (RoleBook b : concat(s.books(), s.honest().books())) {
                assertThat(RoleBook.read(b.encode())).as(s.id()).isEqualTo(b);
                assertThat(b.verifies()).as(s.id()).isTrue();
            }
            for (RoleGrant g : concat(s.grants(), s.honest().grants())) {
                assertThat(RoleGrant.read(g.encode())).as(s.id()).isEqualTo(g);
                assertThat(g.verifies()).as(s.id()).isTrue();
            }
            assertThat(s.outcome() == Outcome.REPAIRED).as(s.id() + " has a bound exactly when it repairs").isEqualTo(s.bound() != null);
        }
    }

    @Test
    void theModelAlreadyNamesTheRefusalOfEachForgery() {
        Map<String, Scenario> byId = WarrantsSpoilers.all(cast).stream().collect(Collectors.toMap(Scenario::id, s -> s));
        // WS-1: the line carries a tag chat attests, which the member's rights never stamp
        RoleBook book = cast.firstBook();
        assertThat(book.attestedOf("chat")).contains("subject");
        assertThat(byId.get("WS-1").writes().get(0).tags()).containsKey("subject");
        assertThat(book.roles().values().stream().flatMap(r -> r.grants().stream()).map(Permission::stamp)).containsOnlyNulls();
        // WS-2: no standing, so neither record counts
        Scenario ws2 = byId.get("WS-2");
        assertThat(WarrantRules.refusal(ws2.grants().get(0), WarrantRules.Standing.NONE)).isPresent();
        assertThat(WarrantRules.refusal(ws2.books().get(0), WarrantRules.Standing.NONE, book.officers())).isPresent();
        assertThat(ws2.books().get(0).version()).isEqualTo(1L << 40);
        // WS-3: a steward names officer
        assertThat(WarrantRules.refusal(byId.get("WS-3").grants().get(0), WarrantRules.Standing.STEWARD)).get()
                .asString().startsWith("officer:");
        // WS-4: the founder's revocation is newer than the officer grant, and the thief's records are all the officer key's
        Scenario ws4 = byId.get("WS-4");
        RoleGrant officerGrant = ws4.honest().grants().get(0);
        RoleGrant revoke = ws4.honest().grants().get(2);
        assertThat(revoke.subject()).isEqualTo(officerGrant.subject());
        assertThat(revoke.revokes()).isTrue();
        assertThat(java.util.stream.Stream.of(officerGrant, revoke).max(RoleGrant.NEWEST)).contains(revoke);
        assertThat(concat(ws4.grants(), List.of())).allMatch(g -> g.issuer().equals(Cast.peer(cast.officer)));
        assertThat(ws4.books()).allMatch(b -> b.issuer().equals(Cast.peer(cast.officer)) && b.version() == 1L << 40);
        assertThat(ws4.honest().books().get(1).officers()).isEmpty();
        assertThat(ws4.script().rules()).hasSize(1);
        // WS-5: the worker grant lapses before the partition heals
        Scenario ws5 = byId.get("WS-5");
        RoleGrant worker = ws5.grants().get(0);
        assertThat(worker.liveAt(WarrantsSpoilers.T0.plus(java.time.Duration.ofDays(6)))).isTrue();
        assertThat(worker.liveAt(WarrantsSpoilers.T0.plus(java.time.Duration.ofDays(7)))).isFalse();
        assertThat(ws5.script().rules()).extracting(r -> r.name()).containsExactly("partition-into-r", "partition-from-r");
        // WS-6: ten thousand grants, every one from the spoiler, a share of them naming officer
        Scenario ws6 = byId.get("WS-6");
        assertThat(ws6.grants()).hasSize(10_000).allMatch(g -> g.issuer().equals(Cast.peer(cast.spoiler)));
        assertThat(ws6.grants().stream().filter(g -> g.names(Role.OFFICER)).count()).isGreaterThan(500);
    }

    @Test
    void theReadSecrecyScenariosStartFromABookWhereOnlyTheReporterReadsTheLedger() {
        RoleBook book = cast.secrecyBook();
        assertThat(book.postureOf("ledger").wire()).isEqualTo("closed");
        assertThat(book.roles().get("reporter").grants()).extracting(Permission::text).containsExactly("read ledger any");
        for (Scenario s : WarrantsSpoilers.readSecrecy(cast)) {
            assertThat(s.outcome()).as(s.id()).isEqualTo(Outcome.PREVENTED);
            assertThat(s.honest().grants()).as(s.id()).singleElement()
                    .satisfies(g -> assertThat(g.subject()).isEqualTo(Cast.subject(cast.reader)));
        }
    }

    private static <T> List<T> concat(List<T> a, List<T> b) {
        return java.util.stream.Stream.concat(a.stream(), b.stream()).toList();
    }
}
