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

package ai.badmonkey.agentspaces.api.warrants;

import ai.badmonkey.agentspaces.common.codec.CborCodec;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * SPEC §7.5a and annex I.10 (v0.1.39 draft; srad/authorization.md AZ-M-08): every warrants vector of
 * {@code golden.json} reads as its case says. Each permission text parses to its canonical text and CBOR; each
 * malformed text is refused at its position; each book and grant decodes to exactly its bytes and verifies, or is
 * undecodable, refused by its signer's standing, or expired at the judging instant, as {@code warrants_cases} says; the
 * roles hint carries {@code warrants_role_grant_cbor}. With {@code -Dgolden.required=true} a missing file or entry fails.
 */
class WarrantsVectorsTest {

    private static final CborCodec CODEC = CborCodec.defaultCodec();
    private static final List<Path> CANDIDATES = List.of(
            Path.of("..", "tools", "golden", "golden.json"),
            Path.of("..", "..", "agentspaces-spec", "golden.json"));

    private static JsonNode golden() throws IOException {
        Optional<Path> file = CANDIDATES.stream().filter(Files::isRegularFile).findFirst();
        if (Boolean.getBoolean("golden.required")) {
            assertThat(file).as("golden.json is required").isPresent();
        }
        assumeTrue(file.isPresent(), "golden.json not present");
        JsonNode node = new ObjectMapper().readTree(file.get().toFile());
        if (Boolean.getBoolean("golden.required")) {
            assertThat(node.get("warrants_cases")).as("golden.json lacks the warrants vectors").isNotNull();
        }
        assumeTrue(node.has("warrants_cases"), "golden.json lacks the warrants vectors");
        return node;
    }

    private static byte[] bytes(JsonNode golden, String key) {
        assertThat(golden.get(key)).as(key).isNotNull();
        return HexFormat.of().parseHex(golden.get(key).asText());
    }

    @Test
    void everyPermissionTextParsesToItsCanonicalTextAndCbor() throws IOException {
        JsonNode cases = golden().get("warrants_permission_cases");
        assertThat(cases).hasSize(12);
        for (JsonNode c : cases) {
            Permission p = Permission.parse(c.get("text").asText());
            assertThat(p.text()).as(c.get("text").asText()).isEqualTo(c.get("canonical").asText());
            byte[] cbor = HexFormat.of().parseHex(c.get("cbor").asText());
            assertThat(CODEC.toBytes(p)).as(c.get("text").asText()).isEqualTo(cbor);
            assertThat(CODEC.fromWire(cbor, Permission.class)).isEqualTo(p);
            assertThat(Permission.parse(p.text())).isEqualTo(p);
        }
    }

    @Test
    void everyMalformedTextIsRefusedAtItsPosition() throws IOException {
        for (JsonNode c : golden().get("warrants_permission_malformed")) {
            String text = c.get("text").asText();
            try {
                Permission.parse(text);
                throw new AssertionError("'" + text + "' parsed");
            } catch (PermissionSyntaxException e) {
                assertThat(e.position()).as(text).isEqualTo(c.get("position").asInt());
                assertThat(e.expected()).as(text).isEqualTo(c.get("expected").asText());
            }
        }
    }

    @Test
    void everyRecordVectorReadsAsItsCaseSays() throws IOException {
        JsonNode golden = golden();
        JsonNode book = null;
        List<String> verdicts = new ArrayList<>();
        for (JsonNode c : golden.get("warrants_cases")) {
            if ("kind".equals(c.get("record").asText()) || "replace".equals(c.get("record").asText()) || "act".equals(c.get("record").asText())) {
                continue; // D36 kind cases, D46 replace cases and D65 act cases have their own tests
            }
            String name = c.get("vector").asText();
            byte[] wire = bytes(golden, name);
            WarrantRules.Standing standing = WarrantRules.Standing.valueOf(c.get("signer").asText().toUpperCase(java.util.Locale.ROOT));
            String got;
            try {
                if ("book".equals(c.get("record").asText())) {
                    RoleBook b = RoleBook.read(wire);
                    assertThat(b.encode()).as(name).isEqualTo(wire);
                    assertThat(b.verifies()).as(name + " verifies").isTrue();
                    RoleBook founders = RoleBook.read(bytes(golden, "warrants_role_book_cbor"));
                    got = WarrantRules.refusal(b, standing, founders.officers()).isPresent() ? "refused" : "valid";
                } else {
                    RoleGrant g = RoleGrant.read(wire);
                    assertThat(g.encode()).as(name).isEqualTo(wire);
                    assertThat(g.verifies()).as(name + " verifies").isTrue();
                    got = WarrantRules.refusal(g, standing).isPresent() ? "refused"
                            : g.liveAt(Instant.parse(c.get("now").asText())) ? "valid" : "expired";
                }
            } catch (RuntimeException e) {
                got = "undecodable";
            }
            assertThat(got).as(name + ": " + c.get("why").asText()).isEqualTo(c.get("verdict").asText());
            verdicts.add(got);
        }
        assertThat(verdicts).contains("valid", "refused", "undecodable", "expired");
        RoleBook founders = RoleBook.read(bytes(golden, "warrants_role_book_cbor"));
        assertThat(founders.officers()).hasSize(1);
        assertThat(founders.postureOf("ledger")).isEqualTo(Posture.CLOSED);
        assertThat(founders.attestedOf("chat")).containsExactly("subject");
        assertThat(RoleBook.read(bytes(golden, "warrants_role_book_officers_at_cap_cbor")).officers()).hasSize(RoleBook.MAX_OFFICERS);
        assertThat(founders.delegationKeys()).as("a book without delegation keys carries no field").isNull();
        { // D25, 2026-12-09
            RoleBook trusting = RoleBook.read(bytes(golden, "warrants_role_book_delegation_keys_cbor"));
            assertThat(trusting.delegationKeys()).hasSize(1);
            assertThat(trusting.trustsDelegationKey(trusting.delegationKeys().getFirst())).isTrue();
        }
        RoleGrant revoke = RoleGrant.read(bytes(golden, "warrants_role_grant_revoke_cbor"));
        RoleGrant worker = RoleGrant.read(bytes(golden, "warrants_role_grant_cbor"));
        assertThat(revoke.revokes()).isTrue();
        assertThat(revoke.subject()).isEqualTo(worker.subject());
        assertThat(java.util.stream.Stream.of(revoke, worker).max(RoleGrant.NEWEST)).contains(revoke);
    }

    /**
     * D36 (2026-12-10): each kind case of {@code warrants_cases} says whether a permission's kind covers a schema name
     * (equal, or a tail after a {@code .}, {@code $} or {@code /} boundary; no kind covers every kind but the reserved
     * ones) and the kind a refusal names the schema name by ({@code names}, absent when no kind can express it).
     */
    @Test
    void everyKindCaseCoversAndNamesAsItSays() throws IOException {
        int kinds = 0;
        List<String> verdicts = new ArrayList<>();
        for (JsonNode c : golden().get("warrants_cases")) {
            if (!"kind".equals(c.get("record").asText())) {
                continue;
            }
            kinds++;
            Permission p = Permission.parse(c.get("permission").asText());
            String name = c.get("schemaName").asText();
            boolean covered = p.kind() == null
                    ? !name.equals(WarrantRules.BOOK_TYPE) && !name.equals(WarrantRules.GRANT_TYPE)
                    : Permission.kindCovers(p.kind(), name);
            String got = covered ? "covered" : "not-covered";
            assertThat(got).as(p.text() + " on " + name + ": " + c.get("why").asText()).isEqualTo(c.get("verdict").asText());
            verdicts.add(got);
            String names = c.has("names") ? c.get("names").asText() : null;
            assertThat(Permission.namingKind(name)).as("the kind a refusal names " + name + " by").isEqualTo(names);
        }
        assertThat(kinds).isEqualTo(12);
        assertThat(verdicts).contains("covered", "not-covered");
    }

    /**
     * D46 (2026-12-10, outrank to replace): each replace case says whether a newer grant for a subject replaces the
     * counted one, by the standing of each grant's signer and the roles each names.
     */
    @Test
    void everyReplaceCaseReplacesOrIsOutrankedAsItSays() throws IOException {
        int replaces = 0;
        List<String> verdicts = new ArrayList<>();
        for (JsonNode c : golden().get("warrants_cases")) {
            if (!"replace".equals(c.get("record").asText())) {
                continue;
            }
            replaces++;
            List<String> olderRoles = new ArrayList<>();
            c.get("olderRoles").forEach(r -> olderRoles.add(r.asText()));
            List<String> newerRoles = new ArrayList<>();
            c.get("newerRoles").forEach(r -> newerRoles.add(r.asText()));
            String got = WarrantRules.replaceRefusal(
                    WarrantRules.Standing.valueOf(c.get("olderSigner").asText().toUpperCase(java.util.Locale.ROOT)), olderRoles,
                    WarrantRules.Standing.valueOf(c.get("newerSigner").asText().toUpperCase(java.util.Locale.ROOT)), newerRoles)
                    .isEmpty() ? "replaces" : "outranked";
            assertThat(got).as(c.get("why").asText()).isEqualTo(c.get("verdict").asText());
            verdicts.add(got);
        }
        assertThat(replaces).isEqualTo(10);
        assertThat(verdicts).contains("replaces", "outranked");
    }

    @Test
    void theRolesHintCarriesTheWorkerGrant() throws IOException {
        JsonNode golden = golden();
        List<RoleGrant> grants = WarrantRules.readHint(golden.get("warrants_roles_hint").asText());
        assertThat(grants).containsExactly(RoleGrant.read(bytes(golden, "warrants_role_grant_cbor")));
        assertThat(WarrantRules.hint(grants)).isEqualTo(golden.get("warrants_roles_hint").asText());
    }

    /**
     * srad/authorization.md D65: whether a counted grant counts for an act, judged at the act's own time
     * ({@link WarrantRules#countsFor}): an ended grant that names roles for an act stamped while it was live, a revocation
     * for no act, a live grant for any act.
     */
    @org.junit.jupiter.api.Test
    void eachActCaseCountsTheGrantByTheActsOwnTime() throws Exception {
        JsonNode golden = golden();
        List<String> verdicts = new ArrayList<>();
        for (JsonNode c : golden.get("warrants_cases")) {
            if (!"act".equals(c.get("record").asText())) {
                continue;
            }
            RoleGrant g = RoleGrant.read(bytes(golden, c.get("vector").asText()));
            Instant act = c.hasNonNull("act") ? Instant.parse(c.get("act").asText()) : null;
            String got = WarrantRules.countsFor(g, Instant.parse(c.get("now").asText()), act) ? "counts" : "not-counted";
            assertThat(got).as(c.get("vector").asText() + ": " + c.get("why").asText()).isEqualTo(c.get("verdict").asText());
            verdicts.add(got);
        }
        assertThat(verdicts).contains("counts", "not-counted");
    }

    /**
     * SPEC §7.5a, Person subjects (2026-12-20): the spec's own golden.json carries {@code warrants_role_grant_person_cbor}, a
     * founder's grant of the custom role {@code analyst} to {@code person:<sha-256 of https://idp.example.org|ana>}. Read
     * from the spec's source file, not the vendored copy: the owner reviews the new vector before it is synced.
     */
    @Test
    void thePersonGrantVectorDecodesVerifiesAndReEncodesByteForByte() throws IOException {
        Path source = Path.of("..", "..", "agentspaces-spec", "golden.json");
        assumeTrue(Files.isRegularFile(source), "the spec's golden.json is not beside the core");
        JsonNode golden = new ObjectMapper().readTree(source.toFile());
        assumeTrue(golden.has("warrants_role_grant_person_cbor"), "the spec's golden.json has no person vector yet");
        byte[] wire = bytes(golden, "warrants_role_grant_person_cbor");
        RoleGrant g = RoleGrant.read(wire);
        assertThat(g.verifies()).isTrue();
        assertThat(g.encode()).isEqualTo(wire);
        assertThat(g.subject()).isEqualTo(WarrantRules.personSubject("https://idp.example.org", "ana"));
        assertThat(WarrantRules.isPersonSubject(g.subject())).isTrue();
        assertThat(g.roles()).containsExactly("analyst");
        RoleGrant founders = RoleGrant.read(bytes(golden, "warrants_role_grant_cbor"));
        assertThat(g.issuer()).as("the founder signed it").isEqualTo(founders.issuer());
        assertThat(WarrantRules.refusal(g, WarrantRules.Standing.FOUNDER)).isEmpty();
        assertThat(g.liveAt(Instant.parse("2026-01-02T00:00:00Z"))).isTrue();
    }
}
