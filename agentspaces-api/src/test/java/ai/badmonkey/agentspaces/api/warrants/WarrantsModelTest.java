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
import ai.badmonkey.agentspaces.common.crypto.Ed25519;
import ai.badmonkey.agentspaces.common.crypto.Digests;
import ai.badmonkey.agentspaces.common.hlc.HlcTimestamp;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * SPEC §7.5a (v0.1.39 draft; srad/authorization.md phase 0, AZ-M-01 to M-03, M-05, M-06, M-11, M-12, J-01, J-06,
 * F-01): the permission grammar and its canonical forms, the role book and role grant with their bounds, signatures
 * and round trips, the signer rules, and the roles hint.
 */
class WarrantsModelTest {

    private static final CborCodec CODEC = CborCodec.defaultCodec();
    private static final GroupId GROUP = GroupId.of("zGroupForWarrantsTests1234567890");
    private static final KeyPair FOUNDER = key("founder");
    private static final KeyPair STEWARD = key("steward");
    private static final KeyPair OTHER = key("other");
    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    static KeyPair key(String name) {
        return Ed25519.fromSeed(Digests.sha256(("warrants-test-" + name).getBytes(StandardCharsets.UTF_8)));
    }

    static byte[] raw(KeyPair pair) {
        return Ed25519.rawPublicKey(pair.getPublic());
    }

    static PeerId peer(KeyPair pair) {
        return PeerId.fromPublicKey(raw(pair));
    }

    static HlcTimestamp stamp(KeyPair pair) {
        return new HlcTimestamp(T0.toEpochMilli(), 0, peer(pair).value());
    }

    static RoleBook book(KeyPair signer, List<String> officers, Map<String, RoleBook.CustomRole> roles,
                         Map<String, RoleBook.SpaceRule> spaces) {
        return new RoleBook(1, GROUP, 1, stamp(signer), "guarded", officers, roles, spaces, peer(signer), raw(signer), null)
                .sign(signer.getPrivate());
    }

    static RoleGrant grant(KeyPair signer, String subject, List<String> roles) {
        return new RoleGrant(1, GROUP, subject, roles, 1, 1, stamp(signer), T0, T0.plus(WarrantRules.DEFAULT_GRANT_LIFETIME),
                peer(signer), raw(signer), null).sign(signer.getPrivate());
    }

    static Map<String, RoleBook.CustomRole> worker() {
        return Map.of("worker", new RoleBook.CustomRole("Takes jobs and posts results",
                List.of(Permission.parse("take jobs any"), Permission.parse("write results own"))));
    }

    // ---- the grammar

    @Test
    void theGrammarReadsEveryFormAndWritesTheCanonicalText() {
        assertThat(Permission.parse("read ledger").text()).isEqualTo("read ledger any");
        assertThat(Permission.parse("take jobs").whose()).isEqualTo("any");
        assertThat(Permission.parse("write results").text()).isEqualTo("write results own");
        assertThat(Permission.parse("take  jobs/Order#v1\town").text()).isEqualTo("take jobs/Order#v1 own");
        Permission stamped = Permission.parse("write chat/ChatMessage own stamp subject,issuer");
        assertThat(stamped.stamp()).containsExactly("issuer", "subject");
        assertThat(stamped.text()).isEqualTo("write chat/ChatMessage own stamp issuer,subject");
        assertThat(Permission.parse("write * stamp confirm").space()).isEqualTo("*");
        Permission op = Permission.parse("op CONNECTOR_SERVE orders");
        assertThat(op.isOperation()).isTrue();
        assertThat(op.text()).isEqualTo("op CONNECTOR_SERVE orders");
        assertThat(Permission.parse("op SPACE_READ").scope()).isNull();
        for (String text : List.of("read ledger any", "write results own", "take jobs/Order#v1 own",
                "write chat/ChatMessage own stamp issuer,subject", "op DIRECTIVE_ISSUER", "op MODEL_SERVE example-model")) {
            assertThat(Permission.parse(Permission.parse(text).text()).text()).isEqualTo(text);
        }
    }

    @Test
    void theGrammarRefusesOtherTextWithThePositionAndTheExpectedToken() {
        record Bad(String text, int position, String expectedStart) {
        }
        for (Bad bad : List.of(
                new Bad("", 0, "read, write, take or op"),
                new Bad("delete jobs", 0, "read, write, take or op"),
                new Bad("read", 4, "a space name"),
                new Bad("write jobs any", 11, "own"),
                new Bad("read jobs stamp subject", 10, "the end"),
                new Bad("write chat stamp", 16, "one or more tag keys"),
                new Bad("write chat stamp a,,b", 19, "a distinct tag key"),
                new Bad("write chat stamp a,a", 19, "a distinct tag key"),
                new Bad("read jobs/", 10, "a kind"),
                new Bad("read jo,bs", 5, "a space name"),
                new Bad("op FLY", 3, "an operation name"),
                new Bad("op VOTE ballots extra", 16, "the end"),
                new Bad("take jobs any own", 14, "the end"),
                new Bad("write jobs own own", 15, "stamp"))) {
            assertThatThrownBy(() -> Permission.parse(bad.text())).as(bad.text())
                    .isInstanceOfSatisfying(PermissionSyntaxException.class, e -> {
                        assertThat(e.position()).as(bad.text()).isEqualTo(bad.position());
                        assertThat(e.expected()).as(bad.text()).contains(bad.expectedStart());
                    });
        }
    }

    @Test
    void thePermissionRoundTripsThroughItsCanonicalCborAndRefusesTheReservedCond() {
        for (String text : List.of("read ledger", "write chat/ChatMessage stamp subject,issuer", "op KEY_HOLDER")) {
            Permission p = Permission.parse(text);
            byte[] bytes = CODEC.toBytes(p);
            assertThat(CODEC.fromWire(bytes, Permission.class)).isEqualTo(p);
            assertThat(CODEC.toBytes(CODEC.fromWire(bytes, Permission.class))).isEqualTo(bytes);
        }
        assertThatThrownBy(() -> new Permission(1, "read", "x", null, "any", null, null, null, Map.of("key", "t")))
                .hasMessageContaining("cond is reserved");
        assertThatThrownBy(() -> new Permission(2, "read", "x", null, "any", null, null, null, null)).hasMessageContaining("v is 1");
        // a stamp list out of canonical order on the wire is no canonical encoding, and is refused (F3)
        assertThatThrownBy(() -> CODEC.fromWire(CODEC.toBytes(new RawPermission(1, "write", "chat", "own", List.of("subject", "issuer"))),
                Permission.class)).isInstanceOf(RuntimeException.class);
    }

    /**
     * D36 (2026-12-10): a kind may hold {@code /}, so it names a namespaced schema name; the first {@code /} still
     * separates the space. A kind covers a schema name it equals or whose tail after a {@code .}, {@code $} or {@code /}
     * boundary it names, and a refusal names a schema name by its last tail, else its full name, else no kind.
     */
    @Test
    void aKindMayHoldASlashAndCoversANamespacedSchemaNameByItsTail() {
        String iri = "https://example.org/app#Finding";
        Permission full = Permission.parse("write findings/" + iri);
        assertThat(full.space()).isEqualTo("findings");
        assertThat(full.kind()).isEqualTo(iri);
        assertThat(full.text()).isEqualTo("write findings/" + iri + " own");
        Permission tail = Permission.parse("take */a2ui/v1/ChatMessage");
        assertThat(tail.space()).isEqualTo("*");
        assertThat(tail.kind()).isEqualTo("a2ui/v1/ChatMessage");
        for (Permission p : List.of(full, tail)) {
            byte[] bytes = CODEC.toBytes(p);
            assertThat(CODEC.fromWire(bytes, Permission.class)).isEqualTo(p);
            assertThat(Permission.parse(p.text())).isEqualTo(p);
        }
        assertThat(Permission.of("read", "x", "a/b", "any", null).kind()).isEqualTo("a/b");
        assertThatThrownBy(() -> Permission.of("read", "x", "a b/c", "any", null)).hasMessageContaining("permission.kind");
        assertThatThrownBy(() -> Permission.of("read", "x", "a,b/c", "any", null)).hasMessageContaining("permission.kind");
        assertThatThrownBy(() -> Permission.of("read", "x", "/".repeat(Permission.MAX_KIND + 1), "any", null))
                .hasMessageContaining("permission.kind");
        assertThatThrownBy(() -> Permission.parse("read jobs/a,b")).isInstanceOf(PermissionSyntaxException.class);

        String chat = "https://example.org/agentspaces/a2ui/v1/ChatMessage";
        assertThat(Permission.kindCovers("Order#v1", "ai.x.Order#v1")).isTrue();
        assertThat(Permission.kindCovers("Inner", "ai.x.Outer$Inner")).isTrue();
        assertThat(Permission.kindCovers("ChatMessage", chat)).isTrue();
        assertThat(Permission.kindCovers(chat, chat)).isTrue();
        assertThat(Permission.kindCovers("v1/ChatMessage", chat)).isTrue();
        assertThat(Permission.kindCovers("app#Finding", iri)).isTrue();
        assertThat(Permission.kindCovers("ChatMessage#v1", chat)).as("no tail of the name is ChatMessage#v1").isFalse();
        assertThat(Permission.kindCovers("Finding", iri)).as("# is no boundary").isFalse();
        assertThat(Permission.kindCovers("Message", chat)).as("a tail starts at a boundary").isFalse();
        assertThat(Permission.kindCovers("ChatMessage", null)).isFalse();

        assertThat(Permission.namingKind("ai.x.Order#v1")).isEqualTo("Order#v1");
        assertThat(Permission.namingKind(chat)).isEqualTo("ChatMessage");
        assertThat(Permission.namingKind(iri)).isEqualTo("app#Finding");
        assertThat(Permission.namingKind("https://example.org/app/")).as("an empty tail names the full name")
                .isEqualTo("https://example.org/app/");
        assertThat(Permission.namingKind("a.b,c")).as("nothing can name it").isNull();
        assertThat(Permission.namingKind(null)).isNull();
        for (String name : List.of("ai.x.Order#v1", chat, iri, "https://example.org/app/")) {
            assertThat(Permission.kindCovers(Permission.namingKind(name), name)).as(name).isTrue();
        }
    }

    @com.fasterxml.jackson.annotation.JsonPropertyOrder({"v", "verb", "space", "whose", "stamp"})
    record RawPermission(int v, String verb, String space, String whose, List<String> stamp) {
    }

    // ---- postures and roles

    @Test
    void thePosturesGiveAMemberWithNoGrantTheRightsOfTheirTable() {
        assertThat(Posture.OPEN.memberMay("take", "any")).isTrue();
        assertThat(Posture.GUARDED.memberMay("take", "any")).isFalse();
        assertThat(Posture.GUARDED.memberMay("take", "own")).isTrue();
        assertThat(Posture.GUARDED.memberMay("write", "own")).isTrue();
        assertThat(Posture.GUARDED.memberMay("read", "any")).isTrue();
        assertThat(Posture.CLOSED.memberMay("read", "any")).isFalse();
        assertThat(Posture.parse("closed")).isEqualTo(Posture.CLOSED);
        assertThatThrownBy(() -> Posture.parse("ajar")).hasMessageContaining("open, guarded or closed");
        assertThat(Role.BUILT_IN).containsExactly("officer", "steward", "member", "observer");
        assertThat(Role.builtIn("steward")).contains(Role.STEWARD);
        assertThat(Role.validName("Worker")).isFalse();
    }

    // ---- the role book

    @Test
    void aBookRoundTripsSignsAndVerifies() {
        RoleBook book = book(FOUNDER, List.of(WarrantRules.peerSubject(peer(OTHER))), worker(),
                Map.of("jobs", new RoleBook.SpaceRule("guarded", null),
                        "chat", new RoleBook.SpaceRule("guarded", List.of("subject", "issuer"))));
        byte[] bytes = book.encode();
        RoleBook read = RoleBook.read(bytes);
        assertThat(read).isEqualTo(book);
        assertThat(read.encode()).isEqualTo(bytes);
        assertThat(read.verifies()).isTrue();
        assertThat(read.attestedOf("chat")).containsExactly("issuer", "subject");
        assertThat(read.postureOf("ledger")).isEqualTo(Posture.GUARDED);
        assertThat(read.lists(WarrantRules.peerSubject(peer(OTHER)))).isTrue();
        assertThat(new String(bytes, StandardCharsets.ISO_8859_1)).contains("default");
        RoleBook tampered = book.withSig(book.sig()).withSig(STEWARD_SIG(book));
        assertThat(tampered.verifies()).isFalse();
    }

    private static byte[] STEWARD_SIG(RoleBook book) {
        return Ed25519.sign(STEWARD.getPrivate(), book.signingBytes());
    }

    @Test
    void aBookRefusesEveryBoundAndRuleOfTheModel() {
        String a = WarrantRules.peerSubject(peer(OTHER));
        List<String> five = List.of(a, WarrantRules.peerSubject(peer(STEWARD)), WarrantRules.peerSubject(peer(FOUNDER)),
                WarrantRules.peerSubject(peer(key("x"))), WarrantRules.peerSubject(peer(key("y"))));
        assertThatThrownBy(() -> book(FOUNDER, five, Map.of(), Map.of())).hasMessageContaining("at most 4");
        assertThat(book(FOUNDER, five.subList(0, 4), Map.of(), Map.of()).officers()).hasSize(4);
        assertThatThrownBy(() -> book(FOUNDER, List.of("delegation:" + "ab".repeat(32)), Map.of(), Map.of()))
                .hasMessageContaining("peer: or agent:");
        assertThatThrownBy(() -> book(FOUNDER, List.of(a, a), Map.of(), Map.of())).hasMessageContaining("twice");
        assertThatThrownBy(() -> book(FOUNDER, List.of(), Map.of("steward", new RoleBook.CustomRole("", List.of())), Map.of()))
                .hasMessageContaining("built-in");
        assertThatThrownBy(() -> new RoleBook.CustomRole("", List.of(Permission.parse("write warrants own"))))
                .hasMessageContaining("no right on warrants");
        assertThatThrownBy(() -> new RoleBook.CustomRole("x".repeat(201), List.of())).hasMessageContaining("200");
        assertThatThrownBy(() -> book(FOUNDER, List.of(), Map.of(), Map.of("warrants", new RoleBook.SpaceRule("open", null))))
                .hasMessageContaining("rules of warrants");
        assertThatThrownBy(() -> new RoleBook.SpaceRule("guarded", List.of())).hasMessageContaining("absent rather than empty");
        assertThatThrownBy(() -> new RoleBook(1, GROUP, 1, stamp(FOUNDER), "guarded", List.of(), Map.of(), Map.of(),
                peer(FOUNDER), raw(STEWARD), null)).hasMessageContaining("hashes to");
        assertThatThrownBy(() -> new RoleBook(1, GROUP, 0, stamp(FOUNDER), "guarded", List.of(), Map.of(), Map.of(),
                peer(FOUNDER), raw(FOUNDER), null)).hasMessageContaining("at least 1");
        Map<String, RoleBook.CustomRole> many = new LinkedHashMap<>();
        for (int i = 0; i < 33; i++) {
            many.put("r" + i, new RoleBook.CustomRole("", List.of()));
        }
        assertThatThrownBy(() -> book(FOUNDER, List.of(), many, Map.of())).hasMessageContaining("at most 32");
    }

    @Test
    void aBookOverItsByteBoundIsNeitherWrittenNorRead() {
        Map<String, RoleBook.CustomRole> roles = new LinkedHashMap<>();
        for (int r = 0; r < 32; r++) {
            List<Permission> grants = new java.util.ArrayList<>();
            for (int i = 0; i < 64; i++) {
                grants.add(Permission.parse("take space-" + i + "/Kind" + r + "#v1 any"));
            }
            roles.put("role-" + r, new RoleBook.CustomRole("", grants));
        }
        RoleBook big = book(FOUNDER, List.of(), roles, Map.of());
        assertThatThrownBy(big::encode).hasMessageContaining("at most 32768");
        assertThatThrownBy(() -> RoleBook.read(CODEC.toBytes(big))).hasMessageContaining("at most 32768");
    }

    // ---- the role grant

    @Test
    void aGrantRoundTripsSignsVerifiesAndLivesUntilNotAfter() {
        RoleGrant g = grant(FOUNDER, WarrantRules.agentSubject(new AgentId(peer(OTHER), "worker-1")), List.of("worker", "reporter"));
        byte[] bytes = g.encode();
        RoleGrant read = RoleGrant.read(bytes);
        assertThat(read).isEqualTo(g);
        assertThat(read.encode()).isEqualTo(bytes);
        assertThat(read.verifies()).isTrue();
        assertThat(read.roles()).containsExactly("worker", "reporter"); // canonical order: shorter first
        assertThat(read.liveAt(T0.minus(WarrantRules.MAX_DRIFT))).isTrue();
        assertThat(read.liveAt(T0.minus(WarrantRules.MAX_DRIFT).minusMillis(1))).isFalse();
        assertThat(read.liveAt(g.notAfter().minusMillis(1))).isTrue();
        assertThat(read.liveAt(g.notAfter())).isFalse();
        assertThat(grant(FOUNDER, WarrantRules.peerSubject(peer(OTHER)), List.of()).revokes()).isTrue();
    }

    @Test
    void aGrantRefusesEveryBoundAndRuleOfTheModel() {
        String delegation = WarrantRules.delegationSubject(Digests.sha256("d".getBytes(StandardCharsets.UTF_8)));
        assertThatThrownBy(() -> grant(FOUNDER, delegation, List.of("officer"))).hasMessageContaining("never a delegation");
        assertThat(grant(FOUNDER, delegation, List.of("steward")).roles()).containsExactly("steward");
        assertThatThrownBy(() -> grant(FOUNDER, "person:ana", List.of("worker"))).hasMessageContaining("grant.subject");
        assertThatThrownBy(() -> grant(FOUNDER, "delegation:ABC", List.of("worker"))).hasMessageContaining("grant.subject");
        assertThatThrownBy(() -> grant(FOUNDER, delegation, List.of("a", "b", "c", "d", "e", "f", "g", "h", "i")))
                .hasMessageContaining("at most 8");
        assertThatThrownBy(() -> grant(FOUNDER, delegation, List.of("a", "a"))).hasMessageContaining("twice");
        assertThatThrownBy(() -> new RoleGrant(1, GROUP, delegation, List.of(), 1, 1, stamp(FOUNDER), T0, T0.plus(java.time.Duration.ofDays(31)),
                peer(FOUNDER), raw(FOUNDER), null)).hasMessageContaining("30 days");
        assertThatThrownBy(() -> new RoleGrant(1, GROUP, delegation, List.of(), 1, 1, stamp(FOUNDER), T0, T0,
                peer(FOUNDER), raw(FOUNDER), null)).hasMessageContaining("after");
    }

    /**
     * srad/person-subject.md decisions 1 to 3 (SPEC §7.5a draft, 2026-12-20): {@code person:<sha-256 hex of
     * issuer|sub>}, a subject that names custom roles only, revokes like any other, is never an officer, never names a
     * signer, and never rides the roles hint.
     */
    @Test
    void aPersonSubjectIsTheDigestOfIssuerAndSubAndNamesCustomRolesOnly() throws Exception {
        String issuer = "https://login.example.org";
        String sub = "248289761001";
        String person = WarrantRules.personSubject(issuer, sub);
        String expected = "person:" + java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
                .digest((issuer + "|" + sub).getBytes(StandardCharsets.UTF_8)));
        assertThat(person).isEqualTo(expected);
        assertThat(WarrantRules.isPersonSubject(person)).isTrue();
        assertThat(WarrantRules.isSubject(person)).isTrue();
        assertThat(WarrantRules.personSubject(issuer, sub + "x")).isNotEqualTo(person);
        assertThatThrownBy(() -> WarrantRules.personSubject("", sub)).hasMessageContaining("issuer");
        assertThatThrownBy(() -> WarrantRules.personSubject(issuer, "")).hasMessageContaining("sub");
        for (String malformed : List.of("person:ana", "person:" + expected.substring(8, 70), person.toUpperCase(java.util.Locale.ROOT),
                "person:" + person.substring(7).toUpperCase(java.util.Locale.ROOT), person + "0", "person:")) {
            assertThat(WarrantRules.isPersonSubject(malformed)).as(malformed).isFalse();
            assertThatThrownBy(() -> grant(FOUNDER, malformed, List.of("analyst"))).as(malformed).hasMessageContaining("grant.subject");
        }

        RoleGrant analyst = grant(FOUNDER, person, List.of("analyst"));
        RoleGrant read = RoleGrant.read(analyst.encode());
        assertThat(read).isEqualTo(analyst);
        assertThat(read.verifies()).isTrue();
        assertThat(grant(FOUNDER, person, List.of()).revokes()).as("a person grant revokes like any other").isTrue();
        for (String builtIn : Role.BUILT_IN) {
            assertThatThrownBy(() -> grant(FOUNDER, person, List.of("analyst", builtIn))).as(builtIn)
                    .hasMessageContaining("custom roles only");
        }
        assertThat(WarrantRules.namesSigner(person, peer(FOUNDER))).isFalse();
        assertThatThrownBy(() -> book(FOUNDER, List.of(person), Map.of(), Map.of())).as("never an officer")
                .hasMessageContaining("officers");
        assertThatThrownBy(() -> WarrantRules.hint(List.of(analyst))).hasMessageContaining("person:");
        String smuggled = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(CODEC.toBytes(List.of(analyst)));
        assertThatThrownBy(() -> WarrantRules.readHint(smuggled)).hasMessageContaining("person:");
    }

    // ---- the signer rules

    @Test
    void theSignerRulesFollowStanding() {
        String third = WarrantRules.peerSubject(peer(OTHER));
        String self = WarrantRules.peerSubject(peer(STEWARD));
        assertThat(WarrantRules.refusal(grant(STEWARD, third, List.of("steward")), WarrantRules.Standing.STEWARD)).isEmpty();
        assertThat(WarrantRules.refusal(grant(STEWARD, third, List.of("officer")), WarrantRules.Standing.STEWARD)).get()
                .asString().startsWith("officer:");
        assertThat(WarrantRules.refusal(grant(STEWARD, self, List.of("steward")), WarrantRules.Standing.STEWARD)).get()
                .asString().startsWith("self:");
        assertThat(WarrantRules.refusal(grant(STEWARD, WarrantRules.agentSubject(new AgentId(peer(STEWARD), "a")), List.of("worker")),
                WarrantRules.Standing.STEWARD)).get().asString().startsWith("self:");
        assertThat(WarrantRules.refusal(grant(OTHER, third, List.of("officer")), WarrantRules.Standing.OFFICER)).isEmpty();
        assertThat(WarrantRules.refusal(grant(OTHER, third, List.of("officer")), WarrantRules.Standing.NONE)).get()
                .asString().startsWith("standing:");

        Map<String, RoleBook.SpaceRule> spaces = Map.of("ledger", new RoleBook.SpaceRule("closed", null));
        RoleBook plain = book(STEWARD, List.of(), worker(), spaces);
        assertThat(WarrantRules.refusal(plain, WarrantRules.Standing.STEWARD, null)).isEmpty();
        for (String sensitive : List.of("write chat own stamp confirm", "op DIRECTIVE_ISSUER", "write ledger/Entry#v1 own", "write * own")) {
            RoleBook b = book(STEWARD, List.of(), Map.of("r", new RoleBook.CustomRole("", List.of(Permission.parse(sensitive)))), spaces);
            assertThat(WarrantRules.refusal(b, WarrantRules.Standing.STEWARD, null)).as(sensitive).get().asString().startsWith("sensitive:");
            assertThat(WarrantRules.refusal(b, WarrantRules.Standing.OFFICER, null)).as(sensitive).isEmpty();
        }
        assertThat(WarrantRules.sensitive(Permission.parse("read ledger"), plain)).isFalse();
        assertThat(WarrantRules.sensitive(Permission.parse("take ledger any"), plain)).isFalse();
        RoleBook dropsOfficer = book(STEWARD, List.of(), worker(), spaces);
        assertThat(WarrantRules.refusal(dropsOfficer, WarrantRules.Standing.STEWARD, List.of(third))).get().asString().startsWith("officers:");
        assertThat(WarrantRules.refusal(book(STEWARD, List.of(third), worker(), spaces), WarrantRules.Standing.STEWARD, List.of(third))).isEmpty();
    }

    @Test
    void theNewestBookAndGrantWinByVersionThenStampThenIssuer() {
        RoleBook v1 = book(FOUNDER, List.of(), Map.of(), Map.of());
        RoleBook v2 = new RoleBook(1, GROUP, 2, stamp(FOUNDER), "closed", List.of(), Map.of(), Map.of(), peer(FOUNDER), raw(FOUNDER), null)
                .sign(FOUNDER.getPrivate());
        assertThat(java.util.stream.Stream.of(v2, v1).max(RoleBook.NEWEST)).contains(v2);
        RoleGrant a = grant(FOUNDER, WarrantRules.peerSubject(peer(OTHER)), List.of("worker"));
        RoleGrant b = new RoleGrant(1, GROUP, a.subject(), List.of(), 1, 1, new HlcTimestamp(T0.toEpochMilli() + 1, 0, peer(FOUNDER).value()),
                T0, a.notAfter(), peer(FOUNDER), raw(FOUNDER), null).sign(FOUNDER.getPrivate());
        assertThat(java.util.stream.Stream.of(b, a).max(RoleGrant.NEWEST)).contains(b);
    }

    // ---- the hint

    @Test
    void theRolesHintCarriesOneToFourSignedGrantsInTwoKibibytes() {
        RoleGrant g = grant(FOUNDER, WarrantRules.peerSubject(peer(OTHER)), List.of("worker"));
        String hint = WarrantRules.hint(List.of(g, g, g, g));
        assertThat(hint).doesNotContain("=", "+", "/");
        assertThat(WarrantRules.readHint(hint)).containsExactly(g, g, g, g);
        assertThatThrownBy(() -> WarrantRules.hint(List.of(g, g, g, g, g))).hasMessageContaining("1 to 4");
        assertThatThrownBy(() -> WarrantRules.hint(List.of())).hasMessageContaining("1 to 4");
        assertThatThrownBy(() -> WarrantRules.hint(List.of(g.withSig(null)))).hasMessageContaining("signed");
        assertThat(WarrantRules.ROLES_HINT).isEqualTo("aspace:roles");
        assertThat(WarrantRules.AUTHZ_HINT + "=" + WarrantRules.AUTHZ_HINT_VALUE).isEqualTo("wire.authz=1");
        assertThat(WarrantRules.BOOK_TYPE).isEqualTo("ai.badmonkey.agentspaces.api.warrants.RoleBook#v1");
    }

    /** D25: a book trusts delegation signer keys; absent keeps the encoding of a book without them; only founders and officers change them. */
    @Test
    void aBookNamesTheDelegationKeysItTrustsAndAStewardKeepsThem() {
        String k2 = java.util.HexFormat.of().formatHex(raw(OTHER));
        String k3 = java.util.HexFormat.of().formatHex(raw(STEWARD));
        RoleBook plain = book(FOUNDER, List.of(), worker(), Map.of());
        RoleBook trusting = new RoleBook(1, GROUP, 2, stamp(FOUNDER), "guarded", List.of(), worker(), Map.of(),
                List.of(k3, k2), peer(FOUNDER), raw(FOUNDER), null).sign(FOUNDER.getPrivate());
        assertThat(trusting.verifies()).isTrue();
        assertThat(trusting.delegationKeys()).as("canonical order").isSorted();
        assertThat(RoleBook.read(trusting.encode())).isEqualTo(trusting);
        assertThat(trusting.trustsDelegationKey(k2)).isTrue();
        assertThat(plain.trustsDelegationKey(k2)).isFalse();
        assertThat(plain.delegationKeys()).isNull();
        assertThat(new String(java.util.HexFormat.of().formatHex(plain.encode()))).as("absent: no new key on the wire")
                .doesNotContain(java.util.HexFormat.of().formatHex("delegationKeys".getBytes(StandardCharsets.UTF_8)));
        assertThat(new String(java.util.HexFormat.of().formatHex(trusting.encode())))
                .contains(java.util.HexFormat.of().formatHex("delegationKeys".getBytes(StandardCharsets.UTF_8)));
        // bounds: present means 1 to 8 distinct 64-hex keys
        assertThatThrownBy(() -> new RoleBook(1, GROUP, 1, stamp(FOUNDER), "guarded", List.of(), Map.of(), Map.of(), List.of(),
                peer(FOUNDER), raw(FOUNDER), null)).hasMessageContaining("delegationKeys lists 1 to 8");
        assertThatThrownBy(() -> new RoleBook(1, GROUP, 1, stamp(FOUNDER), "guarded", List.of(), Map.of(), Map.of(),
                List.of(k2.toUpperCase(java.util.Locale.ROOT)), peer(FOUNDER), raw(FOUNDER), null)).hasMessageContaining("lower-case hex");
        assertThatThrownBy(() -> new RoleBook(1, GROUP, 1, stamp(FOUNDER), "guarded", List.of(), Map.of(), Map.of(),
                List.of(k2, k2), peer(FOUNDER), raw(FOUNDER), null)).hasMessageContaining("names a key twice");
        // the signer rule: a steward keeps the keys of the book it supersedes; an officer may change them
        RoleBook stewardKeeps = new RoleBook(1, GROUP, 3, stamp(STEWARD), "guarded", List.of(), worker(), Map.of(),
                List.of(k2, k3), peer(STEWARD), raw(STEWARD), null).sign(STEWARD.getPrivate());
        RoleBook stewardDrops = book(STEWARD, List.of(), worker(), Map.of());
        RoleBook stewardAdds = new RoleBook(1, GROUP, 3, stamp(STEWARD), "guarded", List.of(), worker(), Map.of(),
                List.of(k2), peer(STEWARD), raw(STEWARD), null).sign(STEWARD.getPrivate());
        assertThat(WarrantRules.refusalAfter(stewardKeeps, WarrantRules.Standing.STEWARD, trusting)).isEmpty();
        assertThat(WarrantRules.refusalAfter(stewardDrops, WarrantRules.Standing.STEWARD, trusting)).get().asString()
                .startsWith("delegation keys:");
        assertThat(WarrantRules.refusalAfter(stewardAdds, WarrantRules.Standing.STEWARD, plain)).get().asString()
                .startsWith("delegation keys:");
        assertThat(WarrantRules.refusalAfter(stewardDrops, WarrantRules.Standing.OFFICER, trusting)).isEmpty();
        assertThat(WarrantRules.refusalAfter(plain, WarrantRules.Standing.STEWARD, null)).isEmpty();
    }
}
