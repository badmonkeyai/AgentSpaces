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

package ai.badmonkey.agentspaces.space.warrants;

import ai.badmonkey.agentspaces.api.warrants.Permission;
import ai.badmonkey.agentspaces.api.warrants.RoleBook;
import ai.badmonkey.agentspaces.api.warrants.RoleGrant;
import ai.badmonkey.agentspaces.api.warrants.WarrantRules;
import ai.badmonkey.agentspaces.common.crypto.Digests;
import ai.badmonkey.agentspaces.common.crypto.Ed25519;
import ai.badmonkey.agentspaces.common.hlc.HlcTimestamp;
import ai.badmonkey.agentspaces.common.id.AgentId;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.identity.PeerIdentity;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** A fixed cast for the warrants tests: identities from seeds, one group, and signed books and grants. */
final class WarrantsFixtures {

    static final Instant T0 = Instant.parse("2026-01-05T00:00:00Z");
    static final long NOW = T0.plusSeconds(60).toEpochMilli();
    static final Duration WEEK = WarrantRules.DEFAULT_GRANT_LIFETIME;

    final GroupId group;
    final PeerIdentity founder = id("founder");
    final PeerIdentity officer = id("officer");
    final PeerIdentity steward = id("steward");
    final PeerIdentity member = id("member");
    final PeerIdentity worker = id("worker");
    final PeerIdentity spoiler = id("spoiler");
    final PeerIdentity thief = id("thief");

    WarrantsFixtures() {
        this(GroupId.of("zWarrantsFixtureGroup11111111111111111111"));
    }

    WarrantsFixtures(GroupId group) {
        this.group = group;
    }

    static PeerIdentity id(String name) {
        return PeerIdentity.of(Ed25519.fromSeed(Digests.sha256(("aspace-warrants-test-" + name)
                .getBytes(StandardCharsets.UTF_8))));
    }

    static String subject(PeerIdentity id) {
        return WarrantRules.peerSubject(id.peerId());
    }

    static AgentId agent(PeerIdentity id) {
        return id.agent("app");
    }

    WarrantsIndex index() {
        return new WarrantsIndex(group, founder.peerId());
    }

    RoleBook book(PeerIdentity signer, long version, Instant at, String defaultPosture, List<String> officers,
                  Map<String, RoleBook.CustomRole> roles, Map<String, RoleBook.SpaceRule> spaces) {
        RoleBook unsigned = new RoleBook(1, group, version, new HlcTimestamp(at.toEpochMilli(), 0, signer.peerId().value()),
                defaultPosture, officers, roles, spaces, signer.peerId(), signer.rawPublicKey(), null);
        return unsigned.withSig(signer.sign(unsigned.signingBytes()));
    }

    /** A book that also trusts delegation signer keys (D25). */
    RoleBook book(PeerIdentity signer, long version, Instant at, String defaultPosture, List<String> officers,
                  Map<String, RoleBook.CustomRole> roles, Map<String, RoleBook.SpaceRule> spaces, List<String> delegationKeys) {
        RoleBook unsigned = new RoleBook(1, group, version, new HlcTimestamp(at.toEpochMilli(), 0, signer.peerId().value()),
                defaultPosture, officers, roles, spaces, delegationKeys, signer.peerId(), signer.rawPublicKey(), null);
        return unsigned.withSig(signer.sign(unsigned.signingBytes()));
    }

    RoleGrant grant(PeerIdentity signer, String subject, List<String> roles, long version, Instant at, Duration life) {
        RoleGrant unsigned = new RoleGrant(1, group, subject, roles, 1, version,
                new HlcTimestamp(at.toEpochMilli(), 0, signer.peerId().value()), at, at.plus(life), signer.peerId(),
                signer.rawPublicKey(), null);
        return unsigned.withSig(signer.sign(unsigned.signingBytes()));
    }

    /** The custom roles of the standard book: worker takes jobs and writes results; door stamps person lines. */
    static Map<String, RoleBook.CustomRole> roles() {
        Map<String, RoleBook.CustomRole> roles = new LinkedHashMap<>();
        roles.put("worker", new RoleBook.CustomRole("Takes jobs and posts results",
                List.of(Permission.parse("take jobs any"), Permission.parse("write results own"))));
        roles.put("reporter", new RoleBook.CustomRole("Reads the private ledger", List.of(Permission.parse("read ledger"))));
        roles.put("door", new RoleBook.CustomRole("Writes lines for signed-in people",
                List.of(Permission.parse("write chat/ChatMessage#v1 own stamp subject"))));
        roles.put("orders", new RoleBook.CustomRole("Writes orders into the ledger",
                List.of(Permission.parse("write ledger/Order#v1 own"))));
        roles.put("serve", new RoleBook.CustomRole("Serves the ledger connector",
                List.of(Permission.parse("op CONNECTOR_SERVE ledger"))));
        return roles;
    }

    /** The spaces of the standard book: jobs guarded, ledger closed, chat attests subject, lobby open. */
    static Map<String, RoleBook.SpaceRule> spaces() {
        Map<String, RoleBook.SpaceRule> spaces = new LinkedHashMap<>();
        spaces.put("jobs", new RoleBook.SpaceRule("guarded", null));
        spaces.put("ledger", new RoleBook.SpaceRule("closed", null));
        spaces.put("chat", new RoleBook.SpaceRule("guarded", List.of("subject")));
        spaces.put("lobby", new RoleBook.SpaceRule("open", null));
        return spaces;
    }

    /** The founder's first book: the officer listed, the standard roles and spaces. */
    RoleBook firstBook() {
        return book(founder, 1, T0, "guarded", List.of(subject(officer)), roles(), spaces());
    }
}
