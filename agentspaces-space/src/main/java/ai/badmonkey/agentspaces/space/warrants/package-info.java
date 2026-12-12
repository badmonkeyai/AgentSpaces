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

/**
 * The warrants of a warranted group, enforcing (SPEC §7.5a, srad/authorization.md phase 1): the
 * {@link ai.badmonkey.agentspaces.space.warrants.WarrantsIndex} (the newest valid role book and grants, standing rooted
 * at the founder), the {@link ai.badmonkey.agentspaces.space.warrants.WarrantsAdmission} every replica of the group's
 * spaces asks per entry, the {@link ai.badmonkey.agentspaces.space.warrants.WarrantsAuthorizer} that answers the
 * {@code Authorizer} questions from the same index, and {@link ai.badmonkey.agentspaces.space.warrants.GroupWarrants},
 * which binds one group: its {@code warrants} space, the {@code aspace:roles} hints, the delegation proofs, the
 * {@code wire.authz=1} capability and the renewer. A group that does not opt in uses none of this.
 *
 * <p>Four behaviours the owner accepted as built (srad/authorization.md D31, §10.8 items 1, 2, 4 and 5). Every client
 * implements them the same way:
 * <ol>
 * <li><b>Only a forgery strikes.</b> A book or grant in {@code warrants} that does not verify, names another group, or
 * was written by a peer other than its signer can never count, so its writer is struck. A record that verifies but
 * whose signer has no standing yet, or that breaks a signer rule, is dropped and counted without a strike: the grant
 * that gives the signer standing may still be on its way, and striking then would punish an honest steward for
 * delivery order ({@link ai.badmonkey.agentspaces.space.warrants.WarrantsIndex#judgeRecord}).</li>
 * <li><b>A signer writes its own records.</b> A {@code warrants} entry counts only when the record's {@code issuer} is
 * the writing agent's peer; any other writer's copy is a forgery. Re-inserting another's signed record serves no
 * honest purpose, and one rule ("who wrote it is who signed it") is easy to audit. Grants that must travel by other
 * hands ride the {@code aspace:roles} hint instead.</li>
 * <li><b>Refusals are acknowledged until the warrants move.</b> An entry refused on evidence that may be late is
 * acknowledged in the digest, so partners stop re-offering it on every round, and forgotten when the index moves
 * ({@link ai.badmonkey.agentspaces.space.warrants.WarrantsAdmission#onEvidenceChange}); anti-entropy then offers it
 * again and it is judged on the new evidence. A newer book is not fetched by entry id (a grant names the book's
 * version, not its id): it arrives by anti-entropy like any entry. Re-offering every round cost 27 times the idle
 * traffic. A take or completion of an entry the replica does not hold is not judged yet: it is held pending (bounded
 * as the acknowledgements are), acknowledged the same way, and judged by the entry's real owner once the record
 * arrives (D50).</li>
 * <li><b>A delegation is proved through {@code aspace:join}.</b> A peer proves a {@code delegation:<hash>} subject
 * with the delegated credential it already presents to join (and any configured credential hints), never inside
 * {@code aspace:roles}, whose format the golden vectors pin as a plain array of grants. The judge applies the
 * delegation's expiry and the book's trusted signer keys at each decision (D25).</li>
 * </ol>
 *
 * <p><b>Read secrecy for {@code closed} spaces (D29, AZ-E-04; SPEC §7.5a <em>Read secrecy</em>).</b> The client
 * contract, which Python, Ruby, Rust and TypeScript port as written. Nothing here adds a frame, a field, a hint or a
 * vector; a legacy group, and every space that is not {@code closed}, is served exactly as before.
 * <ol>
 * <li><b>Who reads.</b> A peer reads a {@code closed} space when it is the founder, when its peer subject or any of
 * its agents' subjects is a listed officer with a live grant, or when its peer subject, a delegation it proved that
 * proves now, or any of its agents' subjects holds a live counted grant of a role with {@code read <space>} or
 * {@code read *} for every kind, or with {@code take} on the space of any kind, own or any (D29g: take implies
 * serving, since an agent cannot take what its replica cannot see). A {@code read} limited to one kind serves no
 * stream. A peer writes a closed space by the same rule with {@code write} of any kind. Each replica judges both peers by its own counted book; before a book
 * counts every space is closed and only the founder reads (D27). {@code warrants} is read by every member
 * ({@link ai.badmonkey.agentspaces.space.warrants.WarrantsIndex#peerReads}).</li>
 * <li><b>The serving of a pair</b>
 * ({@link ai.badmonkey.agentspaces.space.warrants.WarrantsAdmission#serving}): both read, {@code FULL}; this replica
 * reads and the member only writes, {@code COLLECT}; this replica only writes and the member reads, {@code DELIVER};
 * otherwise {@code NONE}. A replica that does not read serves {@code NONE} to every non-reader, so both sides of a pair
 * leave the stream out alike and no digest disagrees forever.</li>
 * <li><b>What is filtered.</b> Toward a member that is not {@code FULL} a holder leaves the stream out of: probe hashes
 * and the probe root (the root is taken over the streams served to that member); the hashes and text digests of the
 * rounds it opens; its answers to a {@code want}, a text digest, a fetch by ids, a trie audit request and a displaced
 * claim's {@code DIGEST} (the stream is named nowhere in the answer, and a fetch of nothing else draws no
 * {@code PULL_RESP}); rumors, {@code HAVE} items, probe piggyback items and {@code GRAFT} answers. A probe or its
 * acknowledgement that would cross a relay carries no hashes and no items. A frame of a gated stream is relayed only
 * through relays that read it (D29c); with none, it is not sent and is counted unroutable for the platform's finding.
 * A member that only relays a stream (holds no replica) passes its rumors only to readers.</li>
 * <li><b>The drop box (D29b).</b> {@code COLLECT}: the reader opens its rounds with the drop box's writer carrying, for
 * the stream, the SHA-256 of the empty digest, and answers the writer's {@code want} with acknowledgements in place of
 * its digest: an {@code e:<id>=<hash>} line for each entry the writer's peer wrote that the reader holds, nothing else.
 * The hash is that of the state the writer itself wrote (D29i): the merge of the entry's states that are not
 * completed, which only the record's issuer signs (§11a.4), never the reader's current state, so a take or a completion
 * at the reader changes nothing the writer sees.
 * It answers the writer nothing else. {@code DELIVER}: the writer's replica holds its own entries; its digest lists
 * only its own entries not yet acknowledged at their current state hash; it compares the reader's opening by that text
 * digest whatever the audit form and wants the stream when it differs; it answers acknowledgements with the state of
 * each own entry the reader did not name and no reader acknowledged, and of each own entry the reader named at another
 * hash, and from then on counts every named entry acknowledged at its current hash. It pushes its new entries to
 * readers as rumors and offers the stream in nothing it opens.</li>
 * <li><b>Payloads (D29d).</b> A block or content root that an entry of a gated space references is served (block,
 * pieces, manifest, tree root) only to a member the space answers; a payload no space references is served as
 * before.</li>
 * <li><b>Attach.</b> With a counted book, a replica of a {@code closed} space is not built for a peer that neither
 * reads nor writes it: the build fails naming AZ-E-04 and is counted {@code no-read}. Before the book the build
 * proceeds and is served nothing until the holders' books say this peer reads.</li>
 * <li><b>Local reads, per agent (D29h).</b> On a {@code closed} space an agent's {@code read}, {@code readAll} (and
 * {@code readAllIssued}, {@code readAllEntries}), its take candidates and its notifications follow the
 * {@code SPACE_READ} judgement for that agent's own subjects: an agent reads every entry with {@code read <space>} (or
 * {@code read *}) without a kind, or as an officer; with a {@code read} of one kind, or a {@code take} (D29g per agent),
 * it reads the entries those cover. An agent always reads the entries it issued itself, whatever its read rights
 * (D44), as its replica holds them: a drop-box writer sees what it wrote and still learns nothing of what became of it
 * (D29i). With no read right and no entry of its own held, its {@code read} and {@code readAll} fail at once, naming
 * what they need, and the refusal is counted (verb {@code read}) as a write's is. Its notifications and take
 * candidates leave out what it may not read. Before the book every space is {@code closed} (D27), so only the founder's agents
 * read. A peer reads (and is served) when any of its agents does; each agent on it still reads only what its own
 * subjects may. {@code guarded} and {@code open} spaces, {@code warrants}, and legacy groups read as before.</li>
 * <li><b>What a member without {@code read} sees.</b> Nothing of the space: no entry, id, hash, size, rumor or
 * announcement. A reader that loses {@code read} keeps what it held and receives nothing more from that instant (T15).
 * A grant that arrives starts the flow within one round (each replica runs a targeted round with each member newly
 * served). Each request a member sends for a stream not served to it is withheld and counted by kind
 * ({@code digest}, {@code want}, {@code pull}, {@code fetch}, {@code audit}, {@code displaced}, {@code graft},
 * {@code probe}, {@code relay}, {@code payload}).</li>
 * <li><b>Known limits until per-space keys (D29j, AZ-F-11).</b> Inner nodes of a persistent tree fetched by CID are
 * not tied to a space, so they are served as before; content-swarm data that crosses a relay is not filtered (only the
 * gossip frames are); and a blob's manifest in the content space reveals its size to every member. Per-space content
 * keys close these.</li>
 * </ol>
 */
package ai.badmonkey.agentspaces.space.warrants;
