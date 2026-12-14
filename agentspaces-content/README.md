# agentspaces-content

The content swarm, `aspace:cap/content-swarm`: publish an artifact of any size and fetch it from every
member that holds it at once, each piece checked against its hash. A signed *manifest* entry names
the artifact by its *root* (a CIDv1 over the table of piece hashes), leased *holding* entries say who
holds which pieces, and the pieces move over capability *pipes* (direct frames between two peers).
The same capability carries the tree exchange and set reconciliation of the persistent data trees.

**Architecture position.** Layer 4, Capability services. Content roots and `payloadRef` are in SPEC
§7.1, the capability and its message tags in SPEC §8, and the manifest, holding, and message formats
in SPEC annex G. No frame kind is added: everything travels as space entries and `PIPE_DATA`.

## Key files

| Package / file | What it is |
| --- | --- |
| `Content` | The capability, one per group runtime, built with `Content.builder(pipes, runtime, contentSpace, self)`. `publish(...)` writes the manifest, and the peer keeps leased holdings for what it holds; `fetch(root)` returns a `Fetch`; `share`, `pin`, `unpin`, and `list` manage what this peer holds. With a `treeStore` it also serves and fetches trees (`fetchTree`, `fetchNodes`, `holdTree`). Its advertisement carries `trees = "1"`, and `pdt` when its feature level is 2. |
| `ContentRoots`, `ContentSpaces` | The hashing rules (sha2-256 per piece; the root a CIDv1, base32, codec raw, over the table) and the content space read through the reserved `Manifest` and `Holding` records, found by tag. |
| `Fetch`, `FetchOptions`, `FetchSession` | The fetch handle and its options (timeout, preferred and avoided sources, expected size), and the package-private scheduler: rarest piece first with a random first piece, a window per source, an endgame that asks everyone for the last pieces, and a strike for a source whose piece fails its hash. A request times out only when its source has gone quiet; a root's only source is never dropped, and a source has at most about 4 s of its delivery rate in flight. |
| `PublishOptions` | Manifest lease, piece size (a power of two from 64 KiB to 4 MiB), name, media type, attributes, `inPlace`, `replicate`, `sealedHashing`. |
| `ContentPolicy` | Who may fetch and serve, the seed mode (`AUTO`, `COMPLETE_ONLY`, `NEVER`), daily upload and download budgets, sessions, window, and concurrent fetches. |
| `PieceStore`, `CompositeStore` | The store SPI and the view over several backends: reads in order, writes to the first writable one. |
| `FilePieceStore`, `HashPieceStore`, `MemoryPieceStore`, `EncryptedPieceStore` | Backends: one directory per root with a bitfield for resume; every piece once under its sha2-256 whatever root names it; heap; AES-256-CTR at rest under a local key around another store (not around `HashPieceStore`). |
| `ExternalStore`, `InPlaceStore` | Read-only backends that serve artifacts where they already lie, such as files on this host; `Content.publishExternal` registers one. |
| `Messages` | The pipe messages: tags 1 to 7 for pieces and manifests, 8 to 11 for the tree exchange, 12 for a possession challenge; `decode` refuses any message that is not its record's exact encoding. |
| `SpacePayloads` | The `BulkPayloads` seam: a space payload above a threshold becomes an artifact and the record carries its root. Attach with `ReplicatedSpace.builder(...).bulk(new SpacePayloads(content), threshold)`. |
| `CollectionAssetProvider`, `ContentSpillStore`, `ContentPanelData` | A collection as an `AssetCard` answered through the connector SDK; the store for the large parts of a big card (installed with `DiscoveryService.spillStore`); the data for a console's content panel. |
| `tree.TreeFetch`, `tree.TreeFetchSession`, `tree.TreeServer`, `tree.TreeStore` | The tree exchange: fetch a tree of hashed nodes, sending only what the reader lacks, over a `TreeStore` the `agentspaces-pdt` module adapts. Every node is verified against its CID. |
| `tree.Cids`, `tree.Dcz`, `tree.SourceRanking` | CIDv1 names for nodes (sha2-256; BLAKE3 for blob identities); the `dcz` intra-chunk delta (zstd with the base as dictionary, sizes checked before decompressing); the source order, windows, timeouts, and back-off both fetches share. |
| `tree.sync.Negentropy`, `tree.sync.Riblt`, `tree.sync.SketchSession`, `tree.sync.SketchServer`, `tree.sync.SketchSet` | Set reconciliation between two members' held roots: negentropy v1 and rateless IBLT, the asker's and holder's sides, and a set of CIDs as sketch items. |

## Key dependencies

`agentspaces-api`, `agentspaces-common`, `agentspaces-identity`, `agentspaces-space`,
`agentspaces-peering` (group runtime, block exchange for large piece tables),
`agentspaces-capabilities` (pipes), `agentspaces-agent` (the reserved `Manifest` and `Holding`
records live in its `agent.content` package), and `agentspaces-connect-core` (collections). Third
party: `zstd-jni` for the `dcz` deltas. Depended on by `agentspaces-spring-boot-autoconfigure`,
`agentspaces-console`, `agentspaces-pdt`, `agentspaces-store`, and `agentspaces-spoilers`, and by
examples 29, 33, and 34.

## Notes

- Spring Boot, `agentspaces.content.*`: `enabled` (default `false`), `space` (`content`),
  `escalate-above` (4 MiB; 0 disables escalation), `piece-size` (1 MiB), `seed-mode` (`auto`),
  `holding-lease` (5 minutes), `max-sessions` (16), `max-window` (32), `max-fetches` (4),
  `upload-bytes-per-day` and `download-bytes-per-day` (0, unbounded), `replicate-manifests` (`true`).
  The store: `store.backends` (`file`; also `hash`, `memory`, `in-place`), `store.path`
  (`~/.agentspaces/content`), `store.quota` (10 GiB), `store.cache-external` and
  `store.encrypt-at-rest` (both `false`).
- Permissive by default: `ContentPolicy.DEFAULT` lets any member fetch and serve, and with no
  authorizer `Content` serves anyone; with one, serving asks for `CONTENT_FETCH` on the root.
- A group with a content key ring seals pieces on the wire under the group key (`sealing:
  group-key`); `sealedHashing` hashes the sealed bytes so a keyless member can store and serve them.
- Tests (`mvn -o -pl agentspaces-content test`): `ContentSwarmTest` (publish, fetch, resume, in place),
  `EscalationTest` and `ConnectorBulkResultTest` (bulk payloads), `CollectionTest`, `ContentTreeTest`,
  `TreeServerTest` and `TreeFetchSessionTest` (tree exchange and its refusals), `ContentReconcileTest`
  and `NegentropyConformanceTest` (reconciliation, against `agentspaces-spec/negentropy-vectors.json`),
  `ContentChallengeTest`, `ContentVectorsConformanceTest` (annex G golden vectors), and
  `PythonContentClientTest` and `TypeScriptContentClientTest` (cross-language; skipped when the
  worker is missing).
