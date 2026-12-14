# agentspaces-pdt

Persistent data trees (PDT): maps, sets, vectors, sorted maps, text, DataScript databases, and blobs
held as trees of content-addressed nodes, after Clojure's collections. A new version shares every
unchanged node with the old one, so only the changed nodes, the *delta*, travel. A host builds one
`Pdt` facade per group and reads and advances named values through `Ref` handles.

Terms. A *peer* is one running node; a *group* is the set of peers that admit each other; a *space*
replicates typed *entries* across a group, each under a *lease* that lapses unless renewed. A *node*
here is one canonical DAG-CBOR map (or one raw blob chunk) named by its *CID*, the hash of its bytes. A
*ref* is a name in a space; each version is a leased `PRef` entry, a *head*, pointing at a root CID.

**Architecture position.** Layer 4, Capability services: persistent values over the content swarm
(`aspace:cap/content-swarm` in `agentspaces-content`), with ref heads as Layer 3 entries. SPEC annex H
(PDT and PDT 2); TECH-SPEC §7.8.

## Key files

About 90 main classes in ten packages under `ai.badmonkey.agentspaces.pdt`.

| Package / file | What it is |
| --- | --- |
| `Pdt` | The facade, one per group: owns the node store, retention, the collector, the swarm bridge and the ref engine; hands out refs (`mapRef`, `setRef`, `vectorRef`, `blobRef`, `treeRef`, `dbRef`), `mergeFor`, `share` into a second group, `storeFor` and `challenge` for content stores, and `payloads()` for escalation. |
| `NodeCodec`, `Kind`, `Link`, `Embedded`, `NodeStore` | The node layer: the canonical DAG-CBOR codec with its bounds and named refusals (`NodeFormatException`), the node kinds (level 1 `m mc v vr b x sn`, level 2 `db dn rr rv t vg bo`), and nodes by CID over the peering module's `BlockStore` SPI with root pins and completeness checks. |
| `values` | The persistent values: `PMap` and `PSet` (CHAMP tries), `PVector` (Clojure's tailed trie; `insertAt`, `slice` and `concat` go through the RRB operations of `Rrb`), `PSortedMap`, `PText` (Fugue text that merges), `PDb` (a DataScript database); transients (`Editor`, `SetEditor`, `VectorEditor`), `Diff`, `VectorDiff`, `Merge.merge3`, and `Spill` for large values. Nodes load on demand through a `NodeLoader`. |
| `blob` | `PBlob` (bytes cut by `FastCdc` under a `BlobTree` prolly tree, with ranged reads and splices), `TreePublisher` and `FileEntry` (a directory as a map of files), `Blake3`, `BaoOutboard`, `BlobIdentity` (verified windows through `PBlob.openVerified`), and `ChunkDeltas` (intra-chunk delta frames). |
| `refs` | `Ref` (`deref`, `swap`, `watch`, `history`, `at`, `onConflict`), the `Refs` engine (heads, `multi` and `linear` modes, inline deltas up to 32 KiB, head leases), `Heads`, `PConflict`, `MergeFunction`, `DbMerge`, `Ancestry` (the version graph), and eager push (`PushPublisher`, `PushReceiver`, `PushBundle`). |
| `store` | The durable half: `PackNodeStore` (append-only 256 MiB pack files), `Retention` (delta bases per ref), `NodeCollector` (bounded mark-and-sweep on the tick), `QuotaNodeStore` (refuses past the quota, evicts nothing), `StoreThenFetchLoader` and `Fetcher`, `MetaStore`. |
| `seal` | `NodeSealer` and `SealedNodeStore`: the `sealed-nodes` mode (HKDF per-epoch key, AES-256-GCM-SIV), so a member without the key stores and serves nodes it cannot read. |
| `swarm` | `PdtSwarm`, `NodeStoreTreeStore`, `SwarmFetcher`: the bridge that shows a `NodeStore` to the content swarm as its `TreeStore` and fetches nodes and trees through it. Content knows nothing of this module. |
| `escalation.PdtPayloads` | The `BulkPayloads` seam: a space built with `bulk(pdt.payloads(), threshold)` sends a payload above the threshold as a tree. |
| `stores.Stores` | The requester's side of content stores: chooses stores by their cards, writes the `SignedPin` this peer signs, challenges possession, strikes a store after two failures in a row. The store's side is `agentspaces-store`. |
| `kinds`, `Datom`, `TextRun` | Typed readers and writers of the level-2 node kinds (`DbRoot`, `DnNode`, `RrRoot`, `RvNode`, `TextLeaf`, `VgNode`, `BoNode`). |
| `golden` | `PdtVectors`, `BlobVectors`, `PushVectors`, `SequenceVectors`: compute the `pdt_*` golden vectors that `tools/golden/GoldenVectors` writes into `golden.json`. |

## Key dependencies

`agentspaces-api`, `agentspaces-common`; `agentspaces-peering` (the `BlockStore` SPI the node store
keeps nodes on); `agentspaces-content` (the tree exchange that moves nodes, CIDs, delta frames);
`agentspaces-agent` (the `PRef` record and the pin and receipt records); `agentspaces-space` (the ref
space and escalation); `agentspaces-planner` (`StoreChooser`, behind `Pdt.storeFor`). BouncyCastle
`bcprov-jdk18on` provides AES-GCM-SIV and BLAKE3.

Depended on by `agentspaces-store`, `agentspaces-spring-boot-autoconfigure`, `agentspaces-console`
(its PDT panel), `agentspaces-spoilers` (which also reuses this module's test-jar for `RefFleet`),
`integration-tests/core-it` (test scope), and examples 33 and 34. The BOM `agentspaces-dependencies`
lists it.

## Notes

Plain Java: build the facade before the swarm and give the swarm its tree store, as the `Pdt` javadoc
shows.

```java
Pdt pdt = Pdt.builder(space).store(store).retain(64, Duration.ofHours(1)).build();
Content content = Content.builder(pipes, runtime, contentSpace, self).treeStore(pdt.treeStore()).build();
content.joinLoop(runtime);
content.start();
pdt.attach(content).start();
pdt.joinLoop(runtime);
Ref<PMap<String, Fact>> facts = pdt.ref("facts", PMap.class, Codec.of(String.class), Codec.of(Fact.class));
facts.swap(m -> m.assoc(fact.id(), fact));
```

Normal work runs from change/completion signals and actual lease, push-grace and retry deadlines.
Unfinished fetches and chain batches do not request periodic scans. The collector yields after each
visit budget, sleeps when clean, and wakes on node/pin/history changes or retention aging;
`collectEvery` limits how often a new cycle starts. Mutate nodes through `NodeStore` so it can signal
changes; direct backend writers call `signalChange()` after mutation. Ref swaps protect their unpublished
nodes from collection until publication or failure. Collection yields to an active mutation and resumes
on its close signal. Direct `tick()` and deprecated periodic adapters remain available for compatibility.

The ref test fleet uses this production wiring by default. `-Dpdt.legacyTicks=true` selects the old
adapters for comparison. `ConcurrentHeadsTest` records event-path settle values separately, logs
seeded outcomes, median/worst and observation resolution, and can trace engine transitions with
`-Dpdt.trace=true`. First agreement is measured separately from the onset of a stable common root:
all peers may agree while that common root still changes. Zero stable-settle time means the final
stable root already held at the observation boundary.

Spring Boot: `agentspaces.pdt.enabled=true` (default `false`, needs `agentspaces.content.enabled=true`)
builds one facade per group. Other keys under `agentspaces.pdt.`, with defaults: `space` `pdt`;
`inline-delta` 32768 bytes; `load-timeout` 10s; `follow` `full` (or `lazy`); `sealing` `group-key` (a group without a content key
falls back to `none`); `retain.versions` 64 and `retain.age` 1h; `refs.<name>.mode` and
`refs.<name>.follow`; `spaces.<name>.escalate-above` (0 off).

The node store: `agentspaces.pdt.store.kind` `pack` (default), `memory`, or `bean` (an application
`NodeStore` bean wins over every kind); `store.path` `${user.home}/.agentspaces/pdt`; `store.quota` 0,
unbounded; `store.require` `false`. A blank path with `kind=pack` falls back to memory with a warning,
or refuses to start under `require`. Built by hand, `Pdt.Builder` defaults to `sealing` `none` and a
memory store.

Tests: `mvn -o -pl agentspaces-pdt test` (about 80 classes; the fleet tests run on `SimNetwork` with
virtual time).

- `refs.RefsTest`: a one-key swap on a 10,000-entry map reaches four peers on the head alone.
- `refs.ConcurrentHeadsTest`: five concurrent writers; every peer derefs one root and counts the same conflicts.
- `refs.LinearRefTest`, `refs.PushTest`, `refs.ShareTest`, `refs.DbRefTest`, `refs.TextRefTest`: linear swaps, eager push, sharing into a second group, `db` and text merges.
- `values.CanonicalLayoutPropertyTest`: any insertion order gives one root.
- `store.NodeCollectorPropertyTest`, `store.PackNodeStoreCrashTest`: collection and crash safety.
- `seal.SealedNodesTest`, `blob.VerifiedWindowTest`, `escalation.PdtPayloadsSpaceTest`.
- `ModuleBoundaryTest`: no sockets, no `GossipBus` or `PeerNode` imports in main code.

The conformance suites `PdtVectorsConformanceTest`, `BlobVectorsConformanceTest` and
`SequenceVectorsConformanceTest` read `golden.json`; run with `-Dgolden.required=true` to fail when it
is missing.

Caveat: the `Pdt.Builder` methods `push(...)`, `deltas(...)` and `deltaRetention(...)` (eager push is off
by default; blob delta frames are on, kept one hour) have no Spring property yet; set them in code.
