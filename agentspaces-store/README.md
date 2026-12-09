# agentspaces-store

The content store peer. Any peer can become a *content store*: a member that holds other members'
roots (a persistent tree or a content-swarm artifact) under a lease, after the members who wrote them
have left, and proves on demand that it still holds them. A requester asks by writing a signed pin
entry; the store takes it, fetches and pins the root, and answers with a receipt.

Terms. A *peer* is one running node; a *group* is the set of peers that admit each other; a *space*
replicates *entries* across the group, each under a *lease* that lapses unless renewed. A *root* is
the CID (content hash) that names a whole tree or artifact. A *card* is a signed, expiring
advertisement other peers find through discovery.

**Architecture position.** Layer 4, Capability services, on the content swarm and persistent data
trees. SPEC §6.1a.6 (the content-store card) and annex H, *Stores*; TECH-SPEC §7.8. It opens no socket
and adds no peer role.

## Key files

| Package / file | What it is |
| --- | --- |
| `ContentStore` | The store, built with `ContentStore.builder(pdt, discovery, identity)`. An `AssetProvider` on the connector SDK: publishes a `content-store:<name>` AssetCard, takes `SignedPin` entries from the content space under the space's conflict strategy, fetches and pins the root, completes the pin with a `StoreReceipt`, forwards the pin while copies are left, releases lapsed leases, reconciles held roots with other stores, and serves the `pin`, `unpin`, `status` and `challenge` invokes. |
| `StorePolicy` | What the store accepts: capacity and reserve, largest object, default and maximum lease, maximum copies, accepted kinds (`tree`, `artifact`), who may pin (`OPEN` or `GRANT`), blind holding, tier (`hot` or `cold`), and a price hint. `StorePolicy.of(capacity)` gives the defaults. |
| `StoreLedger` | What the store holds and for whom: one row per root and requester, with bytes and lease end. A root two requesters pinned is held once and charged to each (reported as dedup). Over a pack node store the ledger survives a restart. |
| `golden.StoreVectors` | Inputs of the `content_challenge_cbor` and `asset_card_content_store_cbor` golden vectors. |

The requester's side, choosing stores, signing pins, challenging and striking, is
`ai.badmonkey.agentspaces.pdt.stores.Stores` in `agentspaces-pdt` (`Pdt.storeFor`, `Pdt.challenge`).
The records `StorePin`, `SignedPin` and `StoreReceipt` live in `agentspaces-agent`
(`ai.badmonkey.agentspaces.agent.content`).

## Key dependencies

`agentspaces-api`, `agentspaces-common`; `agentspaces-agent` (the pin and receipt records);
`agentspaces-content` (fetching roots, challenges, reconciliation by negentropy);
`agentspaces-pdt` (the `Pdt` facade and its node store); `agentspaces-connect-core` (the card, the
ledger rows as a `DataQuery` asset, and the invokes); `agentspaces-planner` (`StoreChooser`).

Depended on by `agentspaces-spring-boot-autoconfigure`, `integration-tests/core-it` (test scope), and
example 34. The BOM `agentspaces-dependencies` lists it.

## Notes

What a store takes. It takes a pin only when the requester's key signed the pin's terms for this group
and the signature's deadline (`notAfter`) has not passed and lies at most one hour plus 10 minutes
ahead. It takes each signature once. An unsigned or forged pin is refused, counted once in
`Status.unsigned`, and nobody is struck. A pin naming other stores in `pdt.stores` is left for them.

Leases and blind holding. A requester renews by writing the pin again; a holding whose lease ended a
holding interval ago (10 s by default) is released and its receipt withdrawn. A *blind* store holds no
content key: it holds only `sealed-nodes` trees and sealed artifacts, verifies every node by CID, and
still answers challenges. A `GRANT` store with no authorizer waits: it takes no pins and its card says
`waiting`.

Spring Boot: `agentspaces.store.enabled=true` (default `false`; needs `agentspaces.content.enabled` and
`agentspaces.pdt.enabled`) builds one store per group. Under `agentspaces.store.`: `capacity`
(required, such as `2TiB`), `name` (the peer id when blank), `reserve` `5%`, `max-object` `64GiB`,
`lease-default` `30d`, `lease-max` `365d`, `copies-max` 3, `accept-kinds` `tree,artifact`,
`accept-requesters` `grant`, `blind` `false`, `tier` `hot`, `price-per-gib-month` 0, and
`challenge-deadline` `2s` (how long a store this peer challenges has to answer).

`ContentStore.Builder` settings with no Spring property: `holdingInterval` (10 s), `takeLease` (1 min),
`fetchTimeout` (10 min without a byte received), `reconcileEvery` (10 min, zero never), `requesters` (a
further predicate). A store refuses to start unless its swarm runs at PDT feature level 2.

Tests (`mvn -o -pl agentspaces-store test`) run a sim fleet (`StoreFleet`) on virtual time:

- `StorePeerTest`: cards, a two-copy pin forwarded by the first store, a store restarting over its pack, a late reader fetching from the stores, renewal and release.
- `PinConsentTest`: only signed pins are taken; a forged receipt buys no forwarding.
- `ChallengeTest`: a store that loses nodes fails two challenges, is struck, and the root is pinned elsewhere.
- `BlindStoreTest`: a blind store holds and serves a sealed tree with no plaintext on the wire or on disk.
- `StorePolicyTest`, `GrantWithoutAuthorizerTest`, `ReconcileTest`, `PinProgressTest`, `StoreCardTest`, `StoreLedgerTest`.
- `ModuleBoundaryTest`: no socket, `GossipBus` or `PeerNode` import in main code.

`StoreRaceReproTest` is a scratch reproduction that runs only with `-Dstore.race.repro=true`.
