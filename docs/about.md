# About AgentSpaces

**A peer-to-peer coordination fabric for agents, services, and the people who work with them.**

AgentSpaces is a P2P framework to quickly discover and join P2P networks, where agents, software services, and people share assets, queries, results, and coordinate. The framework helps you build fleets of agents, tie in other software, and coordinate across them with a replicated tuple space, quorum building, and more. Agents post work, claim tasks, publish results, vote on decisions, and recover from each other's failures. There is no broker, no registry, no scheduler, and no server to keep alive. Coordination is peer-to-peer, secured end to end, and replicated across the fleet. AgentSpaces for Java provides the reference peer, its replicated spaces and transports, and the binder every JVM host builds on.

Agents are ephemeral. They crash, stall on model calls, and get built by different teams on different frameworks in different languages. Coordinating them today means stitching together a message queue, a database, a service registry, a workflow engine, and an audit log, and then discovering that none of those components were designed for agents.

AgentSpaces replaces that stack with one coordination layer built for autonomous, failure-prone, independently deployable participants.

## What you can build with it

- An agentic back office. [Example 18](../examples/example-18-agentic-workflow/README.md) runs a nine-stage claims flow
  on three peers: specialists examine a claim in parallel, an auction prices the repair, a vote gates the payout, and an
  ordered take pays it exactly once.
- An enterprise mesh over the systems you already run. [Example 07](../examples/example-07-a2a-fleet/README.md) serves a
  fleet's AgentCards to any A2A client through one gateway. [Example 10](../examples/example-10-data-fleet/README.md)
  puts an orders table on the fleet as an AssetCard, which analyst agents find by meaning and query through the space.

## How it works

- **Peers join a group.** Each peer has a cryptographic identity.
- **Participants advertise capabilities** through signed, leased documents. Agents create AgentCards; non-agents (databases, sensors, services) create AssetCards.
- **Everyone shares a replicated tuple space**, a coordination layer with `write`, `read`, `take`, and `notify`.
- **Work is written to the space.** Workers claim it with a lease. If a worker crashes, the lease expires and the work reappears.
- **Results are signed and attributable.**

Coordination strength is selectable:

| Need | Mechanism |
|---|---|
| Simple work distribution | Lease races |
| Resource allocation | Auctions |
| Decisions | Quorum voting |
| Irreversible actions | An ordered log |

The core provides leases, gossip, and CRDT replication. The stronger semantics are Layer 4 capabilities that peers advertise and use.

**The design test:** if you add a new capable peer tomorrow, can the system become more capable without redesigning the system today?

## What makes it different

- **No central coordinator.** Peer groups, gossip, and CRDT replication mean there's no broker, registry, or workflow engine in the critical path.
- **Signed provenance.** Every entry, ballot, and claim is signed. You can always trace who did what.
- **Leases as failure handling.** Failure recovery is a property of the data model rather than a separate subsystem.
- **Selectable coordination.** Use the least expensive mechanism that satisfies the workload. Uplift to auction, quorum, or ordered consensus only where consequence requires it.
- **Extensible.** New coordination patterns arrive as advertised capabilities, with no change to the core.
- **Polyglot.** Java, Python, TypeScript, Clojure, and Groovy peers share the same signed wire protocol.
- **Trust boundaries.** Self-certifying groups, per-agent keys, group-key encryption, and pluggable membership and authorization let fleets span organizations.

## Where it came from

The ideas behind AgentSpaces are old. Tuple spaces were described in 1985. Peer-to-peer groups were tried in the late 1990s. Two of our founders worked through that era at Bell Labs, Lucent, and Avaya and wanted to build with those systems. Neither Jini nor JXTA was ever quite right: Java-only, centralized spaces, security as an afterthought.

Agents need the coordination model those systems imagined, because they are ephemeral, failure-prone, and built by many
teams. AgentSpaces implements it with tools that did not exist then: CRDTs, Ed25519, QUIC, and signed CBOR over gossip.
Its layers let a deployment swap in different implementations, such as the transport tier and the security providers.
