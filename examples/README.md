# examples

Graduated examples, each adding one layer or one coordination idea to the one before,
each with a flow test that drives it end to end over real TCP (`mvn -q -pl examples/<name> exec:java`
runs the live demo). The developer guide cuts its snippets from these sources.

| # | Example | Adds |
| --- | --- | --- |
| 01 | `hello-space` | `LocalSpace`: write, read, take, complete, leases |
| 02 | `research-fleet` | `ReplicatedSpace` over TCP; closing and reopening a space by name |
| 03 | `discovery-cards` | AgentCards and discovery |
| 04 | `auction` | The AUCTION strategy and `@BidFunction` (one bidder per space per peer) |
| 05 | `quorum` | Aggregate then vote: `@Ballot` members, an `@OnDecision` supervisor, and a council of seats on one peer counted per granted agent |
| 06 | `wan-rendezvous` | Rendezvous and relay roles across a WAN |
| 07 | `a2a-fleet` | The A2A gateway over a fleet |
| 08 | `intake-fleet` | Extraction as `@SpaceNotify`, a `@Ballot` voter, an `@OnDecision` auditor |
| 09 | `fleet-console` | The console and command-and-control |
| 10 | `data-fleet` | The connector SDK and semantic discovery |
| 11 | `quickstart` | The whole programming model in one file |
| 12 | `exactly-once-desk` | ORDERED takes: `OrderedTakes.over(...)` and an `@OrderedTake` clerk |
| 13 | `signed-agents` | Subordinate agent keys, attestation, two annotated agents on one peer |
| 14 | `gossip-learning` | Three local models converge on the fleet mean on the peer tick alone |
| 18 | `agentic-workflow` | A nine-stage claims flow: fan-out, a duplicate-safe join, an auction, a vote gate, an exactly-once payment, fleet sensing, and entries that mirror an ontology |
| 29 | `content-swarm` | A large artifact across a fleet: holders complete each other after the publisher dies, and a bridge shares into a second group |
| 33 | `persistent-values` | Values that change: map and blob refs that move by delta, concurrent swaps merged on read, a Python reader with the same roots, and a space that escalates a growing accumulator as a tree |
| 34 | `store-and-graph` | A database on a ref and a store for the fleet: the superfriends graph on a `db` ref that two writers take turns on and a Python reader reads lazily, and a blob two content stores (one blind) hold after its writer leaves, prove under challenge, and reconcile after a restart |

Example 15, a Spring AI orchestrator whose model calls fleet agents as tools,
lives in [agentspaces-springai](https://github.com/badmonkeyai/agentspaces-springai)
under `examples/springai-fleet`, beside the Spring AI patterns (`springai-patterns`).
Examples 16 and 17 are the Micronaut fleets under `examples` in
[agentspaces-micronaut](https://github.com/badmonkeyai/agentspaces-micronaut).

Any worker's or stage's method can call a model: inject a Spring AI `ChatClient`
and return `.entity(...)` of the record it produces, or make the method an Embabel
`@Action` on an `@Agent`. The space sees only the record, so the coordination stays
the same. The [Embabel extension](../embabel-agentspaces/README.md) and the
[developer guide's Embabel section](https://badmonkey.ai/agentspaces/developer-guide-embabel.html#embabel)
show both.

## Notes

- Each module's own `README.md` covers what the example demonstrates, the API it
  uses, how to run and test it, and the examples and modules to read next.
- Every example module depends on `agentspaces-agent` with an explicit `${project.version}`;
  the examples parent manages the space and identity versions but not the agent's.
- The [examples chapter of the developer guide](https://badmonkey.ai/agentspaces/developer-guide-examples.html#ex-numbered) walks through them in order.
