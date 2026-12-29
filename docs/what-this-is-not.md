# What this is not

The boundaries of AgentSpaces: what it is built for, and where another tool fits better.

- Not a database. The space holds coordination state and small payloads. Larger payloads get an identifier and stream directly between the peers that need them. Databases and other stores join the P2P network as assets: each presents an AssetCard, so agents can reuse its work, such as query results.
- Not a blockchain. AgentSpaces has no Byzantine fault tolerance. The threat model is one organization's trust boundary, with pluggable interfaces for security (similar to Spring Security), PKI, transports, and A2A gateways.
- Not a replacement for MCP or A2A. MCP stays the tool layer that agents use, and they share their work back into the P2P network. The A2A gateway is a bridge that shares AgentCards into the peer network.
- Eventually consistent by default. `ConsistencyHint.FRESH` costs a round trip. We chose this default for the pace at which agents work, and a space can opt in to stronger agreement.
- Delivery is at least once unless the space uses the ordered strategy.
- CRDT convergence is not semantic agreement, and a valid signature is not safe content. Quorum votes and ordered spaces serve the cases that need agreement. The usual secure development practices still apply: mutual TLS on the channel does not replace validating parameters in your handler.
- Performance depends mostly on how much PKI a deployment applies: mTLS, certificates on agents for end-to-end consumer encryption, or transport security hop by hop. We left this configurable, because an internet-open P2P network with agents from several organizations has different requirements from an enterprise application that shares work across agents in several Kubernetes clusters. [AgentSpaces-perf on GitHub](https://github.com/badmonkeyai/agentspaces-perf) holds the benchmark suite.
