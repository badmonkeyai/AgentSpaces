# AGENTS.md: AgentSpaces core

This file gives coding agents the project context for this repository: what it is, how to build and test it, where
things live, and the rules a change must keep. It links to the detailed documents instead of repeating them.

## What this repository is

AgentSpaces, by Bad Monkey AI, is a peer-to-peer coordination fabric for agents, services, and the people who work
with them: a replicated tuple space with leases, signed end to end, plus discovery, votes, aggregates, and an ordered
log, with no broker, registry, or scheduler. This repository holds the Java core: the five layers, the agent
annotations and binder, the transports, the Spring Boot starter, the Embabel extension, the fleet console, and the
numbered examples. The wire format and its rationale live in the separate specification repository,
[agentspaces-spec](https://github.com/badmonkeyai/agentspaces-spec) (`SPEC.md`, `TECH-SPEC.md`, `golden.json`).

## Build and test

JDK 21 or newer and Maven. Run every command from the repository root, never from a module directory.

```
mvn -q -pl agentspaces-common test                                   # one module, fast (verified: 482 tests)
mvn -q -pl agentspaces-space -am install -DskipTests                 # install a module's dependencies once
mvn -pl agentspaces-space test                                       # then test that module
mvn -pl agentspaces-peering test -Dtest='RevocationTest'             # one test class
mvn -T 2 -Pspring-it clean verify -Dgolden.required=true             # the release gate, about 8 minutes
node tools/docs-lint.mjs .                                           # README and docs/ shape (CI runs it)
```

When you select tests across several modules, add `-Dsurefire.failIfNoSpecifiedTests=false`. Keep `-T 2`: each
module already runs three test JVMs, and `-T 1C` overloads the machine so the timing tests measure it instead of
the code. [docs/build.md](docs/build.md) has the security regression suites and the build-time notes;
[docs/BUILD-ENVIRONMENTS.md](docs/BUILD-ENVIRONMENTS.md) has the profiles, the version policy, and offline builds.

## Directory map

| Path | What it holds |
|---|---|
| `agentspaces-common`, `agentspaces-api` | Shared foundations (canonical CBOR, crypto, clocks, ids) and the public contract and SPIs |
| `agentspaces-identity`, `agentspaces-identity-tls`, `agentspaces-auth-oidc` | Layer 0: identity, channel trust, and the OIDC authorizer |
| `agentspaces-peering`, `agentspaces-transport-*` | Layer 1: peering, membership, gossip, and the QUIC, DTLS, HTTP, and WebRTC transports |
| `agentspaces-discovery` | Layer 2: advertisements and the discovery service |
| `agentspaces-space` | Layer 3: the replicated tuple space |
| `agentspaces-capabilities`, `-constraints`, `-planner`, `-guardrail` | Layer 4: capability services and the planning helpers |
| `agentspaces-agent`, `agentspaces-a2a`, `agentspaces-connect-*` | The annotation model and binder, the A2A gateway, and the connector SDK |
| `agentspaces-content`, `agentspaces-pdt`, `agentspaces-store` | Content-addressed payloads, bulk transfer, and content stores |
| `agentspaces-console`, `agentspaces-observability` | The fleet console peer and OpenTelemetry support |
| `agentspaces-spring-*`, `embabel-agentspaces` | The Spring Boot starter, its build-time stubs, and the Embabel extension |
| `agentspaces-dependencies` | The BOM applications import |
| `agentspaces-test-support`, `agentspaces-spoilers` | Deterministic test infrastructure and test-only hostile peers |
| `integration-tests/` | Real Spring Boot and Embabel tests (`-Pspring-it`) and opt-in reactor checks |
| `examples/` | The numbered examples, one primitive each |
| `tools/` | Conformance vectors, the docs lint, and the neutrality check |
| `docs/` | The documents; [docs/README.md](docs/README.md) is the index |

[docs/modules.md](docs/modules.md) describes each module in a few sentences.

## Supported versions

From `pom.xml` and the integration-test poms: Java 21 (`maven.compiler.release`), version 0.8.0 under the group
`ai.badmonkey.agentspaces`, Jackson 2.21.7 (the version Spring Boot 4.1 manages), Spring Boot 4.1.1 and Embabel
1.5.2 in the integration tests. The QUIC transport's native tests run on Linux and macOS and skip elsewhere.

## Documents

- [README.md](README.md) follows the shape the docs lint enforces: a one-paragraph definition, then the sections
  "Quick start", "What it is", "Add it to your build", "Where to read next", and "License", within 150 lines.
- [docs/README.md](docs/README.md) indexes every file in `docs/`; the lint fails when a document is missing from it.
- [CONTRIBUTING.md](CONTRIBUTING.md) covers the DCO sign-off, pull requests, commit messages, and code style.
- The developer guide is at <https://badmonkey.ai/agentspaces/developer-guide.html>.

## Generated files: do not edit by hand

- `tools/golden/golden.json` is a vendored copy of `agentspaces-spec/golden.json`, written by
  `tools/golden/GoldenVectors.java` and copied by the specification's `sync-golden.sh`
  ([docs/BUILD-ENVIRONMENTS.md](docs/BUILD-ENVIRONMENTS.md), "Regenerating the golden vectors").
- `tools/golden/audit-vectors.json` comes from `tools/golden/AuditVectors.java`.
- `tools/negentropy/` records vectors from the reference implementation; `tools/wire-encoding/vectors.json` holds
  signed wire vectors the tests replay.
- A block that starts with `<!-- toc: generated by tools/docs-lint.mjs --fix; do not edit -->` comes from
  `node tools/docs-lint.mjs --fix`.

## Rules a change must keep

1. Each layer depends only on the layers below it ([docs/architecture.md](docs/architecture.md)).
2. A change to a signed structure, an identifier derivation, or canonical CBOR moves the specification, the Java
   code, the other language clients, and the regenerated golden vectors together, after a ticket signs it off
   ([CONTRIBUTING.md](CONTRIBUTING.md), "Wire-format changes").
3. A transport carries frames only. Peer identity stays in the signed envelope layer above every transport, and
   `attestedPeer()` returns a PeerID only when the handshake itself authenticated the remote end
   ([docs/extending.md](docs/extending.md)).
4. The Spring Boot autoconfigure module compiles against `agentspaces-spring-stubs`, which stay minimal and mirror
   the published Spring signatures exactly; the real-Spring test (`-Pspring-it`) must pass before a release
   ([docs/BUILD-ENVIRONMENTS.md](docs/BUILD-ENVIRONMENTS.md)).
5. All Jackson artifacts share one `jackson.version`, and a bump regenerates the golden vectors with every suite
   green, since the CBOR codec parses every wire byte ([docs/BUILD-ENVIRONMENTS.md](docs/BUILD-ENVIRONMENTS.md)).
6. Every source file carries the Apache 2.0 header; public classes and methods carry javadoc; each package has a
   `package-info.java` naming its stability (`API`, `SPI`, or `internal`) ([CONTRIBUTING.md](CONTRIBUTING.md)).
7. Tests use `agentspaces-test-support` (`SimNetwork`, `TestClock`) instead of sleeps, and the framework modules
   keep their JaCoCo line-coverage gates ([CONTRIBUTING.md](CONTRIBUTING.md)).
8. Hot paths (gossip fan-out, template matching, CRDT merge) stay allocation-conscious, and reflection stays at
   startup-time binding ([CONTRIBUTING.md](CONTRIBUTING.md)).
9. The core stays focused on the layers and the services they offer; standalone peers and security providers
   belong in their own projects ([CONTRIBUTING.md](CONTRIBUTING.md)).
