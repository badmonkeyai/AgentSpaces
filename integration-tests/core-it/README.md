# core-it

Reactor-wide checks of the core (artifact `agentspaces-core-it`). Two kinds of test live here: policy
tests that read the compiled code of every core module and fail when it breaks a rule about threads,
clocks, timers, TTLs or tracing, and idle-cost harnesses that run groups of real peers, one JVM each,
over TCP and measure what a quiet fleet costs.

Terms. A *peer* is one running node; a *group* is the set of peers that admit each other and keep a
*view* (the members each peer currently believes alive); a *space* replicates entries across the group;
a *TTL* or *lease* is how long something lives unless renewed.

**Architecture position.** Test only: never deployed or published. It is in the default reactor
(`<module>integration-tests/core-it</module>`), and it covers the core as a whole rather than any one
layer.

## Key files

Test classes, relative to `ai.badmonkey.agentspaces.it`; resources under `src/test/resources`.

| Package / file | What it is |
| --- | --- |
| `policy.ThreadPolicyTest` | One ArchUnit test over every core main class: fails on new platform threads and pools, `scheduleAtFixedRate`/`scheduleWithFixedDelay`, raw clock reads (`System.currentTimeMillis`, `Instant.now`, and `System.nanoTime` in the protocol modules), and `Thread.sleep`, outside the allowlist `thread-policy.txt`. A stale allowlist line also fails. |
| `policy.NoFixedRateTest` | A source scan of every `agentspaces-*` module and every example: no fixed-rate or fixed-delay schedule in main code. |
| `policy.PlatformThreadsPerNodeTest` | Ten nodes in one JVM over TCP: nodes two to ten bring no platform thread of their own; only the per-process sites of the allowlist and the JDK's virtual-thread carriers may be there. |
| `policy.TtlRegisterTest`, `ttl-register.txt` | Every default TTL, lease and expiry of the core, read by reflection: fails on a value that differs from the code, a duration under 60 s with no stated reason, a line that matches no code, or an unlisted lease member of the binder's annotations. |
| `policy.ObservabilityPolicyTest` | Core main code never depends on Micrometer Tracing or OpenTelemetry; only `agentspaces-observability` may. |
| `idle.IdleCostIT`, `idle.IdleCostNode` | The idle-cost harness: N peers, each its own JVM with the starter's defaults, idle after a warm-up; records CPU, wakes, loop lateness, keepalive frames, JIT time, then failure-detection and newcomer times. |
| `idle.IdleWarmupTest` | The warm-up rule of `IdleCostIT` (`jstat -compiler` parsing, compile rates) as pure functions. |
| `idle.ThinPeerIT` | Ten quiet Java members and one idle TypeScript peer that relays through one member: no view ever loses the TypeScript peer. |
| `idle.MixedTtlIT`, `idle/legacy/LegacyIdleNode.java` | A mixed group of one released 0.6.0 member (compiled at run time against the 0.6.0 jars), four members of this tree and one TypeScript peer: nobody leaves a view, and stopped members are dropped in time. |
| `idle/ts-idle-peer.mjs` | The idle TypeScript peer the harnesses start with `node`. |

## Key dependencies

All test scope: `agentspaces-common`, `agentspaces-identity`, `agentspaces-peering`, `agentspaces-space`,
`agentspaces-discovery`, `agentspaces-capabilities`, `agentspaces-agent`, `agentspaces-content`,
`agentspaces-connect-core`, `agentspaces-pdt`, `agentspaces-store`, `agentspaces-transport-dtls`,
`agentspaces-transport-webrtc`, `agentspaces-spring-boot-autoconfigure`, `agentspaces-test-support`
(the thread policy reads these modules' classes from the test class path); ArchUnit 1.4.1; and
`agentspaces-test-measure` for measured waits and records. No module depends on this one.

## Notes

The policy tests and `IdleWarmupTest` run on every build. The upstream modules and
`agentspaces-test-measure` must be installed first:

```
mvn -o -pl integration-tests/core-it test
```

`ThreadPolicyTest` fails on the core modules and only reports the rest of the reactor, which it reads
from their `target/classes` when they are built.

The three `*IT` harnesses are disabled unless asked, and each takes minutes: one shape per run.

```
mvn -o -pl integration-tests/core-it test -Dtest=IdleCostIT -Didle.cost=true -Didle.members=10 -Didle.spaces=4 -Didle.coalesceMillis=20
```

`IdleCostIT` properties (defaults): `idle.members` 2, `idle.spaces` 4 (or 1), `idle.coalesceMillis` 20,
`idle.settleSeconds` 120, `idle.idleSeconds` 300, `idle.warmup` true (up to `idle.warmupMaxSeconds`
1800), `idle.ts` unset, `idle.detect` and `idle.newcomer` true unless `idle.ts` is set.

`ThinPeerIT` runs with `-Dthin.peer=true -Dthin.ts=<agentspaces-typescript dir>` (`thin.members` 10,
`thin.settleSeconds` 120, `thin.idleSeconds` 1800). `MixedTtlIT` runs with `-Dmixed.ttl=true`,
`-Dmixed.legacyCp=<file holding the 0.6.0 classpath>` and `-Dmixed.ts=<dir>` (`mixed.idleSeconds`
1800; `mixed.sigstop=false` skips the stopped-member phase; `mixed.thinSeed=legacy` seeds the
TypeScript peer on the 0.6.0 member).

What the harnesses need: a full JDK (`jstat`, and `javac` for `MixedTtlIT`); a Unix `kill`, since a
member is stopped with SIGSTOP; and, for a TypeScript peer, `node` and a built `agentspaces-typescript`
checkout (a separate repository). Readings are written through `agentspaces-test-measure`; with no
measurements store configured, that library only waits and records nothing.
