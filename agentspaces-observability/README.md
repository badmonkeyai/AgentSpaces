# agentspaces-observability

Opt-in OpenTelemetry traces and timers through Micrometer. Add this module (and, in Spring Boot,
`spring-boot-starter-opentelemetry`) and every entry write and every taken entry's processing
becomes an observation, with the W3C trace context carried in the entry's signed tags, so one
request that crosses peers is one trace. Without the module every peer runs the core's no-op.
*Entry*: a typed, leased record in a space; *take*: claiming an entry to work on it.

**Architecture position.** Programming model and hosting, beside the layers (see
`docs/modules.md`). It implements the `AgentSpacesInstrumentation` interface of `agentspaces-api`;
the trace tags are an informative addendum to SPEC §7.1. No wire change.

## Key files

| Package / file | What it is |
| --- | --- |
| `MicrometerAgentSpacesInstrumentation` | `AgentSpacesInstrumentation` over a Micrometer `ObservationRegistry`. A `SpaceWriteContext` becomes `agentspaces.space.write`, a `SpaceProcessContext` becomes `agentspaces.agent.process`. A fault in the observation machinery never fails the work: it runs unobserved and the fault is logged once per phase and exception class. `wrap` carries the current observation to work on another thread. |
| `AgentSpacesObservationDocumentation` | The two observations and their keys. Low cardinality (span and timer): `messaging.system`, `messaging.operation.type`, `messaging.destination.name`, `agentspaces.group`, `agentspaces.entry.type`, and for processing `agentspaces.agent.name` and `agentspaces.outcome`. High cardinality (span only): `agentspaces.entry.id`, `agentspaces.correlation.key`. No key carries a payload. |
| `DefaultSpaceWriteObservationConvention`, `DefaultSpaceProcessObservationConvention` | Span names `send <space>` and `process <space>`, and the key values. |
| `SpaceWriteObservationConvention`, `SpaceProcessObservationConvention` | The convention interfaces; a bean of either type replaces the default. |
| `AgentSpacesObservabilityAutoConfiguration` | Spring Boot auto-configuration: the instrumentation over the application's registry (the no-op when there is none), a post-processor that hands it to the `AgentSpaces` facade, the predicate, and the MDC handler. |
| `AgentSpacesObservabilityProperties` | `agentspaces.observability.*`. |
| `AgentSpacesObservationPredicate` | Applies `trace-space-writes` and `trace-agent-process`; a declined observation records nothing. |
| `AgentSpacesMdcObservationHandler` | Puts `agentspaces.agent.name`, `agentspaces.space`, and `agentspaces.entry.id` in the SLF4J MDC while a take is processed. |

## Key dependencies

`agentspaces-agent` (the `AgentSpaces` facade and binder; it brings `agentspaces-api`, where
`AgentSpacesInstrumentation`, `SpaceWriteContext`, `SpaceProcessContext`, and `TraceTags` live) and
`micrometer-observation`. `slf4j-api` is optional, for the MDC keys. `agentspaces-spring-stubs` is
provided scope: the application's real Spring Boot classes take over at runtime. Tests use the
OpenTelemetry SDK behind `micrometer-tracing-bridge-otel`. No core module depends on it at compile
scope; `integration-tests/spring-boot-it` uses it in tests. It is not part of the starter.

## Notes

- Properties, all default `true`: `agentspaces.observability.enabled` (the master switch; `false`
  defines none of the beans, so every peer keeps the no-op), `trace-space-writes`,
  `trace-agent-process`, `carry-trace-context` (write `traceparent` and `tracestate` into written
  entries' tags), and `mdc-propagation` (the MDC handler, registered only when SLF4J is present).
- Outside Spring Boot, build `MicrometerAgentSpacesInstrumentation` over your registry, pass it to
  `AgentSpaces.instrumentation(...)`, and register `AgentSpacesObservationPredicate` on the registry
  if you want the two trace flags.
- How to run it with a collector: `../docs/observability.md`; a local stack is in
  `../tools/telemetry/compose-lgtm.yaml`.
- Tests (`mvn -o -pl agentspaces-observability test`): `MicrometerInstrumentationTest` (names and
  exact key sets, no payload), `TraceAcrossPeersTest` (a take on another peer joins the writer's
  trace), `PredicateAndCarrierTest` (the flags, a hostile carrier starts a root span),
  `TraceTagsTest` (only well-formed trace tags written or read), `FaultIsolationTest` (a throwing
  handler never fails a write or take), `NoOpInstrumentationTest` (the default changes nothing),
  `AutoConfigurationTest` (the bean branches without a Spring context).
