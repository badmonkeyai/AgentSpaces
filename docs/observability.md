# Observability: OpenTelemetry traces and timers

Written for: developers and operators who run AgentSpaces peers with OpenTelemetry.

AgentSpaces observes two kinds of work, the way Spring and Embabel instrument their own runtimes:

- **`agentspaces.space.write`**, span `send <space>`: every entry write, including the result a worker returns.
- **`agentspaces.agent.process`**, span `process <space>`: every `@SpaceTake` and `@OrderedTake` handler, with
  its result write inside it.

The writer stamps W3C `traceparent` into the entry's signed tags, and the taker reads it, so a request that
crosses peers and languages is one trace. Model calls (Spring AI), HTTP clients and Embabel agents that run
inside a handler nest under its span. Nothing records an entry's payload.

## Turn it on in Spring Boot (configuration only)

Add two dependencies:

```xml
<dependency>
  <groupId>org.springframework.boot</groupId>
  <artifactId>spring-boot-starter-opentelemetry</artifactId>
</dependency>
<dependency>
  <groupId>ai.badmonkey.agentspaces</groupId>
  <artifactId>agentspaces-observability</artifactId>
</dependency>
```

Then point Spring Boot 4 at a collector:

```yaml
spring:
  application:
    name: claims-desk                     # the service name in your back end
management:
  tracing:
    sampling:
      probability: 1.0                    # development; Spring Boot's default is 0.1
  opentelemetry:
    tracing:
      export:
        otlp:
          endpoint: http://localhost:4318/v1/traces
    logging:
      export:
        otlp:
          endpoint: http://localhost:4318/v1/logs
  otlp:
    metrics:
      export:
        url: http://localhost:4318/v1/metrics
```

Spring Boot 4 renamed two keys: `management.otlp.tracing.endpoint` and `management.otlp.logging.endpoint`
(Boot 3) are now `management.opentelemetry.tracing.export.otlp.endpoint` and
`management.opentelemetry.logging.export.otlp.endpoint`.

For a local back end, run `docker compose -f tools/telemetry/compose-lgtm.yaml up -d` and open Grafana on
port 3000.

## Turn it off

One property returns every peer to the no-op: no observation, no trace tag on any entry.

```yaml
agentspaces:
  observability:
    enabled: false
```

Removing `agentspaces-observability` does the same.

## Properties

| Property | Default | Effect |
|---|---|---|
| `agentspaces.observability.enabled` | `true` | The master switch |
| `agentspaces.observability.trace-space-writes` | `true` | Observe entry writes |
| `agentspaces.observability.trace-agent-process` | `true` | Observe take processing |
| `agentspaces.observability.carry-trace-context` | `true` | Write `traceparent` into entries |
| `agentspaces.observability.mdc-propagation` | `true` | Put `agentspaces.agent.name`, `agentspaces.space` and `agentspaces.entry.id` in the SLF4J MDC while a handler runs |

Spring Boot's own `management.observations.enable.agentspaces=false` also turns off every AgentSpaces
observation.

## What each span carries

| Key | On | Example |
|---|---|---|
| `messaging.system` | both | `agentspaces` |
| `messaging.operation.type` | both | `send`, `process` |
| `messaging.destination.name` | both | the space name |
| `agentspaces.group` | both | the group id |
| `agentspaces.entry.type` | both | the entry's schema name |
| `agentspaces.agent.name` | process | the agent's name |
| `agentspaces.outcome` | process | `ok`, `error` |
| `agentspaces.entry.id` | both, span only | the entry id |
| `agentspaces.correlation.key` | both, span only | the entry's `correlationId` tag |

The keys that are not marked "span only" are also tags on the timers of the same names.

## Your own methods

Use Spring's `@Observed` (add `spring-boot-starter-aspectj` and set `management.observations.annotations.enabled=true`)
or Embabel's `@Tracked`. Both use Spring AOP, so a call from inside the same class skips the proxy and records
nothing. Do not put `@Observed` on a `@SpaceTake` method: the binder already observes it, and the proxy would
add a second span. Inside a handler, `observationRegistry.getCurrentObservation()` is the process observation,
so `highCardinalityKeyValue("claim.id", id)` adds a key to its span.

## Embabel

Add Embabel's `embabel-agent-starter-observability` as well. An Embabel agent served from a take runs with the
take's observation in scope, so `embabel.agent`, `embabel.action`, `embabel.llm` and `embabel.tool` spans nest
under `process <space>`. Embabel records prompts and tool payloads by default; for groups that hold personal or
classified data, set `embabel.agent.platform.observability.capture-message-content: false`.

## Without Spring

Build a Micrometer `ObservationRegistry` with your tracer (for OpenTelemetry, Micrometer Tracing's OTel bridge and
the propagating sender and receiver handlers), then:

```java
spaces.instrumentation(new MicrometerAgentSpacesInstrumentation(registry,
        AgentSpacesObservabilityProperties.defaults()));
```

## Search

| Question | Tempo (TraceQL) |
|---|---|
| Every request through a space | `{ span.messaging.destination.name = "claims" }` |
| The trace of one entry | `{ span.agentspaces.entry.id = "..." }` |
| One business key | `{ span.agentspaces.correlation.key = "CLM-1042" }` |
| Slow handlers | `{ name = "process claims" && duration > 5s }` |
| Failed handlers | `{ span.agentspaces.outcome = "error" }` |
