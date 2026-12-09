# spring-boot-it

The release gate for the Spring Boot starter (artifact `agentspaces-spring-boot-it`). The
autoconfigure module compiles against a minimal stub of the Spring API, so its own unit tests cannot
show that Spring honours it. Here a real `SpringApplication` boots the starter on real Spring Boot
4.1.1 and works a fleet over TCP and DTLS.

Terms. A *peer* is one running node; a *group* is the set of peers that admit each other; a *space*
replicates typed *entries* across the group, each under a *lease*. A *worker* is an annotated bean
whose `@SpaceTake` method takes entries from one space and writes results to another.

**Architecture position.** Test only: never deployed or published. It covers the programming model
and hosting modules (`agentspaces-spring-boot-autoconfigure`, `agentspaces-spring-boot-starter`, with
the console, connector binding and observability wiring) end to end. Built only under the `spring-it`
profile.

## Key files

Relative to `ai.badmonkey.agentspaces.it`.

| Package / file | What it is |
| --- | --- |
| `FleetItApp` (`src/main`) | An ordinary Spring Boot app whose only AgentSpaces knowledge is the starter, properties, and one `@AgentSpec` worker (`Researcher`: `ItTask` in `tasks`, `ItFinding` out to `findings`), plus a console customizer and a console panel bean. |
| `SpringFleetIntegrationTest` | The starter boots and the worker works the fleet; two applications form one fleet over TCP, and over DTLS from properties alone; the console serves only when enabled; an application's own `PeerIdentity` bean backs the autoconfiguration off. |
| `ObservabilityIntegrationTest` | With `agentspaces-observability` and Spring Boot's OpenTelemetry starter, a take is traced with no code (`send tasks`, `process tasks`, `send findings` in one trace); `agentspaces.observability.enabled=false` turns it all off. |
| `ConnectorBindingIntegrationTest` | With `agentspaces.connectors.bind=true`, an `@AssetSource` bean is served: its AssetCard reaches a second application, which queries it through the data space. Off unless asked. |
| `TtlBindingTest` | A dotted `agentspaces.ttl.expert-overrides[...]` key binds whole through Spring's `Binder`, in properties and in YAML bracket form, and the TTL floor reads it as an override. |
| `application.properties` (test) | Turns off OTLP export, so no test dials a collector. |

## Key dependencies

`agentspaces-spring-boot-starter`, `agentspaces-transport-dtls` (what an application adds for the DTLS
listener), and `spring-boot-starter`. Test scope: `spring-boot-starter-test`,
`agentspaces-observability`, `spring-boot-starter-opentelemetry`, `opentelemetry-sdk-testing`. The
Spring Boot 4.1.1 BOM is imported, after Jackson BOMs that pin Jackson 2 and Jackson 3 (3.1.7) above the
versions Boot 4.1.1 manages, for security advisories. No module depends on this one.

## Notes

What `SpringFleetIntegrationTest` shows beyond the unit tests: the `agentspaces.*` properties bind, the
autoconfiguration loads through the imports file, the lifecycle starts with the context, the
post-processor enrolls the worker bean and publishes its AgentCard, the vote and aggregate capabilities
are advertised under the node's own peer id, and `@ConditionalOnMissingBean` backs off for an
application's own bean.

Each fleet test boots one or two applications on free loopback ports with
`spring.main.web-application-type=none`, and times out after 120 s or 180 s; `TtlBindingTest` uses
Spring's `Binder` alone. Nothing outside the JVM is needed: no collector, no network beyond loopback.

Run it under the `spring-it` profile (CI turns it on through the `CI` variable), which needs Spring
Boot from Maven Central or a local repository that already holds it:

```
mvn -Pspring-it -pl integration-tests/spring-boot-it -am install -DskipTests
mvn -Pspring-it -pl integration-tests/spring-boot-it test
```

`docs/BUILD-ENVIRONMENTS.md` makes this suite a release rule: it must be green before any release.
