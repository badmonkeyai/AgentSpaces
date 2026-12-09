# embabel-it

The release gate for the Embabel extension (`embabel-agentspaces`, artifact `agentspaces-embabel-it`).
The extension reads Embabel reflectively and builds without any Embabel artifact; this suite is the
proof that the reflection matches the real framework. A real Spring Boot application with a real
Embabel `AgentPlatform` plans to a goal through an action that a worker on another peer performs.

Terms. A *peer* is one running node; a *group* is the set of peers that admit each other; a *space*
replicates typed *entries* across the group. An *AgentCard* is the signed advertisement an agent
publishes so other peers can discover and invoke it.

**Architecture position.** Test only: never deployed or published. It covers the framework
integration (`embabel-agentspaces` over `agentspaces-spring-boot-starter`) end to end on Spring Boot
4.1.1 and Embabel 1.5.2. Built only under the `spring-it` profile.

## Key files

| Package / file | What it is |
| --- | --- |
| `embabel.EmbabelFleetPlanningTest` | The one test, `embabelsPlannerReachesItsGoalThroughAFleetAction`, relative to `ai.badmonkey.agentspaces.it`. |
| `EmbabelFleetPlanningTest.Summarizer` | The remote worker on a plain peer (TCP, a `work` space, an `AgentBinder`): `@SpaceTake` turns a `Brief` into a `Summary`. |
| `EmbabelFleetPlanningTest.PlannerApp` | The Embabel application: a `@SpringBootApplication` with its own `@Agent` worker (`Echo`) and a scripted `ChatModel` that the plan never calls. |

## Key dependencies

`agentspaces-spring-boot-starter` and `embabel-agentspaces`; `com.embabel.agent:embabel-agent-starter`
1.5.2; `spring-boot-starter`, with `spring-boot-starter-test` at test scope. The Spring Boot 4.1.1 BOM
is imported, after Jackson BOMs that pin Jackson 2 and Jackson 3 (3.1.7) above the versions Boot 4.1.1
manages, for security advisories. No module depends on this one.

## Notes

What the test proves, in order:

1. The worker's AgentCard reaches the Spring application over TCP, and `EmbabelRemoteActions` lists the
   fleet action.
2. The extension deploys its generated fleet agent onto the real `AgentPlatform` through Embabel's own
   metadata reader.
3. `AgentInvocation.create(platform, Summary.class).invoke(new Brief(...))`: Embabel's GOAP planner
   plans `Brief` to `Summary` and runs the fleet action, which the remote worker performs.
4. A `Ping` written into the fleet's space is taken by the application's own `@SpaceTake` worker, whose
   method takes Embabel's `OperationContext`, so it runs as an Embabel process (`SimpleAgentProcess`)
   with the take context visible on its thread.

It needs no model provider or API key: the model is a scripted stub, selected with
`--embabel.models.default-llm=scripted`. It binds loopback ports only.

Run it under the `spring-it` profile (CI turns it on through the `CI` variable), which needs Spring
Boot and Embabel from Maven Central or a local repository that already holds them:

```
mvn -Pspring-it -pl integration-tests/embabel-it -am install -DskipTests
mvn -Pspring-it -pl integration-tests/embabel-it test
```

The test times out after 180 s. See `docs/build.md` and `docs/BUILD-ENVIRONMENTS.md` for the release
gate.
