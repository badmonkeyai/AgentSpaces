# agentspaces-planner

Pure planners that turn a goal into steps. Give a `Planner` the goal type, what holds for one key,
the actions agents advertise, and the constraints in force, and it returns a `Plan`: the steps in
order, or none with the reason. The module also holds `StoreChooser`, which picks content stores by
their cards. Nothing here does I/O; a caller that wants a plan carried out writes each step as a
`PlanStep` entry (defined in `agentspaces-constraints`).

**Architecture position.** Programming model, above Layer 2 and Layer 3. It reads Layer 2
advertisements: the actions on an agent's *card* (the signed advertisement that says what the
agent consumes and produces) with their contracts (SPEC §6.1c), and `content-store` asset cards
(SPEC §6.1a.6). It also reads the rule entries of `agentspaces-constraints`.

## Key files

| Package / file | What it is |
| --- | --- |
| `Planner` | The SPI: `plan(goal, state, actions, constraints, budget)`, and a default `replan(previous, fromStep, ...)` that plans again from what holds now. |
| `EnablementPlanner` | `enablement`: one step, the cheapest enabled action whose effects include the goal. Stuck otherwise, naming what the nearest action lacks or the constraint that forbids it. |
| `SearchPlanner` | `search`: a breadth-first forward search over the actions' contracts. Actions are tried cheapest first, then by name; plans that break a constraint are pruned; the search stops at the budget's depth and width. Each step depends on the one before it. |
| `PlanBudget` | Depth (most steps) and width (most partial plans kept); `DEFAULT` is 8 and 10,000. |
| `PlanAction` | One action: what it consumes and produces, its contract's `pre` and `post`, a cost hint, its space. `of(AgentCard)` reads a card's invocable actions; `simpleName` makes `claims.Payment#v1`, `claims.Payment`, and `Payment` one term. |
| `PlanningState` | The types present and the situations true for one key. `of(events, marking)` reads it from a key's `Event`s and a `Marking`; `after(action)` adds an action's effects. |
| `Plan`, `PlannedStep` | The answer: the goal, the steps, the planner's name, and the reason. `stuck()` is true when there are no steps. |
| `Constraints` | Package-private plan filter: `notCoexistence`, `cardinality`, and `precedence` prune a plan; `response` does not. |
| `StoreChooser` | Chooses content stores for a root from `content-store` asset cards: unexpired, with room, a blind store only for sealed content, the tier and price limits of the `Need`, then cheapest, roomiest, and by issuer, one card per store. |

## Key dependencies

`agentspaces-api` (`AgentCard`, `CardAction`, `AssetCard`; `agentspaces-common` comes through it) and
`agentspaces-constraints`. Test scope: `agentspaces-test-support`. Depended on by `agentspaces-pdt`
(`Stores` uses `StoreChooser`) and `agentspaces-store`.

## Notes

- Cost hints read as a number, an ISO-8601 duration in minutes, `low` (0.5), or `high` (2.0); anything
  else, or none, costs 1.0.
- The constraint filter compares only the types each constraint names. It ignores guards and the
  enforcement list, and it judges the start state plus the types the plan produces, not the key's
  event history.
- `StoreChooser` reads the card's text values `free`, `maxObject`, `blind`, `tier`, and the
  `pricePerGibMonth` cost hint; a card with a value it cannot read is skipped.
- Tests (`mvn -o -pl agentspaces-planner test`): `ConformanceCasesTest` runs both planners over the
  JSON cases in `src/test/resources/cases` (one step, two steps, cheapest first, depth bound,
  cardinality, precedence, not-coexistence, missing type, preconditions); `AdaptersTest` reads actions
  from cards and states from events and markings; `StoreChooserTest` covers the store choice.
