# agentspaces-constraints

Fleet rules as entries. A rule book is published into a group's `constraints` space as reserved
entries, and a `ConstraintGate` checks each take claim and each result write of a bound agent
against it. A fleet can then say "a `Payment` only after an `Approval` for the same claim" without
changing any worker. An *entry* is a typed, leased record in a space; a *key* is the field or tag
that ties the entries of one case together (`field:claimId`).

**Architecture position.** Programming model, above Layer 3, The AgentSpace. The rule entries are
reserved entry types (SPEC §7.1, v0.1.24) and the gate sits in the binder of `agentspaces-agent`
(SPEC §10.3). Nothing changes on the wire.

## Key files

| Package / file | What it is |
| --- | --- |
| `Vocabulary`, `Constraint`, `Goal`, `ConstraintViolated`, `GoalStuck`, `PlanStep`, `JuryDecision` | The reserved entries, each named `ai.badmonkey.agentspaces.constraints.<Name>#v1`. A `Vocabulary` holds a book's named conditions. A `Constraint` is one *unit* of a book: a template over the types `a` and `b`, narrowed by guard clauses, with `n` for cardinality, `within` (an ISO duration) for response, the `key`, and the enforcement list (default `gate`, `monitor`). |
| `RuleTags` | The `charter`, `charterVersion`, and `unit` tags every rule entry carries, so a reader picks a version without decoding. |
| `Version` | One loaded version: a `Vocabulary` and the constraints that carry its hash. |
| `ConditionGrammar` | Parses and evaluates condition text over one key's events: `exists(T where ...)`, `count(T ...) op n`, `newest(T).field op literal`, `age(T) > duration`, joined by `and`, `or`, `not`, and parentheses. Malformed text is refused with the text in the message. |
| `MarkingEngine`, `Marking` | The pure, deterministic engine over one key's events in issue order, for the four templates `precedence`, `notCoexistence`, `response`, and `cardinality`. A `Marking` holds each unit's state, the enabled and refused types, the types awaiting a jury, the violations, and the vocabulary's conditions. |
| `Event` | One event of a key (`WRITTEN` or `CLAIMED`), built from an entry view or from a result about to be written. `simpleName` reduces `a.b.Outer$Claim#v1` or an IRI to `Claim`; a `MappedRecord` value carrying `type` and `fields` counts as its logical type. |
| `ConstraintGate` | Attaches to the `constraints` space, loads the newest complete version of each book from issuers the `Authorizer` permits to write the scope, watches the group's other spaces (*lanes*) for each key's events, and answers `beforeClaim` and `beforeResult`. `narrow` narrows a take's template to the admitted candidate's key. |
| `ConstraintRefusedException` | Thrown to a bound method's caller when the gate refuses its result. |

## Key dependencies

`agentspaces-api` (spaces, templates, `FieldFilter`, the `Authorizer` SPI) and `agentspaces-common`
(`AgentId`). `agentspaces-identity` and `agentspaces-space` are test scope only. Depended on by
`agentspaces-agent` (the binder's `constraintGate`), `agentspaces-spring-boot-autoconfigure`
(`ConstraintGates`), and `agentspaces-planner` (which reads `Constraint`, `Event`, and `Marking`).

## Notes

- Spring Boot: `agentspaces.rules.gate` (default `false`), `agentspaces.rules.space` (default
  `constraints`), `agentspaces.rules.cache-keys` (default 4096). With the gate on, `ConstraintGates`
  uses or opens the constraints space in every group, watches every other configured space of the
  group, installs the gate in the group's binder, and sets the membership hint `rules.gate=true`.
- The gate fails open. It admits everything when no version is loaded, when an entry names no key
  it can read, and when the engine throws. A failed read of the constraints space keeps what was
  loaded before and logs a warning at most every ten seconds.
- Only units whose enforcement includes `gate` or `jury` judge claims and results. A `response`
  unit refuses nothing; an overdue response shows as a violation in the marking. A `jury` unit
  holds its types until a `JuryDecision` with verdict `allow` for that unit and key is in the
  constraints space; nothing in this module writes one.
- A refusal writes a `ConstraintViolated` with a 24-hour lease once per unit, key, entry, and
  event kind, and logs one line. The gate reloads only when a `Vocabulary` or `Constraint` is
  written, not on its own violations. It keeps events for at most `cache-keys` keys.
- The gate's notify subscriptions have a one-hour lease. Its owner runs `renewDue(now)` on its loop
  (`ConstraintGates` registers it with `onDueWall` for each group): every `RENEW_EVERY` (20 minutes) it renews
  them, and one that lapsed while nothing ran, such as a machine asleep past the hour, is made again with a catch-up
  (the rule books reloaded, the lane seeded again). `ConstraintGateRenewalTest` covers both.
- Tests (`mvn -o -pl agentspaces-constraints test`): `ConditionGrammarTest` and `MarkingEngineTest`
  run the case files `constraints_grammar_cases.txt` and `constraints_marking_cases.txt` (every
  predicate and template, ordering, guards, the jury); `ConstraintGateTest` drives the gate over
  local spaces (refusals, fail-open, unpermitted or half-published versions, mapped records, late
  books); `EventTest` and `ReservedEntriesTest` cover events and the reserved records.
