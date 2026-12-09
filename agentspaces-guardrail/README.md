# agentspaces-guardrail

Content checks with one evaluation path. A `GuardrailPolicy` lists checks in order; `Guardrails.apply`
runs them over a prompt, a completion, or an entry's JSON and returns the content (possibly
redacted), the findings, and whether it was stopped. A *gateway* applies a policy to model prompts
and completions; a *door* applies it to entries written in named spaces. The built-in provider
covers prompt injection, personal data, term and domain lists, and a field-list schema check.

**Architecture position.** Layer 4, Capability services. It defines the capability names
`aspace:cap/guardrail` and `aspace:cap/llm-gateway` (SPEC §8, v0.1.24), but it is a plain library:
it holds no capability provider and depends on nothing beyond the JDK at runtime.

## Key files

| Package / file | What it is |
| --- | --- |
| `GuardrailProvider` | The SPI: a `name()`, the `kinds()` it offers, and `check(kind, content, context)`. The context carries the check's options plus `action`, `where`, and `subject`. |
| `Verdict` | What a check says: `Pass`, `Refuse(reason)`, `Redact(content, reason)`, or `Quarantine(reason)`. |
| `GuardrailPolicy` | The checks a group applies, in order. Each `Check` names its provider (default `builtin`), kind, where it applies (`gateway`, the default, or `door`), the action on a hit (`refuse`, the default, `redact`, `quarantine`, or `finding`), and options. `onError` (default `refuse`) is what a throwing or slow provider yields. |
| `GuardrailFinding` | One hit: group, policy version, check, where, subject, action, detail, time. |
| `Guardrails` | `apply(policy, where, subject, content, providers, timeout, now)`: runs the checks for `where` in order, each under the timeout. A redaction rewrites the content later checks see; a refusal or quarantine stops the walk; a `finding` check records what it found and passes the content on. |
| `BuiltinProvider` | `builtin`: `prompt-injection` (compiled patterns), `personal-data` (classes `ssn`, `card` with a Luhn check, `email`, `phone`, `iban`; default `ssn,card`), `terms` and `domains` with `deny` and `allow` lists, and `schema` over a JSON object's top-level keys (`fields`, `required`). Redaction writes `[redacted:<class>]`. |
| `Capabilities` | The constants `GUARDRAIL`, `LLM_GATEWAY`, and `TASK_TAG` (`task`, the tag a model request carries to name its task kind). |

## Key dependencies

None at runtime beyond the JDK; `agentspaces-test-support` is test scope. No other core module
depends on it; it is listed in the `agentspaces-dependencies` BOM.

## Notes

- Options are strings; lists are comma-separated (`deny=foo,bar`). A door check's `spaces` option
  names the spaces it covers; empty means every space the door watches.
- Missing providers count as errors: a check whose provider is not in the list yields `onError`
  and a finding naming the missing provider.
- A slow provider is cancelled at the timeout; providers run on virtual threads.
- Tests (`mvn -o -pl agentspaces-guardrail test`): `BuiltinProviderTest` covers each built-in kind,
  the Luhn check on cards, and times the injection and personal-data checks over a 4 KiB prompt
  (the name says under a millisecond; the assertion allows 5 ms per check); `GuardrailsApplyTest` shows ordered checks, carried redactions, a stopping refusal, a
  logging-only check, and `onError` for a throwing and a slow provider.
